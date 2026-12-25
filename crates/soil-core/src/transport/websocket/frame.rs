use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::Mutex;

use super::handshake::random_bytes;
use crate::transport::TransportError;

pub(super) const CONTINUATION: u8 = 0;
pub(super) const TEXT: u8 = 1;
pub(super) const BINARY: u8 = 2;
pub(super) const CLOSE: u8 = 8;
pub(super) const PING: u8 = 9;
pub(super) const PONG: u8 = 10;

fn valid_close_code(code: u16) -> bool {
    matches!(code, 1000 | 1001 | 1002 | 1003 | 1007..=1014) || (3000..=4999).contains(&code)
}

pub(super) struct ConnectionState {
    closed: AtomicBool,
    close_sent: AtomicBool,
}

#[derive(Clone)]
pub(super) struct FrameWriter {
    writer: Arc<Mutex<OwnedWriteHalf>>,
    mask_outgoing: bool,
    max_message_size: usize,
    state: Arc<ConnectionState>,
}

pub(super) struct FrameReader {
    reader: OwnedReadHalf,
    writer: FrameWriter,
    require_masked: bool,
    max_message_size: usize,
    fragmented: Option<(u8, Vec<u8>)>,
}

struct Frame {
    fin: bool,
    opcode: u8,
    payload: Vec<u8>,
}

pub(super) fn channel(
    stream: TcpStream,
    mask_outgoing: bool,
    require_masked: bool,
    max_message_size: usize,
) -> (FrameReader, FrameWriter) {
    let (reader, writer) = stream.into_split();
    let state = Arc::new(ConnectionState {
        closed: AtomicBool::new(false),
        close_sent: AtomicBool::new(false),
    });
    let writer = FrameWriter {
        writer: Arc::new(Mutex::new(writer)),
        mask_outgoing,
        max_message_size,
        state,
    };
    let reader = FrameReader {
        reader,
        writer: writer.clone(),
        require_masked,
        max_message_size,
        fragmented: None,
    };
    (reader, writer)
}

impl FrameWriter {
    pub(super) fn is_open(&self) -> bool {
        !self.state.closed.load(Ordering::Acquire)
    }

    pub(super) fn max_message_size(&self) -> usize {
        self.max_message_size
    }

    #[cfg(test)]
    pub(super) fn set_mask_outgoing(&mut self, masked: bool) {
        self.mask_outgoing = masked;
    }

    #[cfg(test)]
    pub(super) async fn write_raw(&self, frame: &[u8]) -> Result<(), TransportError> {
        let mut writer = self.writer.lock().await;
        writer.write_all(frame).await?;
        writer.flush().await?;
        Ok(())
    }

    pub(super) async fn send_binary(&self, payload: Bytes) -> Result<(), TransportError> {
        if payload.len() > self.max_message_size {
            return Err(TransportError::WebSocket(format!(
                "message payload {} exceeds the limit {}",
                payload.len(),
                self.max_message_size
            )));
        }
        self.write_frame(true, BINARY, payload.to_vec()).await
    }

    pub(super) async fn write_frame(
        &self,
        fin: bool,
        opcode: u8,
        payload: Vec<u8>,
    ) -> Result<(), TransportError> {
        if !self.is_open() {
            return Err(TransportError::Closed);
        }
        let mut frame = BytesMut::with_capacity(payload.len() + 14);
        frame.extend_from_slice(&[(if fin { 0x80 } else { 0 }) | opcode]);
        let mask_bit = if self.mask_outgoing { 0x80 } else { 0 };
        match payload.len() {
            length @ 0..=125 => frame.extend_from_slice(&[mask_bit | length as u8]),
            length @ 126..=65_535 => {
                frame.extend_from_slice(&[mask_bit | 126]);
                frame.extend_from_slice(&(length as u16).to_be_bytes());
            }
            length => {
                frame.extend_from_slice(&[mask_bit | 127]);
                frame.extend_from_slice(&(length as u64).to_be_bytes());
            }
        }
        if self.mask_outgoing {
            let mask = random_bytes::<4>();
            frame.extend_from_slice(&mask);
            frame.extend(
                payload
                    .iter()
                    .enumerate()
                    .map(|(index, byte)| byte ^ mask[index % 4]),
            );
        } else {
            frame.extend_from_slice(&payload);
        }
        let mut writer = self.writer.lock().await;
        if !self.is_open() {
            return Err(TransportError::Closed);
        }
        writer.write_all(&frame).await?;
        writer.flush().await?;
        Ok(())
    }

    async fn send_pong(&self, payload: Vec<u8>) -> Result<(), TransportError> {
        self.write_frame(true, PONG, payload).await
    }

    pub(super) async fn close(&self, code: u16) -> Result<(), TransportError> {
        if !valid_close_code(code) {
            return Err(TransportError::WebSocket(format!(
                "invalid close code {code}"
            )));
        }
        self.close_with_payload(code.to_be_bytes().to_vec()).await
    }

    async fn close_with_payload(&self, payload: Vec<u8>) -> Result<(), TransportError> {
        if self.state.close_sent.swap(true, Ordering::AcqRel) {
            self.state.closed.store(true, Ordering::Release);
            return Ok(());
        }
        let result = self.write_frame(true, CLOSE, payload).await;
        self.state.closed.store(true, Ordering::Release);
        let shutdown = self.writer.lock().await.shutdown().await;
        result?;
        shutdown?;
        Ok(())
    }

    async fn protocol_close(&self, code: u16) {
        let _ = self.close(code).await;
    }
}

impl FrameReader {
    pub(super) fn is_open(&self) -> bool {
        self.writer.is_open()
    }

    pub(super) async fn close(&self) -> Result<(), TransportError> {
        self.writer.close(1000).await
    }

    pub(super) async fn receive(&mut self) -> Result<Option<Bytes>, TransportError> {
        loop {
            if !self.is_open() {
                return Ok(None);
            }
            let frame = match self.read_frame().await {
                Ok(Some(frame)) => frame,
                Ok(None) => {
                    self.writer.state.closed.store(true, Ordering::Release);
                    return Ok(None);
                }
                Err(error) => {
                    self.writer.state.closed.store(true, Ordering::Release);
                    return Err(error);
                }
            };
            match frame.opcode {
                CLOSE => {
                    if frame.payload.len() == 1 {
                        return self.error(1002, "invalid close payload").await;
                    }
                    if frame.payload.len() > 2 && std::str::from_utf8(&frame.payload[2..]).is_err()
                    {
                        return self.error(1007, "invalid close reason").await;
                    }
                    if frame.payload.len() >= 2
                        && !valid_close_code(u16::from_be_bytes([
                            frame.payload[0],
                            frame.payload[1],
                        ]))
                    {
                        return self.error(1002, "invalid close code").await;
                    }
                    self.writer.close_with_payload(frame.payload).await?;
                    return Ok(None);
                }
                PING => {
                    self.writer.send_pong(frame.payload).await?;
                    continue;
                }
                PONG => continue,
                CONTINUATION => {
                    let Some((_, data)) = self.fragmented.as_mut() else {
                        return self.error(1002, "unexpected continuation frame").await;
                    };
                    if data.len().saturating_add(frame.payload.len()) > self.max_message_size {
                        return self
                            .error(1009, "fragmented message exceeds the limit")
                            .await;
                    }
                    data.extend_from_slice(&frame.payload);
                    if frame.fin {
                        let (opcode, data) = self.fragmented.take().unwrap();
                        return self.deliver(opcode, data).await;
                    }
                }
                TEXT | BINARY => {
                    if self.fragmented.is_some() {
                        return self
                            .error(1002, "new data frame during fragmentation")
                            .await;
                    }
                    if frame.fin {
                        return self.deliver(frame.opcode, frame.payload).await;
                    }
                    self.fragmented = Some((frame.opcode, frame.payload));
                }
                _ => return self.error(1002, "unsupported opcode").await,
            }
        }
    }

    async fn deliver(
        &mut self,
        opcode: u8,
        payload: Vec<u8>,
    ) -> Result<Option<Bytes>, TransportError> {
        if opcode == TEXT && std::str::from_utf8(&payload).is_err() {
            return self.error(1007, "text frame is not UTF-8").await;
        }
        Ok(Some(Bytes::from(payload)))
    }

    async fn error<T>(&mut self, code: u16, message: &str) -> Result<T, TransportError> {
        self.writer.protocol_close(code).await;
        Err(TransportError::WebSocket(message.to_owned()))
    }

    async fn read_frame(&mut self) -> Result<Option<Frame>, TransportError> {
        let mut first = [0u8; 1];
        if self.reader.read(&mut first).await? == 0 {
            return Ok(None);
        }
        let mut second = [0u8; 1];
        read_required(&mut self.reader, &mut second).await?;
        let fin = first[0] & 0x80 != 0;
        let opcode = first[0] & 0x0f;
        if first[0] & 0x70 != 0 {
            return self
                .error(1002, "RSV bits require a negotiated extension")
                .await;
        }
        if !matches!(opcode, CONTINUATION | TEXT | BINARY | CLOSE | PING | PONG) {
            return self.error(1002, "unknown opcode").await;
        }
        let masked = second[0] & 0x80 != 0;
        if masked != self.require_masked {
            return self.error(1002, "incorrect frame mask direction").await;
        }
        let control = opcode >= CLOSE;
        if control && !fin {
            return self.error(1002, "fragmented control frame").await;
        }
        let length_code = second[0] & 0x7f;
        let mut length = u64::from(length_code);
        if length_code == 126 {
            let mut bytes = [0u8; 2];
            read_required(&mut self.reader, &mut bytes).await?;
            length = u64::from(u16::from_be_bytes(bytes));
            if length < 126 {
                return self.error(1002, "non-minimal payload length").await;
            }
        } else if length_code == 127 {
            let mut bytes = [0u8; 8];
            read_required(&mut self.reader, &mut bytes).await?;
            length = u64::from_be_bytes(bytes);
            if length & (1 << 63) != 0 {
                return self.error(1002, "invalid 64-bit payload length").await;
            }
            if length <= 65_535 {
                return self.error(1002, "non-minimal payload length").await;
            }
        }
        if control && length > 125 {
            return self.error(1002, "control payload exceeds 125 bytes").await;
        }
        if !control && length > self.max_message_size as u64 {
            return self
                .error(1009, "frame payload exceeds the message limit")
                .await;
        }
        let mut mask = [0u8; 4];
        if masked {
            read_required(&mut self.reader, &mut mask).await?;
        }
        let length = usize::try_from(length).map_err(|_| {
            TransportError::WebSocket("payload length exceeds this platform".to_owned())
        })?;
        let mut payload = vec![0u8; length];
        read_required(&mut self.reader, &mut payload).await?;
        if masked {
            for (index, byte) in payload.iter_mut().enumerate() {
                *byte ^= mask[index % 4];
            }
        }
        Ok(Some(Frame {
            fin,
            opcode,
            payload,
        }))
    }
}

async fn read_required(
    reader: &mut OwnedReadHalf,
    mut data: &mut [u8],
) -> Result<(), TransportError> {
    while !data.is_empty() {
        let count = reader.read(data).await?;
        if count == 0 {
            return Err(TransportError::UnexpectedEof);
        }
        data = &mut data[count..];
    }
    Ok(())
}
