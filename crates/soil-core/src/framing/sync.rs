use bytes::{Buf, BufMut, Bytes, BytesMut};
use thiserror::Error;

#[derive(Debug, Error, Clone, Eq, PartialEq)]
pub enum FrameError {
    #[error("sync bytes must not be empty")]
    EmptySyncBytes,
    #[error("maximum payload length must be between 1 and 65535")]
    InvalidMaximumPayloadLength,
    #[error("payload length {actual} exceeds the configured maximum {maximum}")]
    PayloadTooLarge { actual: usize, maximum: usize },
}

#[derive(Clone, Debug)]
pub struct SyncByteLengthFraming {
    sync_bytes: Vec<u8>,
    max_payload_length: usize,
    buffer: BytesMut,
}

impl SyncByteLengthFraming {
    pub fn new(
        sync_bytes: impl Into<Vec<u8>>,
        max_payload_length: usize,
    ) -> Result<Self, FrameError> {
        let sync_bytes = sync_bytes.into();
        if sync_bytes.is_empty() {
            return Err(FrameError::EmptySyncBytes);
        }
        if !(1..=65_535).contains(&max_payload_length) {
            return Err(FrameError::InvalidMaximumPayloadLength);
        }
        Ok(Self {
            sync_bytes,
            max_payload_length,
            buffer: BytesMut::new(),
        })
    }

    pub fn max_payload_length(&self) -> usize {
        self.max_payload_length
    }

    pub fn encode_frame(&self, payload: &[u8]) -> Result<Bytes, FrameError> {
        if payload.len() > self.max_payload_length {
            return Err(FrameError::PayloadTooLarge {
                actual: payload.len(),
                maximum: self.max_payload_length,
            });
        }
        let mut framed = BytesMut::with_capacity(self.sync_bytes.len() + 2 + payload.len());
        framed.extend_from_slice(&self.sync_bytes);
        framed.put_u16(payload.len() as u16);
        framed.extend_from_slice(payload);
        Ok(framed.freeze())
    }

    pub fn process_bytes(&mut self, data: &[u8]) -> Vec<Bytes> {
        self.buffer.extend_from_slice(data);
        let mut frames = Vec::new();
        loop {
            let Some(sync_offset) = find_sequence(&self.buffer, &self.sync_bytes) else {
                let keep = self.partial_sync_length();
                let discard = self.buffer.len() - keep;
                self.buffer.advance(discard);
                break;
            };
            if sync_offset > 0 {
                self.buffer.advance(sync_offset);
            }
            let header_size = self.sync_bytes.len() + 2;
            if self.buffer.len() < header_size {
                break;
            }
            let length_offset = self.sync_bytes.len();
            let length = usize::from(u16::from_be_bytes([
                self.buffer[length_offset],
                self.buffer[length_offset + 1],
            ]));
            if length > self.max_payload_length {
                self.buffer.advance(1);
                continue;
            }
            if self.buffer.len() < header_size + length {
                break;
            }
            self.buffer.advance(header_size);
            frames.push(self.buffer.split_to(length).freeze());
        }
        frames
    }

    pub fn buffered_bytes(&self) -> usize {
        self.buffer.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    fn partial_sync_length(&self) -> usize {
        let longest = (self.sync_bytes.len() - 1).min(self.buffer.len());
        for length in (1..=longest).rev() {
            let start = self.buffer.len() - length;
            if self.buffer[start..] == self.sync_bytes[..length] {
                return length;
            }
        }
        0
    }
}

impl Default for SyncByteLengthFraming {
    fn default() -> Self {
        Self {
            sync_bytes: vec![0xaa, 0x55],
            max_payload_length: 65_535,
            buffer: BytesMut::new(),
        }
    }
}

fn find_sequence(buffer: &[u8], sequence: &[u8]) -> Option<usize> {
    if sequence.is_empty() || buffer.len() < sequence.len() {
        return None;
    }
    buffer
        .windows(sequence.len())
        .position(|window| window == sequence)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{FrameError, SyncByteLengthFraming};

    fn decode_hex(value: &str) -> Result<Vec<u8>, hex::FromHexError> {
        hex::decode(value.split_whitespace().collect::<String>())
    }

    #[test]
    fn specification_example() {
        let framing = SyncByteLengthFraming::default();
        let frame = framing
            .encode_frame(&decode_hex("00 00 01 01 54").unwrap())
            .unwrap();
        assert_eq!(
            frame.as_ref(),
            decode_hex("AA 55 00 05 00 00 01 01 54").unwrap()
        );
    }

    #[test]
    fn handles_fragmentation_and_multiple_frames() {
        let framing = SyncByteLengthFraming::default();
        let first = framing.encode_frame(b"abc").unwrap();
        let second = framing.encode_frame(b"defgh").unwrap();
        let data = [first.as_ref(), second.as_ref()].concat();
        for chunk_size in 1..data.len() {
            let mut decoder = SyncByteLengthFraming::default();
            let mut frames = Vec::new();
            for chunk in data.chunks(chunk_size) {
                frames.extend(decoder.process_bytes(chunk));
            }
            assert_eq!(
                frames,
                vec![Bytes::from_static(b"abc"), Bytes::from_static(b"defgh")]
            );
            assert!(decoder.is_empty());
        }
    }

    #[test]
    fn resynchronizes_and_preserves_partial_sync() {
        let mut framing = SyncByteLengthFraming::default();
        assert!(framing.process_bytes(&[0x00, 0xaa]).is_empty());
        assert_eq!(framing.buffered_bytes(), 1);
        let frames = framing.process_bytes(&[0x55, 0x00, 0x01, 0x42]);
        assert_eq!(frames, vec![Bytes::from_static(b"B")]);

        let mut framing = SyncByteLengthFraming::new(vec![0xaa, 0x55], 2).unwrap();
        assert!(
            framing
                .process_bytes(&[0xaa, 0x55, 0x00, 0x03, 0xaa])
                .is_empty()
        );
        let frames = framing.process_bytes(&[0x55, 0x00, 0x01, 0x43]);
        assert_eq!(frames, vec![Bytes::from_static(b"C")]);
    }

    #[test]
    fn validates_configuration_and_payload_size() {
        assert_eq!(
            SyncByteLengthFraming::new(Vec::new(), 10).unwrap_err(),
            FrameError::EmptySyncBytes
        );
        assert_eq!(
            SyncByteLengthFraming::new(vec![0xaa], 0).unwrap_err(),
            FrameError::InvalidMaximumPayloadLength
        );
        let framing = SyncByteLengthFraming::new(vec![0xaa], 2).unwrap();
        assert_eq!(
            framing.encode_frame(&[1, 2, 3]),
            Err(FrameError::PayloadTooLarge {
                actual: 3,
                maximum: 2
            })
        );
    }
}
