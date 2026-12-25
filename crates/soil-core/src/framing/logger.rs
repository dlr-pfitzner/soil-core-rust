use std::io::Write;
use std::sync::Mutex;

use bytes::Bytes;

use super::{FrameError, SyncByteLengthFraming};

pub struct LoggingFraming {
    framing: SyncByteLengthFraming,
    writer: Mutex<Box<dyn Write + Send>>,
}

impl LoggingFraming {
    pub fn new() -> Self {
        Self::with_writer(Box::new(std::io::stdout()))
    }

    pub fn with_writer(writer: Box<dyn Write + Send>) -> Self {
        Self {
            framing: SyncByteLengthFraming::default(),
            writer: Mutex::new(writer),
        }
    }

    pub fn with_framing(framing: SyncByteLengthFraming, writer: Box<dyn Write + Send>) -> Self {
        Self {
            framing,
            writer: Mutex::new(writer),
        }
    }

    pub fn encode_frame(&self, payload: &[u8]) -> Result<Bytes, FrameError> {
        let framed = self.framing.encode_frame(payload)?;
        self.emit(&format!("Sending bytes: {}", hex::encode(&framed)));
        Ok(framed)
    }

    pub fn process_bytes(&mut self, data: &[u8]) -> Vec<Bytes> {
        let payloads = self.framing.process_bytes(data);
        for payload in &payloads {
            self.emit(&format!("Received payload: {}", hex::encode(payload)));
        }
        payloads
    }

    pub fn framing(&self) -> &SyncByteLengthFraming {
        &self.framing
    }

    pub fn framing_mut(&mut self) -> &mut SyncByteLengthFraming {
        &mut self.framing
    }

    fn emit(&self, message: &str) {
        if let Ok(mut writer) = self.writer.lock() {
            let _ = writeln!(writer, "{message}");
        }
    }
}

impl Default for LoggingFraming {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Write};
    use std::sync::{Arc, Mutex};

    use super::LoggingFraming;
    use bytes::Bytes;

    #[derive(Clone, Default)]
    struct SharedWriter(Arc<Mutex<Vec<u8>>>);

    impl SharedWriter {
        fn contents(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    impl Write for SharedWriter {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buffer);
            Ok(buffer.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn logs_encoded_frames_and_decoded_payloads_as_hex() {
        let writer = SharedWriter::default();
        let mut framing = LoggingFraming::with_writer(Box::new(writer.clone()));
        let encoded = framing.encode_frame(b"abc").unwrap();
        let payloads = framing.process_bytes(&encoded);
        assert_eq!(payloads, vec![Bytes::from_static(b"abc")]);
        assert_eq!(
            writer.contents(),
            "Sending bytes: aa550003616263\nReceived payload: 616263\n"
        );
    }
}
