use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use super::{LogContainer, LogLevel, Logger, LoggerProvider, PrintLogger, SimpleLogger};
use crate::Path;
use crate::components::Provider;
use crate::storage::MemoryStorage;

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

fn arguments(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

#[tokio::test]
async fn print_logger_filters_and_writes_children() {
    let writer = SharedWriter::default();
    let logger = PrintLogger::with_writer(
        Path::from(["log"]),
        Some(LogLevel::Warning),
        Box::new(writer.clone()),
    );
    logger.info("ignored").await.unwrap();
    logger.error("failed").await.unwrap();
    let child = logger.child("child").unwrap();
    child.warning("careful").await.unwrap();
    assert_eq!(
        writer.contents(),
        "[ERROR][log] failed\n[WARNING][log > child] careful\n"
    );
}

#[tokio::test]
async fn logger_provider_replaces_the_optional_backend() {
    let provider = LoggerProvider::default();
    assert!(LogContainer::get_logger(&provider).is_none());
    let writer = SharedWriter::default();
    let logger = Arc::new(PrintLogger::with_writer(
        Path::empty(),
        None,
        Box::new(writer.clone()),
    ));
    provider.set_logger(Some(logger));
    assert!(LogContainer::get_logger(&provider).is_some());
    provider.log().error("written").await.unwrap();
    assert_eq!(writer.contents(), "[ERROR][] written\n");
    provider.set_logger(None);
    assert!(LogContainer::get_logger(&provider).is_none());
    provider.log().error("ignored").await.unwrap();
    assert_eq!(writer.contents(), "[ERROR][] written\n");
}

#[tokio::test]
async fn formatted_logging_preserves_errors_and_skips_discarded_messages() {
    let storage = Arc::new(MemoryStorage::new());
    let logger = SimpleLogger::new(
        storage.clone(),
        Path::from(["log"]),
        Some(LogLevel::Warning),
    );
    let args = arguments(&["127.0.0.1", "12345"]);
    logger
        .log_formatted(LogLevel::Debug, "%s:%d", &args)
        .await
        .unwrap();
    assert_eq!(
        Provider::current_value(storage.as_ref(), &Path::from(["log", "debug"])).unwrap(),
        None
    );
    logger
        .log_formatted(LogLevel::Error, "%s:%d", &args)
        .await
        .unwrap();
    assert_eq!(
        Provider::current_value(storage.as_ref(), &Path::from(["log", "error"])).unwrap(),
        Some(crate::Value::from("127.0.0.1:12345"))
    );
    logger
        .log_formatted(LogLevel::Error, "connected to {}:{}", &args)
        .await
        .unwrap();
    let value = Provider::current_value(storage.as_ref(), &Path::from(["log", "error"]))
        .unwrap()
        .unwrap();
    assert!(
        value
            .string_value()
            .unwrap()
            .starts_with("connected to {}:{} [formatting error: ")
    );
}
