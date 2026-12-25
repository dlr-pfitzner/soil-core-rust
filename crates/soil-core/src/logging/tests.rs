use std::sync::Arc;

use super::{DEFAULT_LOG_LEVEL, DefaultLogger, LogLevel, Logger, SimpleLogger};
use crate::components::{AsyncProvider, ReceiverNode};
use crate::storage::{MemoryStorage, Query};
use crate::{Path, Value};

async fn current_value(storage: &MemoryStorage, path: Path) -> Option<Value> {
    AsyncProvider::current_value(storage, path).await.unwrap()
}

#[test]
fn log_levels_match_the_normative_names_and_priorities() {
    let levels = [
        LogLevel::Trace,
        LogLevel::Debug,
        LogLevel::Info,
        LogLevel::Warning,
        LogLevel::Error,
    ];
    for (priority, level) in levels.into_iter().enumerate() {
        assert_eq!(level.priority(), priority as u8);
        assert_eq!(LogLevel::from_raw(level.as_str()), Some(level));
        assert_eq!(level.to_string(), level.as_str());
    }
    assert_eq!(LogLevel::Warning.as_str(), "warning");
    assert_eq!(DEFAULT_LOG_LEVEL, LogLevel::Warning);
    assert_eq!(LogLevel::default(), LogLevel::Warning);
    assert!(LogLevel::Trace < LogLevel::Debug);
    assert!(LogLevel::Debug < LogLevel::Info);
    assert!(LogLevel::Info < LogLevel::Warning);
    assert!(LogLevel::Warning < LogLevel::Error);
    for raw in ["", "TRACE", "Info", "warn", "unknown"] {
        assert_eq!(LogLevel::from_raw(raw), None);
    }
}

#[tokio::test]
async fn simple_logger_filters_and_writes_timestamped_string_samples() {
    let storage = Arc::new(MemoryStorage::new());
    let logger = DefaultLogger::new(storage.clone(), Path::from(["log"]), None);
    assert_eq!(logger.current_level(), LogLevel::Warning);
    assert_eq!(logger.level().await.unwrap(), LogLevel::Warning);

    logger.error("Error").await.unwrap();
    logger.warning("Warning").await.unwrap();
    logger.info("Info").await.unwrap();
    logger.debug("Debug").await.unwrap();
    logger.trace("Trace").await.unwrap();

    for (level, message) in [(LogLevel::Error, "Error"), (LogLevel::Warning, "Warning")] {
        let path = Path::from(["log", level.as_str()]);
        let sample = AsyncProvider::current_sample(storage.as_ref(), path.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sample.value, Value::String(message.to_owned()));
        assert!(sample.timestamp.is_some());
    }
    for level in [LogLevel::Info, LogLevel::Debug, LogLevel::Trace] {
        assert_eq!(
            current_value(&storage, Path::from(["log", level.as_str()])).await,
            None
        );
    }
    assert_eq!(
        storage
            .read(Query::new(Path::from(["log", "level"])))
            .await
            .unwrap()
            .total_samples(),
        0
    );

    logger.set_level(Some(LogLevel::Trace)).await.unwrap();
    logger.trace("Trace").await.unwrap();
    logger.debug("Debug").await.unwrap();
    logger.info("Info").await.unwrap();
    logger.warn("Warn alias").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["log", "trace"])).await,
        Some(Value::String("Trace".to_owned()))
    );
    assert_eq!(
        current_value(&storage, Path::from(["log", "debug"])).await,
        Some(Value::String("Debug".to_owned()))
    );
    assert_eq!(
        current_value(&storage, Path::from(["log", "info"])).await,
        Some(Value::String("Info".to_owned()))
    );
    assert_eq!(
        current_value(&storage, Path::from(["log", "warning"])).await,
        Some(Value::String("Warn alias".to_owned()))
    );

    logger.set_level(None).await.unwrap();
    assert_eq!(logger.current_level(), LogLevel::Warning);
    logger.info("discarded").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["log", "info"])).await,
        Some(Value::String("Info".to_owned()))
    );
}

#[tokio::test]
async fn simple_children_snapshot_levels_and_support_explicit_overrides() {
    let storage = Arc::new(MemoryStorage::new());
    let root = SimpleLogger::new(storage.clone(), Path::from(["root"]), Some(LogLevel::Debug));
    let child = root.child("child");
    assert_eq!(child.path(), &Path::from(["root", "child"]));
    assert_eq!(child.current_level(), LogLevel::Debug);
    assert!(!child.is_disabled(LogLevel::Debug));
    assert!(child.is_disabled(LogLevel::Trace));

    root.set_level(Some(LogLevel::Error)).await.unwrap();
    assert_eq!(root.current_level(), LogLevel::Error);
    assert_eq!(child.current_level(), LogLevel::Debug);
    child.debug("from child").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["root", "child", "debug"])).await,
        Some(Value::String("from child".to_owned()))
    );

    let limited = Logger::child_with_level(&root, "limited", LogLevel::Info)
        .await
        .unwrap();
    assert_eq!(limited.level().await.unwrap(), LogLevel::Info);
    assert_eq!(limited.path(), &Path::from(["root", "limited"]));
    assert_eq!(root.current_level(), LogLevel::Error);
    limited.info("visible").await.unwrap();
    limited.debug("hidden").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["root", "limited", "info"])).await,
        Some(Value::String("visible".to_owned()))
    );
    assert_eq!(
        current_value(&storage, Path::from(["root", "limited", "debug"])).await,
        None
    );
}

#[tokio::test]
async fn receiver_node_creates_a_logger_at_its_relative_path() {
    let storage = Arc::new(MemoryStorage::new());
    let node = ReceiverNode::new(storage.clone(), Path::from(["some", "path"]));
    let logger = node.logger(LogLevel::Info);
    assert_eq!(logger.path(), &Path::from(["some", "path"]));
    logger.info("message").await.unwrap();
    logger.debug("hidden").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["some", "path", "info"])).await,
        Some(Value::String("message".to_owned()))
    );
    assert_eq!(
        current_value(&storage, Path::from(["some", "path", "debug"])).await,
        None
    );
}
