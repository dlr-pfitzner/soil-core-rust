use std::sync::Arc;

use super::{
    DEFAULT_LOG_LEVEL, DefaultLogger, HierarchicalLogger, LogLevel, Logger, NoLogger,
    OptionalLogger, SimpleLogger,
};
use crate::components::{AsyncProvider, AsyncReceiver, ComponentError, ReceiverNode, StorageNode};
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
    assert_eq!(limited.path(), Path::from(["root", "limited"]));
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

#[tokio::test]
async fn hierarchical_logger_stores_levels_and_uses_the_default_after_reset() {
    let storage = Arc::new(MemoryStorage::new());
    let logger = HierarchicalLogger::new(storage.clone(), Path::from(["log"]));
    assert_eq!(logger.local_level().await.unwrap(), None);
    assert_eq!(logger.effective_level().await.unwrap(), LogLevel::Warning);

    logger.error("Error").await.unwrap();
    logger.warning("Warning").await.unwrap();
    logger.info("hidden").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["log", "error"])).await,
        Some(Value::String("Error".to_owned()))
    );
    assert_eq!(
        current_value(&storage, Path::from(["log", "warning"])).await,
        Some(Value::String("Warning".to_owned()))
    );
    assert_eq!(
        current_value(&storage, Path::from(["log", "info"])).await,
        None
    );

    logger.set_level(Some(LogLevel::Info)).await.unwrap();
    assert_eq!(logger.local_level().await.unwrap(), Some(LogLevel::Info));
    assert_eq!(logger.level().await.unwrap(), LogLevel::Info);
    assert_eq!(
        current_value(&storage, Path::from(["log", "level"])).await,
        Some(Value::String("info".to_owned()))
    );
    let level_sample =
        AsyncProvider::current_sample(storage.as_ref(), Path::from(["log", "level"]))
            .await
            .unwrap()
            .unwrap();
    assert!(level_sample.timestamp.is_some());
    logger.info("Info").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["log", "info"])).await,
        Some(Value::String("Info".to_owned()))
    );

    logger.set_level(None).await.unwrap();
    assert_eq!(logger.local_level().await.unwrap(), None);
    assert_eq!(logger.effective_level().await.unwrap(), LogLevel::Warning);
    assert_eq!(
        current_value(&storage, Path::from(["log", "level"])).await,
        Some(Value::Null)
    );
    logger.info("discarded").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["log", "info"])).await,
        Some(Value::String("Info".to_owned()))
    );
}

#[tokio::test]
async fn hierarchical_children_inherit_dynamically_and_override_parent_levels() {
    let storage = Arc::new(MemoryStorage::new());
    let root = HierarchicalLogger::new(storage.clone(), Path::from(["log"]));
    let child = root.child("network").unwrap();
    let grandchild = child.child("tcp").unwrap();

    root.set_level(Some(LogLevel::Info)).await.unwrap();
    assert_eq!(child.effective_level().await.unwrap(), LogLevel::Info);
    assert_eq!(grandchild.effective_level().await.unwrap(), LogLevel::Info);
    child.info("network").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["log", "network", "info"])).await,
        Some(Value::String("network".to_owned()))
    );

    root.set_level(Some(LogLevel::Debug)).await.unwrap();
    assert_eq!(child.effective_level().await.unwrap(), LogLevel::Debug);
    child.set_level(Some(LogLevel::Error)).await.unwrap();
    root.set_level(Some(LogLevel::Trace)).await.unwrap();
    assert_eq!(child.effective_level().await.unwrap(), LogLevel::Error);
    assert_eq!(grandchild.effective_level().await.unwrap(), LogLevel::Error);
    grandchild.warning("hidden").await.unwrap();
    grandchild.error("visible").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["log", "network", "tcp", "warning"])).await,
        None
    );
    assert_eq!(
        current_value(&storage, Path::from(["log", "network", "tcp", "error"])).await,
        Some(Value::String("visible".to_owned()))
    );

    child.set_level(None).await.unwrap();
    assert_eq!(child.local_level().await.unwrap(), None);
    assert_eq!(child.effective_level().await.unwrap(), LogLevel::Trace);
    assert_eq!(grandchild.effective_level().await.unwrap(), LogLevel::Trace);
    grandchild.debug("debug").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["log", "network", "tcp", "debug"])).await,
        Some(Value::String("debug".to_owned()))
    );
}

#[tokio::test]
async fn invalid_hierarchical_levels_fall_back_to_the_parent() {
    let storage = Arc::new(MemoryStorage::new());
    let root = HierarchicalLogger::new(storage.clone(), Path::from(["log"]));
    let child = root.child("child").unwrap();
    root.set_level(Some(LogLevel::Info)).await.unwrap();
    let level_path = Path::from(["log", "child", "level"]);

    AsyncReceiver::accept_value(
        storage.as_ref(),
        Value::String("verbose".to_owned()),
        level_path.clone(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(child.local_level().await.unwrap(), None);
    assert_eq!(child.effective_level().await.unwrap(), LogLevel::Info);

    AsyncReceiver::accept_value(storage.as_ref(), Value::Integer(7), level_path, None)
        .await
        .unwrap();
    assert_eq!(child.local_level().await.unwrap(), None);
    assert_eq!(child.effective_level().await.unwrap(), LogLevel::Info);
    root.set_level(Some(LogLevel::Error)).await.unwrap();
    assert_eq!(child.effective_level().await.unwrap(), LogLevel::Error);
}

#[tokio::test]
async fn hierarchical_child_levels_are_immediate_and_level_names_are_reserved() {
    let storage = Arc::new(MemoryStorage::new());
    let root = HierarchicalLogger::new(storage.clone(), Path::from(["root"]));
    let child = root
        .child_with_level("child", LogLevel::Debug)
        .await
        .unwrap();
    assert_eq!(child.local_level().await.unwrap(), Some(LogLevel::Debug));
    assert_eq!(child.effective_level().await.unwrap(), LogLevel::Debug);
    assert_eq!(root.effective_level().await.unwrap(), LogLevel::Warning);
    assert_eq!(
        current_value(&storage, Path::from(["root", "child", "level"])).await,
        Some(Value::String("debug".to_owned()))
    );

    child.set_level(Some(LogLevel::Error)).await.unwrap();
    assert_eq!(child.effective_level().await.unwrap(), LogLevel::Error);
    assert_eq!(
        current_value(&storage, Path::from(["root", "child", "level"])).await,
        Some(Value::String("error".to_owned()))
    );
    assert!(matches!(
        root.child("level"),
        Err(ComponentError::Logging(_))
    ));

    let trait_child = Logger::child_with_level(&root, "trait", LogLevel::Info)
        .await
        .unwrap();
    assert_eq!(trait_child.level().await.unwrap(), LogLevel::Info);
    assert_eq!(
        current_value(&storage, Path::from(["root", "trait", "level"])).await,
        Some(Value::String("info".to_owned()))
    );
}

#[tokio::test]
async fn storage_node_loggers_build_the_full_parent_chain() {
    let storage = Arc::new(MemoryStorage::new());
    let root = HierarchicalLogger::new(storage.clone(), Path::from(["log"]));
    let node = StorageNode::new(storage.clone(), Path::from(["log", "network"]));
    let logger = node.logger().unwrap();
    assert_eq!(logger.path(), &Path::from(["log", "network"]));
    root.set_level(Some(LogLevel::Info)).await.unwrap();
    assert_eq!(logger.effective_level().await.unwrap(), LogLevel::Info);
    logger.info("message").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["log", "network", "info"])).await,
        Some(Value::String("message".to_owned()))
    );

    let reserved = StorageNode::new(storage.clone(), Path::from(["log", "level"]));
    assert!(matches!(reserved.logger(), Err(ComponentError::Logging(_))));
    let other =
        HierarchicalLogger::at_path(storage.clone(), Path::from(["other", "child"])).unwrap();
    assert_eq!(other.path(), &Path::from(["other", "child"]));
    assert_eq!(other.effective_level().await.unwrap(), LogLevel::Warning);

    let trait_logger: Arc<dyn Logger> = Arc::new(other);
    trait_logger
        .receiver()
        .accept_value(Value::String("raw".to_owned()), Path::from(["raw"]), None)
        .await
        .unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["raw"])).await,
        Some(Value::String("raw".to_owned()))
    );
}

#[tokio::test]
async fn no_logger_stores_levels_but_swallows_every_message() {
    let logger = NoLogger::default();
    assert_eq!(logger.current_level(), LogLevel::Warning);
    assert_eq!(logger.level().await.unwrap(), LogLevel::Warning);
    assert_eq!(logger.path(), &Path::empty());

    logger.set_level(Some(LogLevel::Info)).await.unwrap();
    for level in [
        LogLevel::Trace,
        LogLevel::Debug,
        LogLevel::Info,
        LogLevel::Warning,
        LogLevel::Error,
    ] {
        logger.log(level, "ignored").await.unwrap();
    }
    logger.trace("ignored").await.unwrap();
    logger.error("ignored").await.unwrap();
    assert_eq!(logger.current_level(), LogLevel::Info);
    logger
        .receiver()
        .accept_value(
            Value::String("ignored".to_owned()),
            Path::from(["ignored"]),
            None,
        )
        .await
        .unwrap();

    logger.set_level(None).await.unwrap();
    assert_eq!(logger.current_level(), LogLevel::Warning);
}

#[tokio::test]
async fn no_logger_children_snapshot_levels_and_are_independent() {
    let root = NoLogger::new();
    root.set_level(Some(LogLevel::Debug)).await.unwrap();
    let child = root.child("sub");
    assert_eq!(child.current_level(), LogLevel::Debug);
    assert_eq!(child.path(), &Path::empty());

    child.set_level(Some(LogLevel::Error)).await.unwrap();
    assert_eq!(child.current_level(), LogLevel::Error);
    assert_eq!(root.current_level(), LogLevel::Debug);

    let other = Logger::child_with_level(&root, "other", LogLevel::Trace)
        .await
        .unwrap();
    assert_eq!(other.level().await.unwrap(), LogLevel::Trace);
    assert_eq!(other.path(), Path::empty());
    assert_eq!(root.current_level(), LogLevel::Debug);
}

#[tokio::test]
async fn empty_optional_loggers_are_noops_and_keep_empty_children() {
    let wrapper = OptionalLogger::default();
    assert!(wrapper.logger().is_none());
    assert_eq!(wrapper.level().await.unwrap(), LogLevel::Warning);
    assert_eq!(wrapper.path(), Path::empty());

    wrapper.set_level(Some(LogLevel::Error)).await.unwrap();
    wrapper.error("ignored").await.unwrap();
    assert_eq!(wrapper.level().await.unwrap(), LogLevel::Warning);
    assert!(wrapper.logger().is_none());
    wrapper
        .receiver()
        .accept_value(
            Value::String("ignored".to_owned()),
            Path::from(["ignored"]),
            None,
        )
        .await
        .unwrap();

    let child = wrapper.child("sub").unwrap();
    assert_eq!(child.level().await.unwrap(), LogLevel::Warning);
    assert_eq!(child.path(), Path::empty());
    let child_with_level = wrapper
        .child_with_level("sub", LogLevel::Error)
        .await
        .unwrap();
    assert_eq!(child_with_level.level().await.unwrap(), LogLevel::Warning);
    assert_eq!(child_with_level.path(), Path::empty());
    assert!(wrapper.logger().is_none());
}

#[tokio::test]
async fn optional_loggers_delegate_and_allow_replacing_the_backend() {
    let storage = Arc::new(MemoryStorage::new());
    let backend = Arc::new(SimpleLogger::new(
        storage.clone(),
        Path::from(["root"]),
        Some(LogLevel::Info),
    ));
    let logger: Arc<dyn Logger> = backend.clone();
    let wrapper = OptionalLogger::new(Some(logger.clone()));
    assert!(Arc::ptr_eq(&wrapper.logger().unwrap(), &logger));
    assert_eq!(wrapper.path(), Path::from(["root"]));
    let receiver = wrapper.receiver();
    let expected_receiver: Arc<dyn AsyncReceiver> = storage.clone();
    assert!(Arc::ptr_eq(&receiver, &expected_receiver));

    wrapper.set_level(Some(LogLevel::Debug)).await.unwrap();
    assert_eq!(backend.current_level(), LogLevel::Debug);
    wrapper.info("message").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["root", "info"])).await,
        Some(Value::String("message".to_owned()))
    );

    let child = wrapper.child("child").unwrap();
    assert_eq!(child.path(), Path::from(["root", "child"]));
    assert_eq!(child.level().await.unwrap(), LogLevel::Debug);
    child.info("child").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["root", "child", "info"])).await,
        Some(Value::String("child".to_owned()))
    );
    let limited = wrapper
        .child_with_level("limited", LogLevel::Error)
        .await
        .unwrap();
    assert_eq!(limited.level().await.unwrap(), LogLevel::Error);
    assert_eq!(backend.current_level(), LogLevel::Debug);

    wrapper.set_logger(None);
    assert!(wrapper.logger().is_none());
    assert_eq!(wrapper.level().await.unwrap(), LogLevel::Warning);
    wrapper.error("dropped").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["root", "error"])).await,
        None
    );

    let replacement = Arc::new(SimpleLogger::new(
        storage.clone(),
        Path::from(["new"]),
        Some(LogLevel::Info),
    ));
    wrapper.set_logger(Some(replacement));
    wrapper.info("arrived").await.unwrap();
    assert_eq!(
        current_value(&storage, Path::from(["new", "info"])).await,
        Some(Value::String("arrived".to_owned()))
    );
    assert_eq!(
        current_value(&storage, Path::from(["root", "info"])).await,
        Some(Value::String("message".to_owned()))
    );
}
