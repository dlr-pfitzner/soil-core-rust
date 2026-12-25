use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use async_trait::async_trait;

use super::logger::write_log;
use super::{DEFAULT_LOG_LEVEL, LogLevel, Logger};
use crate::Path;
use crate::components::{AsyncReceiver, ComponentError, ReceiverNode};

pub struct SimpleLogger {
    node: ReceiverNode,
    level: AtomicU8,
}

pub type DefaultLogger = SimpleLogger;

impl SimpleLogger {
    pub const DEFAULT_LEVEL: LogLevel = DEFAULT_LOG_LEVEL;

    pub fn new(receiver: Arc<dyn AsyncReceiver>, path: Path, level: Option<LogLevel>) -> Self {
        Self {
            node: ReceiverNode::new(receiver, path),
            level: AtomicU8::new(level.unwrap_or(DEFAULT_LOG_LEVEL).priority()),
        }
    }

    pub fn path(&self) -> &Path {
        self.node.path()
    }

    pub fn receiver(&self) -> Arc<dyn AsyncReceiver> {
        self.node.receiver()
    }

    pub fn current_level(&self) -> LogLevel {
        match self.level.load(Ordering::Relaxed) {
            0 => LogLevel::Trace,
            1 => LogLevel::Debug,
            2 => LogLevel::Info,
            3 => LogLevel::Warning,
            4 => LogLevel::Error,
            _ => DEFAULT_LOG_LEVEL,
        }
    }

    pub fn is_disabled(&self, level: LogLevel) -> bool {
        level < self.current_level()
    }

    pub fn child(&self, component: &str) -> Self {
        Self::new(
            self.receiver(),
            self.node.child(component).path().clone(),
            Some(self.current_level()),
        )
    }
}

#[async_trait]
impl Logger for SimpleLogger {
    fn path(&self) -> Path {
        self.path().clone()
    }

    fn receiver(&self) -> Arc<dyn AsyncReceiver> {
        self.receiver()
    }

    async fn set_level(&self, level: Option<LogLevel>) -> Result<(), ComponentError> {
        self.level.store(
            level.unwrap_or(DEFAULT_LOG_LEVEL).priority(),
            Ordering::Relaxed,
        );
        Ok(())
    }

    async fn level(&self) -> Result<LogLevel, ComponentError> {
        Ok(self.current_level())
    }

    async fn log(&self, level: LogLevel, message: &str) -> Result<(), ComponentError> {
        if self.is_disabled(level) {
            return Ok(());
        }
        write_log(&self.node, level, message).await
    }

    fn child(&self, component: &str) -> Result<Arc<dyn Logger>, ComponentError> {
        Ok(Arc::new(SimpleLogger::child(self, component)))
    }
}
