use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use async_trait::async_trait;

use super::{DEFAULT_LOG_LEVEL, LogLevel, Logger};
use crate::components::{AsyncReceiver, ComponentError};
use crate::{Path, SampleTree};

pub struct NoLogger {
    level: AtomicU8,
    path: Path,
}

impl NoLogger {
    pub const DEFAULT_LEVEL: LogLevel = DEFAULT_LOG_LEVEL;

    pub fn new() -> Self {
        Self::with_level(DEFAULT_LOG_LEVEL, Path::empty())
    }

    fn with_level(level: LogLevel, path: Path) -> Self {
        Self {
            level: AtomicU8::new(level.priority()),
            path,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn receiver(&self) -> Arc<dyn AsyncReceiver> {
        Arc::new(self.clone())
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

    pub fn child(&self, _component: &str) -> Self {
        Self::with_level(self.current_level(), self.path.clone())
    }
}

impl Default for NoLogger {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for NoLogger {
    fn clone(&self) -> Self {
        Self::with_level(self.current_level(), self.path.clone())
    }
}

#[async_trait]
impl Logger for NoLogger {
    fn path(&self) -> Path {
        self.path.clone()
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

    async fn log(&self, _level: LogLevel, _message: &str) -> Result<(), ComponentError> {
        Ok(())
    }

    fn child(&self, component: &str) -> Result<Arc<dyn Logger>, ComponentError> {
        Ok(Arc::new(NoLogger::child(self, component)))
    }
}

#[async_trait]
impl AsyncReceiver for NoLogger {
    async fn accept(&self, _tree: SampleTree, _path: Path) -> Result<(), ComponentError> {
        Ok(())
    }
}
