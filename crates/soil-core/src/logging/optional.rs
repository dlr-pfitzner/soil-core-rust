use std::sync::{Arc, RwLock};

use async_trait::async_trait;

use super::{DEFAULT_LOG_LEVEL, LogLevel, Logger, NoLogger};
use crate::Path;
use crate::components::{AsyncReceiver, ComponentError};

pub struct OptionalLogger {
    logger: RwLock<Option<Arc<dyn Logger>>>,
}

impl OptionalLogger {
    pub fn new(logger: Option<Arc<dyn Logger>>) -> Self {
        Self {
            logger: RwLock::new(logger),
        }
    }

    pub fn set_logger(&self, logger: Option<Arc<dyn Logger>>) {
        *self.logger.write().expect("logger lock poisoned") = logger;
    }

    pub fn logger(&self) -> Option<Arc<dyn Logger>> {
        self.logger.read().expect("logger lock poisoned").clone()
    }

    pub fn path(&self) -> Path {
        self.logger()
            .map(|logger| logger.path())
            .unwrap_or_else(Path::empty)
    }

    pub fn receiver(&self) -> Arc<dyn AsyncReceiver> {
        self.logger()
            .map(|logger| logger.receiver())
            .unwrap_or_else(|| NoLogger::new().receiver())
    }
}

impl Default for OptionalLogger {
    fn default() -> Self {
        Self::new(None)
    }
}

#[async_trait]
impl Logger for OptionalLogger {
    fn path(&self) -> Path {
        OptionalLogger::path(self)
    }

    fn receiver(&self) -> Arc<dyn AsyncReceiver> {
        OptionalLogger::receiver(self)
    }

    async fn set_level(&self, level: Option<LogLevel>) -> Result<(), ComponentError> {
        match self.logger() {
            Some(logger) => logger.set_level(level).await,
            None => Ok(()),
        }
    }

    async fn level(&self) -> Result<LogLevel, ComponentError> {
        match self.logger() {
            Some(logger) => logger.level().await,
            None => Ok(DEFAULT_LOG_LEVEL),
        }
    }

    async fn log(&self, level: LogLevel, message: &str) -> Result<(), ComponentError> {
        match self.logger() {
            Some(logger) => logger.log(level, message).await,
            None => Ok(()),
        }
    }

    fn child(&self, component: &str) -> Result<Arc<dyn Logger>, ComponentError> {
        match self.logger() {
            Some(logger) => logger.child(component),
            None => Ok(Arc::new(Self::new(None))),
        }
    }

    async fn child_with_level(
        &self,
        component: &str,
        level: LogLevel,
    ) -> Result<Arc<dyn Logger>, ComponentError> {
        match self.logger() {
            Some(logger) => logger.child_with_level(component, level).await,
            None => Ok(Arc::new(Self::new(None))),
        }
    }
}
