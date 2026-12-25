use std::sync::Arc;

use super::{Logger, OptionalLogger};

pub trait LogContainer {
    fn set_logger(&self, logger: Option<Arc<dyn Logger>>);
    fn get_logger(&self) -> Option<Arc<dyn Logger>>;
}

pub struct LoggerProvider {
    log: OptionalLogger,
}

impl LoggerProvider {
    pub fn new(logger: Option<Arc<dyn Logger>>) -> Self {
        Self {
            log: OptionalLogger::new(logger),
        }
    }

    pub fn set_logger(&self, logger: Option<Arc<dyn Logger>>) {
        self.log.set_logger(logger);
    }

    pub fn get_logger(&self) -> Option<Arc<dyn Logger>> {
        self.log.logger()
    }

    pub fn log(&self) -> &OptionalLogger {
        &self.log
    }
}

impl Default for LoggerProvider {
    fn default() -> Self {
        Self::new(None)
    }
}

impl LogContainer for LoggerProvider {
    fn set_logger(&self, logger: Option<Arc<dyn Logger>>) {
        LoggerProvider::set_logger(self, logger);
    }

    fn get_logger(&self) -> Option<Arc<dyn Logger>> {
        LoggerProvider::get_logger(self)
    }
}

impl LogContainer for OptionalLogger {
    fn set_logger(&self, logger: Option<Arc<dyn Logger>>) {
        OptionalLogger::set_logger(self, logger);
    }

    fn get_logger(&self) -> Option<Arc<dyn Logger>> {
        self.logger()
    }
}
