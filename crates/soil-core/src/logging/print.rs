use std::io::Write;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use super::{DEFAULT_LOG_LEVEL, LogLevel, Logger, NoLogger};
use crate::Path;
use crate::components::{AsyncReceiver, ComponentError};

pub struct PrintLogger {
    path: Path,
    level: AtomicU8,
    writer: Arc<Mutex<Box<dyn Write + Send>>>,
}

impl PrintLogger {
    pub fn new(path: Path, level: Option<LogLevel>) -> Self {
        Self::with_writer(path, level, Box::new(std::io::stdout()))
    }

    pub fn with_writer(path: Path, level: Option<LogLevel>, writer: Box<dyn Write + Send>) -> Self {
        Self {
            path,
            level: AtomicU8::new(level.unwrap_or(DEFAULT_LOG_LEVEL).priority()),
            writer: Arc::new(Mutex::new(writer)),
        }
    }

    fn from_shared(path: Path, level: LogLevel, writer: Arc<Mutex<Box<dyn Write + Send>>>) -> Self {
        Self {
            path,
            level: AtomicU8::new(level.priority()),
            writer,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn current_level(&self) -> LogLevel {
        level_from_priority(self.level.load(Ordering::Relaxed))
    }

    pub fn is_disabled(&self, level: LogLevel) -> bool {
        level < self.current_level()
    }
}

impl Default for PrintLogger {
    fn default() -> Self {
        Self::new(Path::empty(), None)
    }
}

#[async_trait]
impl Logger for PrintLogger {
    fn path(&self) -> Path {
        PrintLogger::path(self).clone()
    }

    fn receiver(&self) -> Arc<dyn AsyncReceiver> {
        NoLogger::new().receiver()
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
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| ComponentError::Logging("print logger lock is poisoned".to_owned()))?;
        writeln!(
            writer,
            "[{}][{}] {message}",
            level.as_str().to_uppercase(),
            self.path
        )
        .map_err(|error| ComponentError::Logging(error.to_string()))
    }

    fn child(&self, component: &str) -> Result<Arc<dyn Logger>, ComponentError> {
        Ok(Arc::new(Self::from_shared(
            self.path.appending_component(component),
            self.current_level(),
            self.writer.clone(),
        )))
    }
}

fn level_from_priority(priority: u8) -> LogLevel {
    match priority {
        0 => LogLevel::Trace,
        1 => LogLevel::Debug,
        2 => LogLevel::Info,
        3 => LogLevel::Warning,
        4 => LogLevel::Error,
        _ => DEFAULT_LOG_LEVEL,
    }
}
