use std::sync::Arc;

use async_trait::async_trait;

use super::LogLevel;
use super::format::format_message;
use crate::components::{AsyncReceiver, ComponentError, ReceiverNode};
use crate::{Path, Timestamp, Value};

#[async_trait]
pub trait Logger: Send + Sync {
    fn path(&self) -> Path;
    fn receiver(&self) -> Arc<dyn AsyncReceiver>;
    async fn set_level(&self, level: Option<LogLevel>) -> Result<(), ComponentError>;
    async fn level(&self) -> Result<LogLevel, ComponentError>;
    async fn log(&self, level: LogLevel, message: &str) -> Result<(), ComponentError>;

    async fn log_formatted(
        &self,
        level: LogLevel,
        message: &str,
        arguments: &[String],
    ) -> Result<(), ComponentError> {
        if level < self.level().await? {
            return Ok(());
        }
        self.log(level, &format_message(message, arguments)).await
    }

    fn child(&self, component: &str) -> Result<Arc<dyn Logger>, ComponentError>;

    async fn child_with_level(
        &self,
        component: &str,
        level: LogLevel,
    ) -> Result<Arc<dyn Logger>, ComponentError> {
        let child = self.child(component)?;
        child.set_level(Some(level)).await?;
        Ok(child)
    }

    async fn trace(&self, message: &str) -> Result<(), ComponentError> {
        self.log(LogLevel::Trace, message).await
    }

    async fn debug(&self, message: &str) -> Result<(), ComponentError> {
        self.log(LogLevel::Debug, message).await
    }

    async fn info(&self, message: &str) -> Result<(), ComponentError> {
        self.log(LogLevel::Info, message).await
    }

    async fn warning(&self, message: &str) -> Result<(), ComponentError> {
        self.log(LogLevel::Warning, message).await
    }

    async fn warn(&self, message: &str) -> Result<(), ComponentError> {
        self.log(LogLevel::Warning, message).await
    }

    async fn error(&self, message: &str) -> Result<(), ComponentError> {
        self.log(LogLevel::Error, message).await
    }
}

pub(crate) async fn write_log(
    node: &ReceiverNode,
    level: LogLevel,
    message: &str,
) -> Result<(), ComponentError> {
    node.child(level.as_str())
        .set(Value::String(message.to_owned()), Some(Timestamp::now()))
        .await
}
