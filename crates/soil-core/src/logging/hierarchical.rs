use std::sync::Arc;

use async_trait::async_trait;

use super::logger::write_log;
use super::{DEFAULT_LOG_LEVEL, LogLevel, Logger};
use crate::components::{
    AsyncReceiver, AsyncStorage, ComponentError, StorageNode, StringStorageNode,
};
use crate::{Path, Timestamp, Value};

#[derive(Clone)]
pub struct HierarchicalLogger {
    parent: Option<Arc<dyn Logger>>,
    node: StorageNode,
    level_node: StringStorageNode,
}

impl HierarchicalLogger {
    pub const DEFAULT_LEVEL: LogLevel = DEFAULT_LOG_LEVEL;

    pub fn new(storage: Arc<dyn AsyncStorage>, path: Path) -> Self {
        let node = StorageNode::new(storage, path);
        let level_node = node.string_child("level");
        Self {
            parent: None,
            node,
            level_node,
        }
    }

    pub fn at_path(storage: Arc<dyn AsyncStorage>, path: Path) -> Result<Self, ComponentError> {
        let mut logger = Self::new(storage, Path::empty());
        for component in &path {
            logger = logger.child(component)?;
        }
        Ok(logger)
    }

    pub fn path(&self) -> &Path {
        self.node.path()
    }

    pub fn storage(&self) -> Arc<dyn AsyncStorage> {
        self.node.storage()
    }

    pub fn receiver(&self) -> Arc<dyn AsyncReceiver> {
        self.node.receiver().receiver()
    }

    pub async fn local_level(&self) -> Result<Option<LogLevel>, ComponentError> {
        Ok(self
            .level_node
            .get()
            .await?
            .and_then(|raw| LogLevel::from_raw(&raw)))
    }

    pub async fn effective_level(&self) -> Result<LogLevel, ComponentError> {
        if let Some(level) = self.local_level().await? {
            return Ok(level);
        }
        match &self.parent {
            Some(parent) => parent.level().await,
            None => Ok(DEFAULT_LOG_LEVEL),
        }
    }

    pub fn child(&self, component: &str) -> Result<Self, ComponentError> {
        if component == "level" {
            return Err(ComponentError::Logging(
                "the name 'level' is reserved for the log level".to_owned(),
            ));
        }
        let node = self.node.child(component);
        let level_node = node.string_child("level");
        Ok(Self {
            parent: Some(Arc::new(self.clone())),
            node,
            level_node,
        })
    }

    pub async fn child_with_level(
        &self,
        component: &str,
        level: LogLevel,
    ) -> Result<Self, ComponentError> {
        let child = self.child(component)?;
        Logger::set_level(&child, Some(level)).await?;
        Ok(child)
    }
}

#[async_trait]
impl Logger for HierarchicalLogger {
    fn path(&self) -> Path {
        self.path().clone()
    }

    fn receiver(&self) -> Arc<dyn AsyncReceiver> {
        self.receiver()
    }

    async fn set_level(&self, level: Option<LogLevel>) -> Result<(), ComponentError> {
        match level {
            Some(level) => {
                self.level_node
                    .set(level.as_str().to_owned(), Some(Timestamp::now()))
                    .await
            }
            None => {
                self.node
                    .child("level")
                    .set(Value::Null, Some(Timestamp::now()))
                    .await
            }
        }
    }

    async fn level(&self) -> Result<LogLevel, ComponentError> {
        self.effective_level().await
    }

    async fn log(&self, level: LogLevel, message: &str) -> Result<(), ComponentError> {
        if level < self.effective_level().await? {
            return Ok(());
        }
        write_log(&self.node.receiver(), level, message).await
    }

    fn child(&self, component: &str) -> Result<Arc<dyn Logger>, ComponentError> {
        Ok(Arc::new(HierarchicalLogger::child(self, component)?))
    }
}
