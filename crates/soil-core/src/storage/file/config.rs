use std::sync::Arc;

use super::format::{BinarySampleFileFormat, SampleFileFormat};
use super::naming::{EscapedFileNaming, FileNaming};
use super::storage::FileDurability;

#[derive(Clone)]
pub struct FileStorageConfig {
    pub(crate) format: Arc<dyn SampleFileFormat>,
    pub(crate) naming: Arc<dyn FileNaming>,
    pub(crate) durability: FileDurability,
    pub(crate) maximum_file_size: Option<u64>,
    pub(crate) multi_process: bool,
}

impl Default for FileStorageConfig {
    fn default() -> Self {
        Self {
            format: Arc::new(BinarySampleFileFormat::new()),
            naming: Arc::new(EscapedFileNaming::new()),
            durability: FileDurability::BestEffort,
            maximum_file_size: None,
            multi_process: false,
        }
    }
}

impl FileStorageConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_format(mut self, format: Arc<dyn SampleFileFormat>) -> Self {
        self.format = format;
        self
    }

    pub fn with_naming(mut self, naming: Arc<dyn FileNaming>) -> Self {
        self.naming = naming;
        self
    }

    pub fn with_durability(mut self, durability: FileDurability) -> Self {
        self.durability = durability;
        self
    }

    pub fn with_maximum_file_size(mut self, maximum: u64) -> Self {
        self.maximum_file_size = Some(maximum);
        self
    }

    pub fn with_multi_process(mut self, enabled: bool) -> Self {
        self.multi_process = enabled;
        self
    }
}
