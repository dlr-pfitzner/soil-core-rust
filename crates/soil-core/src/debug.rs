use std::io::Write;
use std::sync::Mutex;

use async_trait::async_trait;

use crate::components::{AsyncReceiver, ComponentError, Receiver};
use crate::storage::StorageError;
use crate::{Path, SampleTree, Timestamp};

pub struct PrintReceiver {
    date_format: String,
    writer: Mutex<Box<dyn Write + Send>>,
}

impl PrintReceiver {
    pub fn new(date_format: impl Into<String>) -> Self {
        Self::with_writer(date_format, Box::new(std::io::stdout()))
    }

    pub fn with_writer(date_format: impl Into<String>, writer: Box<dyn Write + Send>) -> Self {
        Self {
            date_format: date_format.into(),
            writer: Mutex::new(writer),
        }
    }

    pub fn convert_path(&self, path: &Path) -> String {
        path.iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(">")
    }

    pub fn convert_time(&self, time: Option<Timestamp>) -> String {
        time.map_or_else(
            || "Now".to_owned(),
            |time| time.format_with(&self.date_format),
        )
    }

    pub fn accept_tree(&self, tree: &SampleTree, path: &Path) -> Result<(), StorageError> {
        let mut writer = self.writer.lock().map_err(|_| StorageError::Poisoned)?;
        print_tree(&mut **writer, tree, path, &self.date_format)
    }
}

impl Default for PrintReceiver {
    fn default() -> Self {
        Self::new("%H:%M:%S %d.%m.%Y")
    }
}

impl Receiver for PrintReceiver {
    fn accept(&self, tree: &SampleTree, path: &Path) -> Result<(), StorageError> {
        self.accept_tree(tree, path)
    }
}

#[async_trait]
impl AsyncReceiver for PrintReceiver {
    async fn accept(&self, tree: SampleTree, path: Path) -> Result<(), ComponentError> {
        Ok(self.accept_tree(&tree, &path)?)
    }
}

fn print_tree(
    writer: &mut dyn Write,
    tree: &SampleTree,
    path: &Path,
    date_format: &str,
) -> Result<(), StorageError> {
    let path_string = path
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(">");
    for sample in &tree.samples {
        let time = sample
            .timestamp
            .map_or_else(|| "Now".to_owned(), |time| time.format_with(date_format));
        writeln!(writer, "{path_string}: {} ({time})", sample.value)?;
    }
    for (name, child) in &tree.children {
        print_tree(writer, child, &path.appending_component(name), date_format)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::{self, Write};
    use std::sync::{Arc, Mutex};

    use super::PrintReceiver;
    use crate::components::Receiver;
    use crate::{Path, Sample, SampleTree, Timestamp, Value};

    #[derive(Clone, Default)]
    struct SharedWriter(Arc<Mutex<Vec<u8>>>);

    impl SharedWriter {
        fn contents(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    impl Write for SharedWriter {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buffer);
            Ok(buffer.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn prints_samples_recursively_with_relative_paths() {
        let writer = SharedWriter::default();
        let receiver = PrintReceiver::with_writer("%H:%M:%S %d.%m.%Y", Box::new(writer.clone()));
        let tree = SampleTree::new(
            vec![Sample::new(
                Value::Integer(1),
                Some(Timestamp::from_unix_micros(1_000_000)),
            )],
            std::collections::BTreeMap::from([(
                "b".to_owned(),
                SampleTree::of_value(Value::from("x"), None),
            )]),
        );
        receiver.accept(&tree, &Path::from(["a"])).unwrap();
        assert_eq!(
            writer.contents(),
            "a: 1 (00:00:01 01.01.1970)\na>b: 'x' (Now)\n"
        );
        assert_eq!(receiver.convert_path(&Path::from(["a", "b"])), "a>b");
        assert_eq!(receiver.convert_time(None), "Now");
    }
}
