use super::FileStorage;
use super::test_support::{TestDirectory, pruned, time};
use crate::components::{Provider, Storage};
use crate::storage::{MemoryStorage, Query};
use crate::{Path, Sample, SampleTree, Timestamp, Value};

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn index(&mut self, length: usize) -> usize {
        (self.next() % length as u64) as usize
    }

    fn time(&mut self) -> Timestamp {
        time(1000.0 + (self.next() % 400) as f64 / 8.0)
    }

    fn bound(&mut self) -> Option<Timestamp> {
        (self.next() % 2 == 0).then(|| self.time())
    }

    fn depth(&mut self) -> Option<u64> {
        [None, Some(0), Some(1)][self.index(3)]
    }

    fn count(&mut self) -> Option<u64> {
        [None, Some(0), Some(1), Some(3)][self.index(4)]
    }
}

#[test]
fn random_operations_match_memory_storage() {
    for (seed, maximum_file_size) in [(1, Some(1)), (2, Some(40)), (3, Some(200)), (4, None)] {
        run_random_operations(seed, maximum_file_size);
    }
}

fn run_random_operations(seed: u64, maximum_file_size: Option<u64>) {
    let temporary = TestDirectory::new();
    let directory = temporary.storage_directory();
    let mut file = make_storage(&directory, maximum_file_size);
    let memory = MemoryStorage::new();
    let mut random = Random(seed);
    let paths = [
        Path::empty(),
        Path::from(["a"]),
        Path::from(["a", "b"]),
        Path::from(["c"]),
    ];
    let mut newest = 0.0;
    for step in 0..200u64 {
        let path = paths[random.index(paths.len())].clone();
        match random.index(10) {
            0..=3 => {
                newest += (random.next() % 3) as f64 / 8.0;
                let count = 1 + random.index(3);
                let samples = (0..count)
                    .map(|index| {
                        Sample::new(
                            Value::Integer((step * 10 + index as u64) as i64),
                            Some(time(1000.0 + newest)),
                        )
                    })
                    .collect();
                accept(
                    &file,
                    &memory,
                    SampleTree::new(samples, Default::default()),
                    &path,
                );
            }
            4..=6 => {
                let count = 1 + random.index(4);
                let samples = (0..count)
                    .map(|index| {
                        Sample::new(
                            Value::String(format!("{step}-{index}")),
                            Some(random.time()),
                        )
                    })
                    .collect();
                accept(
                    &file,
                    &memory,
                    SampleTree::new(samples, Default::default()),
                    &path,
                );
            }
            7 => {
                let query = Query::new(path)
                    .with_range(random.bound(), random.bound())
                    .with_depth(random.depth())
                    .with_count(random.count());
                file.delete(&query).unwrap();
                memory.delete(&query).unwrap();
            }
            8 => {
                file = make_storage(&directory, maximum_file_size);
            }
            _ => {}
        }
        let query_path = paths[random.index(paths.len())].clone();
        let query = Query::new(query_path)
            .with_range(random.bound(), random.bound())
            .with_depth(random.depth())
            .with_count(random.count());
        assert_eq!(
            pruned(&file.read(&query).unwrap()),
            pruned(&memory.read(&query).unwrap()),
            "seed={seed}, step={step}, query={query:?}"
        );
    }
    drop(file);
    let reopened = make_storage(&directory, maximum_file_size);
    let query = Query::new(Path::empty());
    assert_eq!(
        pruned(&reopened.read(&query).unwrap()),
        pruned(&memory.read(&query).unwrap()),
        "seed={seed} after final reopen"
    );
}

fn make_storage(directory: &std::path::Path, maximum_file_size: Option<u64>) -> FileStorage {
    maximum_file_size.map_or_else(
        || FileStorage::new(directory),
        |maximum| FileStorage::with_maximum_file_size(directory, maximum).unwrap(),
    )
}

fn accept(file: &FileStorage, memory: &MemoryStorage, tree: SampleTree, path: &Path) {
    file.accept_at(&tree, path, time(2000.0)).unwrap();
    memory.accept_at(&tree, path, time(2000.0)).unwrap();
}
