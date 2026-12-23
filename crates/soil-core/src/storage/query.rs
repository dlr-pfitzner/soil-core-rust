use crate::{Path, Timestamp};

#[derive(Clone, Debug)]
pub struct Query {
    pub path: Path,
    pub start: Option<Timestamp>,
    pub end: Option<Timestamp>,
    pub depth: Option<u64>,
    pub count: Option<u64>,
}

impl Query {
    pub fn new(path: Path) -> Self {
        Self {
            path,
            start: None,
            end: None,
            depth: None,
            count: None,
        }
    }

    pub fn with_range(mut self, start: Option<Timestamp>, end: Option<Timestamp>) -> Self {
        self.start = start;
        self.end = end;
        self
    }

    pub fn with_depth(mut self, depth: Option<u64>) -> Self {
        self.depth = depth;
        self
    }

    pub fn with_count(mut self, count: Option<u64>) -> Self {
        self.count = count;
        self
    }
}
