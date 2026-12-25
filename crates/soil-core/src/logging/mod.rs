mod hierarchical;
mod level;
mod logger;
mod no;
mod optional;
mod simple;

pub use hierarchical::HierarchicalLogger;
pub use level::{DEFAULT_LOG_LEVEL, LogLevel};
pub use logger::Logger;
pub use no::NoLogger;
pub use optional::OptionalLogger;
pub use simple::{DefaultLogger, SimpleLogger};

#[cfg(test)]
mod tests;
