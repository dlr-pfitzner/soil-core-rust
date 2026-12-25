mod format;
mod hierarchical;
mod level;
mod logger;
mod no;
mod optional;
mod print;
mod provider;
mod simple;

pub use format::format_message;
pub use hierarchical::HierarchicalLogger;
pub use level::{DEFAULT_LOG_LEVEL, LogLevel};
pub use logger::Logger;
pub use no::NoLogger;
pub use optional::OptionalLogger;
pub use print::PrintLogger;
pub use provider::{LogContainer, LoggerProvider};
pub use simple::{DefaultLogger, SimpleLogger};

#[cfg(test)]
mod helper_tests;
#[cfg(test)]
mod tests;
