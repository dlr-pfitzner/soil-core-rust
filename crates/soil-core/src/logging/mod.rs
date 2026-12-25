mod level;
mod logger;
mod simple;

pub use level::{DEFAULT_LOG_LEVEL, LogLevel};
pub use logger::Logger;
pub use simple::{DefaultLogger, SimpleLogger};

#[cfg(test)]
mod tests;
