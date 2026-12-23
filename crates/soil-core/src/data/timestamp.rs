use std::time::{SystemTime, UNIX_EPOCH};

use thiserror::Error;

#[derive(Debug, Error, Clone, Copy, Eq, PartialEq)]
pub enum TimestampError {
    #[error("timestamp must be finite")]
    NonFinite,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Timestamp(i64);

impl Timestamp {
    pub const MIN_UNIX_MICROS: i64 = -62_135_596_800_000_000;
    pub const MAX_UNIX_MICROS: i64 = 253_402_300_799_999_999;

    pub const fn from_unix_micros(micros: i64) -> Self {
        let micros = if micros < Self::MIN_UNIX_MICROS {
            Self::MIN_UNIX_MICROS
        } else if micros > Self::MAX_UNIX_MICROS {
            Self::MAX_UNIX_MICROS
        } else {
            micros
        };
        Self(micros)
    }

    pub fn from_unix_seconds(seconds: f64) -> Result<Self, TimestampError> {
        if !seconds.is_finite() {
            return Err(TimestampError::NonFinite);
        }
        let micros = seconds * 1_000_000.0;
        if micros <= Self::MIN_UNIX_MICROS as f64 {
            return Ok(Self::from_unix_micros(Self::MIN_UNIX_MICROS));
        }
        if micros >= Self::MAX_UNIX_MICROS as f64 {
            return Ok(Self::from_unix_micros(Self::MAX_UNIX_MICROS));
        }
        Ok(Self::from_unix_micros(round_half_even(micros) as i64))
    }

    pub fn now() -> Self {
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(duration) => {
                let micros = duration.as_micros().min(i64::MAX as u128) as i64;
                Self::from_unix_micros(micros)
            }
            Err(error) => {
                let micros = error.duration().as_micros().min(i64::MAX as u128) as i64;
                Self::from_unix_micros(-micros)
            }
        }
    }

    pub const fn as_unix_micros(self) -> i64 {
        self.0
    }

    pub fn as_unix_seconds(self) -> f64 {
        self.0 as f64 / 1_000_000.0
    }
}

fn round_half_even(value: f64) -> f64 {
    let floor = value.floor();
    let fraction = value - floor;
    if fraction < 0.5 {
        floor
    } else if fraction > 0.5 {
        floor + 1.0
    } else if (floor as i64) % 2 == 0 {
        floor
    } else {
        floor + 1.0
    }
}

#[cfg(test)]
mod tests {
    use super::{Timestamp, TimestampError};

    #[test]
    fn round_trips_microseconds() {
        let timestamp = Timestamp::from_unix_seconds(1_700_000_000.125).unwrap();
        assert_eq!(timestamp.as_unix_micros(), 1_700_000_000_125_000);
        assert_eq!(
            Timestamp::from_unix_seconds(timestamp.as_unix_seconds()).unwrap(),
            timestamp
        );
    }

    #[test]
    fn clamps_and_rejects() {
        assert_eq!(
            Timestamp::from_unix_seconds(-1e300)
                .unwrap()
                .as_unix_micros(),
            Timestamp::MIN_UNIX_MICROS
        );
        assert_eq!(
            Timestamp::from_unix_seconds(1e300)
                .unwrap()
                .as_unix_micros(),
            Timestamp::MAX_UNIX_MICROS
        );
        assert_eq!(
            Timestamp::from_unix_seconds(f64::NAN),
            Err(TimestampError::NonFinite)
        );
    }
}
