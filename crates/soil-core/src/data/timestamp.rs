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

    pub fn current() -> Self {
        Self::now()
    }

    pub fn time_interval_since1970(self) -> f64 {
        self.as_unix_seconds()
    }

    pub fn from_time_interval_since1970(seconds: f64) -> Result<Self, TimestampError> {
        Self::from_unix_seconds(seconds)
    }

    pub fn from_time_interval_since1970_clamped(seconds: f64) -> Result<Self, TimestampError> {
        if seconds == f64::INFINITY {
            return Ok(Self::from_unix_micros(Self::MAX_UNIX_MICROS));
        }
        if seconds == f64::NEG_INFINITY {
            return Ok(Self::from_unix_micros(Self::MIN_UNIX_MICROS));
        }
        Self::from_unix_seconds(seconds)
    }

    pub fn adding(self, interval: f64) -> Result<Self, TimestampError> {
        Self::from_unix_seconds(self.as_unix_seconds() + interval)
    }

    pub fn is_very_close_to(self, other: Self, max_difference: f64) -> bool {
        (self.as_unix_seconds() - other.as_unix_seconds()).abs() < max_difference
    }

    pub fn format(self) -> String {
        self.format_with("%d.%m.%Y %H:%M:%S")
    }

    pub fn format_with(self, format: &str) -> String {
        let parts = self.date_time_parts();
        let mut output = String::new();
        let mut characters = format.chars();
        while let Some(character) = characters.next() {
            if character != '%' {
                output.push(character);
                continue;
            }
            let Some(specifier) = characters.next() else {
                output.push('%');
                break;
            };
            match specifier {
                '%' => output.push('%'),
                'Y' => output.push_str(&format!("{:04}", parts.0)),
                'm' => output.push_str(&format!("{:02}", parts.1)),
                'd' => output.push_str(&format!("{:02}", parts.2)),
                'H' => output.push_str(&format!("{:02}", parts.3)),
                'M' => output.push_str(&format!("{:02}", parts.4)),
                'S' => output.push_str(&format!("{:02}", parts.5)),
                _ => {
                    output.push('%');
                    output.push(specifier);
                }
            }
        }
        output
    }

    fn date_time_parts(self) -> (i64, u32, u32, u32, u32, u32) {
        let seconds = self.0.div_euclid(1_000_000);
        let days = seconds.div_euclid(86_400);
        let seconds_of_day = seconds.rem_euclid(86_400);
        let (year, month, day) = civil_from_days(days);
        (
            year,
            month,
            day,
            (seconds_of_day / 3_600) as u32,
            ((seconds_of_day % 3_600) / 60) as u32,
            (seconds_of_day % 60) as u32,
        )
    }
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    if month <= 2 {
        year += 1;
    }
    (year, month as u32, day as u32)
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
        assert_eq!(
            Timestamp::from_time_interval_since1970_clamped(f64::INFINITY)
                .unwrap()
                .as_unix_micros(),
            Timestamp::MAX_UNIX_MICROS
        );
        assert_eq!(
            Timestamp::from_time_interval_since1970_clamped(f64::NEG_INFINITY)
                .unwrap()
                .as_unix_micros(),
            Timestamp::MIN_UNIX_MICROS
        );
    }

    #[test]
    fn formatting_and_comparison_helpers_match_the_reference() {
        let timestamp = Timestamp::from_unix_seconds(1_700_000_000.0).unwrap();
        assert_eq!(timestamp.format(), "14.11.2023 22:13:20");
        assert_eq!(
            timestamp.format_with("%Y-%m-%d %H:%M:%S %%"),
            "2023-11-14 22:13:20 %"
        );
        assert_eq!(
            Timestamp::from_unix_micros(-1).format(),
            "31.12.1969 23:59:59"
        );
        assert_eq!(timestamp.time_interval_since1970(), 1_700_000_000.0);
        assert_eq!(
            timestamp.adding(0.5).unwrap().as_unix_micros(),
            timestamp.as_unix_micros() + 500_000
        );
        let epoch = Timestamp::from_unix_micros(0);
        assert!(epoch.is_very_close_to(epoch.adding(0.0005).unwrap(), 0.001));
        assert!(!epoch.is_very_close_to(epoch.adding(0.001).unwrap(), 0.001));
    }
}
