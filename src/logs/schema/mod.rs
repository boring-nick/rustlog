pub mod message;

use crate::error::Error;
use chrono::{DateTime, TimeDelta, Utc};
use schemars::JsonSchema;
use serde::Deserialize;

/// Enough for any full month
pub const MAX_LOGS_RANGE_DAYS: i64 = 31;

#[derive(Deserialize, JsonSchema, Clone, Copy, Debug)]
pub struct LogRangeParams {
    /// RFC 3339 start date
    pub from: Option<DateTime<Utc>>,
    /// RFC 3339 end date
    pub to: Option<DateTime<Utc>>,
}

impl LogRangeParams {
    pub fn range(&self) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
        self.from.zip(self.to)
    }

    /// The range for a request that returns the logs themselves, at most `MAX_LOGS_RANGE_DAYS` long.
    pub fn logs_range(&self) -> Result<Option<(DateTime<Utc>, DateTime<Utc>)>, Error> {
        match self.range() {
            Some((from, to)) if to - from > TimeDelta::days(MAX_LOGS_RANGE_DAYS) => {
                Err(Error::InvalidParam(format!(
                    "`from` and `to` can be at most {MAX_LOGS_RANGE_DAYS} days apart"
                )))
            }
            range => Ok(range),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::LogRangeParams;

    fn range(from: Option<&str>, to: Option<&str>) -> LogRangeParams {
        LogRangeParams {
            from: from.map(|date| date.parse().unwrap()),
            to: to.map(|date| date.parse().unwrap()),
        }
    }

    #[test]
    fn logs_range_is_capped() {
        let start = Some("2026-12-01T00:00:00Z");

        let full_month = range(start, Some("2027-01-01T00:00:00Z"));
        assert_eq!(full_month.logs_range().unwrap(), full_month.range());

        let too_long = range(start, Some("2027-01-01T00:00:01Z"));
        assert!(too_long.logs_range().is_err());

        assert!(range(start, None).logs_range().unwrap().is_none());
    }
}
