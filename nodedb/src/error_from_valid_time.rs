// SPDX-License-Identifier: BUSL-1.1

//! The valid-time errors of a write into the crate error.

use nodedb_physical::physical_plan::{EmptyValidTime, ValidTimeRowMissing};
use nodedb_sql::valid_time::ValidTimeWriteError;

use crate::Error;

/// A write refused for how it sets valid time or system time. The planner
/// and every ingest that skips it raise the same refusal.
impl From<ValidTimeWriteError> for Error {
    fn from(fault: ValidTimeWriteError) -> Self {
        let detail = fault.to_string();
        match fault {
            // A value of a kind that is not a time: `42804`.
            ValidTimeWriteError::NotATime { .. } | ValidTimeWriteError::ClauseNotATime { .. } => {
                Self::DatatypeMismatch { detail }
            }
            // A string that spells no instant: `22007`.
            ValidTimeWriteError::BadTimeString { .. }
            | ValidTimeWriteError::ClauseBadTimeString { .. } => {
                Self::InvalidDatetimeFormat { detail }
            }
            // Bounds that leave no instant inside the interval: `22000`.
            ValidTimeWriteError::EmptyInterval { .. }
            | ValidTimeWriteError::ClauseEmptyInterval { .. } => Self::DataException { detail },
            // A target or statement form that writes no valid time: `0A000`.
            ValidTimeWriteError::UnsupportedTarget { .. }
            | ValidTimeWriteError::TemporalClause { .. } => Self::FeatureNotSupported { detail },
            // A column the write must not name, or a bound it must pair.
            ValidTimeWriteError::SystemColumn { .. }
            | ValidTimeWriteError::NotBitemporal { .. }
            | ValidTimeWriteError::UntilWithoutFrom { .. }
            | ValidTimeWriteError::ClauseUntilWithoutFrom { .. } => Self::BadRequest { detail },
            // A plan whose intervals do not line up with its rows.
            ValidTimeWriteError::IntervalCountMismatch { .. } => Self::PlanError { detail },
        }
    }
}

/// A write whose valid interval holds no instant: SQLSTATE `22000`.
impl From<EmptyValidTime> for Error {
    fn from(e: EmptyValidTime) -> Self {
        Self::DataException {
            detail: e.to_string(),
        }
    }
}

/// A page whose valid intervals do not line up with its rows. The plan that
/// built the page is malformed.
impl From<ValidTimeRowMissing> for Error {
    fn from(e: ValidTimeRowMissing) -> Self {
        Self::PlanError {
            detail: e.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_ingest_refusal_keeps_its_class_and_its_message() {
        let error = Error::from(ValidTimeWriteError::NotATime {
            collection: "c".into(),
            column: "_ts_valid_from".into(),
            found: "string".into(),
        });
        assert!(
            matches!(&error, Error::DatatypeMismatch { detail } if detail.contains("_ts_valid_from")),
            "{error:?}"
        );
        let error = Error::from(ValidTimeWriteError::SystemColumn {
            collection: "c".into(),
        });
        assert!(matches!(error, Error::BadRequest { .. }), "{error:?}");
    }

    #[test]
    fn an_empty_interval_is_a_data_exception() {
        let error = Error::from(EmptyValidTime {
            from_ms: 5,
            until_ms: 5,
        });
        assert!(matches!(error, Error::DataException { .. }), "{error:?}");
    }

    #[test]
    fn a_missing_row_interval_is_a_plan_error() {
        let error = Error::from(ValidTimeRowMissing {
            index: 2,
            carried: 1,
        });
        assert!(matches!(error, Error::PlanError { .. }), "{error:?}");
    }
}
