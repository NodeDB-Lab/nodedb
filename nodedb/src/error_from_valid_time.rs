// SPDX-License-Identifier: BUSL-1.1

//! The valid-time errors of a document write into the crate error.

use nodedb_physical::physical_plan::{EmptyValidTime, ValidTimeRowMissing};

use crate::Error;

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
