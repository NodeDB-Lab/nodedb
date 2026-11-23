// SPDX-License-Identifier: Apache-2.0

//! Column resolution for the columns a write sets.
//!
//! A read resolves `_ts_system`, `_ts_valid_from` and `_ts_valid_until` on
//! a bitemporal relation. A write sets only the two valid-time columns, and
//! only on a bitemporal target.

use super::columns::TableScope;
use crate::error::{Result, SqlError};

impl TableScope {
    /// Reject `column` as a column a write to this scope's target sets.
    ///
    /// The target is the relation the scope adds first. `_ts_system` is
    /// refused on every target, and a valid-time column on a target that
    /// is not bitemporal. Every other name resolves as a read does.
    pub fn check_write_name(&self, column: &str) -> Result<()> {
        let target = self.first_relation().ok_or_else(|| SqlError::Parse {
            detail: format!("column '{column}' is set with no write target in scope"),
        })?;
        crate::valid_time::check_write_column(&target.name, target.info.bitemporal, column)?;
        self.check_name(None, column)
    }
}
