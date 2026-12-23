// SPDX-License-Identifier: BUSL-1.1

//! The subquery side of a `CHECK`: what the write being judged knows about
//! the values its subquery returned.

use std::sync::Arc;

use nodedb_physical::physical_plan::CheckFacts;
use nodedb_types::Value;

use super::compiled::CompiledCheckConstraint;
use crate::bridge::envelope::ErrorCode;

/// The subquery values a subquery `CHECK` is judged against.
///
/// The Data Plane never runs the subquery. A write judged with no values is
/// refused, so a route that carries none never stores an unjudged row.
#[derive(Debug, Clone, Default)]
pub enum CheckSubqueries {
    /// The write carries no values. A subquery `CHECK` refuses it.
    #[default]
    Unresolved,
    /// The stage that took the write judged its post-image already: the apply
    /// is a commit, a replica's install or a WAL replay. A subquery `CHECK`
    /// is not judged again.
    Judged,
    /// The values the Control Plane resolved for the write.
    Resolved(Arc<[CheckFacts]>),
}

impl CheckSubqueries {
    /// The values `check` is judged against. `None` when an earlier stage
    /// judged it.
    pub(super) fn values_of(
        &self,
        check: &CompiledCheckConstraint,
    ) -> Result<Option<&Value>, ErrorCode> {
        let facts: &[CheckFacts] = match self {
            Self::Judged => return Ok(None),
            Self::Unresolved => &[],
            Self::Resolved(facts) => facts,
        };
        facts
            .iter()
            .find(|fact| fact.constraint == check.name && fact.check_sql == check.check_sql)
            .map(|fact| Some(&fact.values))
            .ok_or_else(|| ErrorCode::Unsupported {
                detail: format!(
                    "CHECK constraint '{}' reads a subquery, and this write carries no values \
                     for it: {}. Run the write as a SQL statement, or retry it when the \
                     constraint changed in the meantime",
                    check.name, check.check_sql
                ),
            })
    }
}
