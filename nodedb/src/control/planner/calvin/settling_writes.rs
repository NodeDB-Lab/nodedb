// SPDX-License-Identifier: BUSL-1.1

//! What a settled request needs from its route, and which requests no route
//! can settle.

use std::collections::BTreeSet;

use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_physical::physical_task::PhysicalTask;

use super::edge_truncate::is_truncate;
use super::is_dependent_predicate;
use crate::Error;
use crate::control::server::shared::session::read_set::{ReadKey, ReadPoint, ReadSetEntry};

/// The refusal of a request in which a predicate write or a TRUNCATE moves one
/// balance beside another write. The wire tests match this text.
pub const SEVERAL_WRITES_REFUSAL: &str = "several writes of one request move the same \
materialized-sum balance and one is a predicate write or a TRUNCATE; run them as separate \
statements.";

/// The refusal of a request that writes one settled source row twice. The wire
/// tests match this text.
pub const SAME_ROW_WRITES_REFUSAL: &str = "several writes of one request rewrite the same source \
row of a materialized sum; run them as separate statements.";

/// Refuse a task set that settles one source row twice.
///
/// Every write of a task set settles before any write stages, so a later write
/// of a row folds its delta from an image the earlier write changes. `reads`
/// names each settled point write by its source row, so a row that ships no
/// delta does not count. Two writes of different rows each fold their own image
/// and pass. The rows of one `BatchUpsert` page settle the same way, so a page
/// that names a row twice is refused too.
pub fn refuse_repeated_settled_rows(reads: &[ReadSetEntry]) -> crate::Result<()> {
    let mut settled_rows = BTreeSet::new();
    for read in reads {
        if let ReadKey::Point {
            repr: ReadPoint::Surrogate(surrogate),
        } = &read.key
            && !settled_rows.insert((read.collection.as_str(), *surrogate))
        {
            return Err(Error::FeatureNotSupported {
                detail: format!(
                    "{SAME_ROW_WRITES_REFUSAL} Collection: {}, row surrogate: {surrogate}.",
                    read.collection
                ),
            });
        }
    }
    Ok(())
}

/// Refuse a request in which a predicate write or a TRUNCATE moves one balance
/// beside another write.
///
/// A request plans as one task set, and every write settles before any write
/// stages. So a later write folds its delta from rows the earlier write changes,
/// and the balance drifts from the source sum. A transaction block does not
/// help: its overlay holds neither write yet. A balance is one column of a target
/// row, so two sum columns of one row pass.
pub fn refuse_several_settling_writes(tasks: &[PhysicalTask]) -> crate::Result<()> {
    if !tasks
        .iter()
        .any(|task| is_dependent_predicate(&task.plan) || is_truncate(&task.plan))
    {
        return Ok(());
    }
    let mut balances = BTreeSet::new();
    for task in tasks {
        if let PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
            collection,
            document_id,
            column,
            ..
        }) = &task.plan
            && !balances.insert((collection.as_str(), document_id.as_str(), column.as_str()))
        {
            return Err(Error::FeatureNotSupported {
                detail: format!(
                    "{SEVERAL_WRITES_REFUSAL} Balance: column '{column}' of target '{collection}'."
                ),
            });
        }
    }
    Ok(())
}

/// Whether a settled request ships a materialized-sum balance delta, or holds
/// the source reads its deltas were folded from. Such a request commits through
/// the deterministic scheduler. A gateway forward applies tasks one by one and
/// checks no read.
pub fn ships_balance_delta(tasks: &[PhysicalTask], reads: &[ReadSetEntry]) -> bool {
    !reads.is_empty()
        || tasks.iter().any(|task| {
            matches!(
                task.plan,
                PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta { .. })
            )
        })
}

#[cfg(test)]
#[path = "settling_writes_tests.rs"]
mod tests;
