// SPDX-License-Identifier: BUSL-1.1

//! The surrogate of each row a columnar `UPDATE` moves to another primary key.
//!
//! The Data Plane reports the new key of each moved row. The surrogate bound
//! to that key comes from the collection's home, as INSERT takes it, and
//! travels in the write. Every replica and every replay then stores the row
//! under the same surrogate. A key bound earlier keeps its surrogate, so a row
//! that moves back to an old key takes that key's first surrogate.

use nodedb_types::{CollectionKey, Surrogate, Value, value_to_pk_string};

use crate::control::planner::sql_plan_convert::dml::composite_identity;
use crate::control::server::surrogate_exchange::assign_surrogates_routed;
use crate::control::state::SharedState;

use super::resolved_rows::ResolvedRows;
use super::resolver::WriteResolveContext;

/// One row of an update resolve: the primary key it has now, its full
/// post-image, its live version ordinal, and its new primary key when the
/// post-image moves it. A resolve inside a transaction block reports no
/// version.
pub(super) type ResolvedUpdateEntry = (Value, Vec<Value>, Option<i64>, Option<Value>);

/// The rows of a resolved update, without the surrogates of the moved ones.
#[derive(Debug, PartialEq)]
struct SplitEntries {
    rows: Vec<(Value, Vec<Value>)>,
    expected_versions: Vec<i64>,
    /// The identity of each row's new key, aligned with `rows`.
    new_identities: Vec<Option<String>>,
}

/// Bind the new key of every moved row of `entries`, and return the resolved
/// set the write carries.
pub(super) async fn bind_moved_rows(
    state: &SharedState,
    ctx: WriteResolveContext,
    collection: &str,
    entries: Vec<ResolvedUpdateEntry>,
) -> crate::Result<ResolvedRows> {
    let SplitEntries {
        rows,
        expected_versions,
        new_identities,
    } = split_entries(collection, entries)?;
    let moved: Vec<&[u8]> = new_identities
        .iter()
        .flatten()
        .map(|identity| identity.as_bytes())
        .collect();
    let new_surrogates = if moved.is_empty() {
        Vec::new()
    } else {
        let key = CollectionKey::from_qualified_str(ctx.database_id, collection)?;
        let bound =
            assign_surrogates_routed(state, key, ctx.tenant_id, &moved, ctx.trace_id).await?;
        align_surrogates(collection, &new_identities, bound)?
    };
    Ok(ResolvedRows::Update {
        rows,
        expected_versions,
        new_surrogates,
    })
}

/// Split resolved entries into aligned columns. `Err` when only some entries
/// carry a version, or when a new key has no text form.
fn split_entries(
    collection: &str,
    entries: Vec<ResolvedUpdateEntry>,
) -> crate::Result<SplitEntries> {
    let count = entries.len();
    let mut split = SplitEntries {
        rows: Vec::with_capacity(count),
        expected_versions: Vec::with_capacity(count),
        new_identities: Vec::with_capacity(count),
    };
    for (pk, post_image, version, new_key) in entries {
        split.new_identities.push(
            new_key
                .as_ref()
                .map(|key| new_key_identity(collection, key))
                .transpose()?,
        );
        split.rows.push((pk, post_image));
        split.expected_versions.extend(version);
    }
    if !split.expected_versions.is_empty() && split.expected_versions.len() != count {
        return Err(crate::Error::Internal {
            detail: format!(
                "resolve of an UPDATE on '{collection}' reports {} row versions for {count} \
                 rows; nothing is written, run the statement again",
                split.expected_versions.len()
            ),
        });
    }
    Ok(split)
}

/// The identity INSERT binds for `key`: the value's text, or the composite
/// identity of an array of key-column values.
fn new_key_identity(collection: &str, key: &Value) -> crate::Result<String> {
    let identity = match key {
        Value::Array(parts) => parts
            .iter()
            .map(value_to_pk_string)
            .collect::<Option<Vec<String>>>()
            .map(|parts| composite_identity(&parts)),
        single => value_to_pk_string(single),
    };
    identity.ok_or_else(|| crate::Error::RejectedConstraint {
        collection: collection.to_string(),
        constraint: "not_null".to_string(),
        detail: format!(
            "UPDATE sets the primary key to {key:?}, which names no row; \
             set every key column to a value"
        ),
    })
}

/// Lay `bound`, one surrogate per moved row in row order, over all rows.
fn align_surrogates(
    collection: &str,
    new_identities: &[Option<String>],
    bound: Vec<Surrogate>,
) -> crate::Result<Vec<Option<Surrogate>>> {
    let moved = new_identities.iter().flatten().count();
    if bound.len() != moved {
        return Err(crate::Error::Internal {
            detail: format!(
                "UPDATE on '{collection}' bound {} surrogates for {moved} moved rows; \
                 nothing is written, run the statement again",
                bound.len()
            ),
        });
    }
    let mut bound = bound.into_iter();
    Ok(new_identities
        .iter()
        .map(|identity| identity.as_ref().and_then(|_| bound.next()))
        .collect())
}

#[cfg(test)]
#[path = "moved_rows_tests.rs"]
mod tests;
