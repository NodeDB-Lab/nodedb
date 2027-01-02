// SPDX-License-Identifier: BUSL-1.1

//! Shared lookups every period-lock resolution path in this module uses.

use nodedb_physical::physical_plan::ResolvedSumTarget;
use nodedb_types::Surrogate;

use crate::control::security::catalog::PeriodLockDef;
use crate::control::server::surrogate_exchange::lookup_surrogate_routed;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId, TraceId, TxnId};

/// Request scope shared by every per-row period-lock resolution call within
/// one [`resolve_period_lock_targets`](super::resolve::resolve_period_lock_targets)
/// pass — bundled so the resolver functions stay within a sane argument
/// count.
pub(super) struct PeriodLockScope<'a> {
    pub state: &'a SharedState,
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    /// The open transaction the statement runs in, `None` outside a
    /// transaction block. Every stored-row read goes through its staging
    /// overlay, so the period a write gates on is the row as this transaction
    /// sees it.
    pub read_txn: Option<TxnId>,
    pub trace_id: TraceId,
}

/// The period key a stored row holds in `period_column`, as the text the
/// reference row is bound under, aligned with `nodedb_types::value_to_pk_string`
/// for every scalar type that a period lock accepts (while keeping floats,
/// booleans, and nulls excluded). `None` for a row with no period.
pub(super) fn period_key_text_value(
    row: &nodedb_types::Value,
    period_column: &str,
) -> Option<String> {
    match row.get(period_column)? {
        nodedb_types::Value::String(text)
        | nodedb_types::Value::Uuid(text)
        | nodedb_types::Value::Ulid(text)
        | nodedb_types::Value::Regex(text) => Some(text.clone()),
        nodedb_types::Value::Integer(number) => Some(number.to_string()),
        nodedb_types::Value::Decimal(d) => Some(nodedb_types::canonical_decimal_key_text(*d)),
        nodedb_types::Value::DateTime(dt) | nodedb_types::Value::NaiveDateTime(dt) => {
            Some(dt.to_iso8601())
        }
        nodedb_types::Value::Duration(d) => Some(d.to_string()),
        nodedb_types::Value::Bytes(bytes) => Some(format!("\\x{}", hex::encode(bytes))),
        _ => None,
    }
}

/// Extract the period key from a submitted MessagePack body after evaluating
/// generated columns and coercing declared types under `coercer`, matching the
/// row the Data Plane installs and checks.
pub(super) fn body_period_key(
    coercer: &crate::control::planner::materialized_sum::SourceCoercer,
    body: &[u8],
    period_column: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Option<String>> {
    let Ok(mut doc) = crate::data::executor::response_codec::decode_row_body(body) else {
        return Ok(
            crate::control::planner::materialized_sum::join_value_from_body(body, period_column),
        );
    };
    coercer.coerce_row(&mut doc, crs)?;
    Ok(period_key_text_value(&doc, period_column))
}

/// Resolve one period value to its reference row's surrogate, `None` when no
/// reference row names it.
///
/// `lookup_surrogate_routed`, never `assign_surrogate_routed`: a period value
/// that names no existing reference row is an unknown period, not a row to
/// mint identity for.
pub(super) async fn lookup_period_surrogate(
    state: &SharedState,
    ref_table: &str,
    period_key: &str,
    tenant_id: TenantId,
    database_id: DatabaseId,
    trace_id: TraceId,
) -> crate::Result<Option<Surrogate>> {
    lookup_surrogate_routed(
        state,
        nodedb_types::CollectionKey::from_bare(database_id, ref_table),
        tenant_id,
        period_key.as_bytes(),
        trace_id,
    )
    .await
}

/// Extract the text status value from a decoded period-lock reference row.
pub(super) fn reference_status<'a>(
    row: &'a nodedb_types::Value,
    status_column: &str,
) -> Option<&'a str> {
    row.get(status_column).and_then(nodedb_types::Value::as_str)
}

/// Refuse the gated write when the reference row, read through the open
/// transaction's staging overlay, is not in an allowed status.
///
/// Silent when the row is absent (`check_period_lock` owns the unknown-period
/// refusal) or lacks `status_column` (`check_period_lock` reports that
/// misconfiguration by name).
pub(super) async fn refuse_a_row_an_earlier_statement_locked(
    scope: &PeriodLockScope<'_>,
    collection: &str,
    def: &PeriodLockDef,
    period_key: &str,
    surrogate: Surrogate,
) -> crate::Result<()> {
    let ref_collection = nodedb_types::QualifiedCollection::new(scope.database_id, &def.ref_table);
    let Some(row) = crate::control::planner::materialized_sum::recon::recon_point_row_value(
        scope.state,
        scope.tenant_id,
        scope.database_id,
        scope.read_txn,
        ref_collection.as_str(),
        period_key,
        surrogate,
    )
    .await?
    else {
        return Ok(());
    };
    let Some(status) = reference_status(&row, def.status_column.as_str()) else {
        return Ok(());
    };
    if def
        .allowed_statuses
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(status))
    {
        return Ok(());
    }
    Err(crate::Error::PeriodLocked {
        collection: collection.to_string(),
        detail: format!(
            "reference row '{period_key}' of '{}' is '{status}', and a write is allowed only \
             while it is one of [{}]. The row reads that way through this request's own \
             transaction",
            def.ref_table,
            def.allowed_statuses.join(", ")
        ),
    })
}

/// Check every resolved period-lock target through the open transaction so
/// batch inserts, point updates, bulk updates, and bulk deletes refuse periods
/// closed by an earlier statement of the same transaction.
pub(super) async fn refuse_closed_targets(
    scope: &PeriodLockScope<'_>,
    collection: &str,
    def: &PeriodLockDef,
    targets: &[ResolvedSumTarget],
) -> crate::Result<()> {
    for target in targets {
        if target.target_collection != def.ref_table {
            continue;
        }
        refuse_a_row_an_earlier_statement_locked(
            scope,
            collection,
            def,
            &target.join_value,
            target.surrogate,
        )
        .await?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "lookup_tests.rs"]
mod tests;
