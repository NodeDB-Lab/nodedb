// SPDX-License-Identifier: BUSL-1.1

//! `SqlPlan::KvInsert` → `PhysicalTask` lowering.
//!
//! A multi-row statement lowers to one `KvOp::BatchPut`. A single-row
//! statement lowers to one point op.

use nodedb_sql::types::{KvInsertIntent, SqlExpr, SqlValue};
use nodedb_types::CollectionType;

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::*;

use super::super::convert::ConvertContext;
use super::super::value::{
    assignments_to_update_values, sql_value_to_bytes, sql_value_to_string,
    write_msgpack_map_header, write_msgpack_str, write_msgpack_value,
};
use super::insert::assign_for_pk;
use super::key_assignment::check_assignments_keep_key;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

pub(in super::super) fn convert_kv_insert(
    collection: &str,
    entries: &[(SqlValue, Vec<(String, SqlValue)>)],
    ttl_secs: &[u64],
    intent: KvInsertIntent,
    on_conflict_updates: &[(String, SqlExpr)],
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let collection_key = ctx.collection_key(collection);
    let coll_qualified = super::super::convert::db_qualified(ctx.database_id, collection);
    let qualified_collection = nodedb_types::QualifiedCollection::new(ctx.database_id, collection);
    super::write_checks::check_not_null_kv_entries(ctx, collection, entries)?;
    super::write_checks::check_not_null_assignments(ctx, collection, on_conflict_updates)?;
    let collection = coll_qualified.as_str();
    // The conflict branch merges the assignments into the body stored under
    // the row's key, and a named key column is a copy of that key in the
    // body. An assignment to the key column must name the key it keeps.
    let key_column = if on_conflict_updates.is_empty() {
        None
    } else {
        Some(kv_key_column(ctx, collection_key)?)
    };
    // The built-in `key` column is not in the body, so an assignment that
    // keeps it writes nothing there.
    let update_values = match key_column.as_deref() {
        None => Vec::new(),
        Some(key_column) => {
            let body_assignments: Vec<(String, SqlExpr)> = on_conflict_updates
                .iter()
                .filter(|(field, _)| {
                    !(key_column == KV_KEY_COLUMN && field.eq_ignore_ascii_case(KV_KEY_COLUMN))
                })
                .cloned()
                .collect();
            assignments_to_update_values(&body_assignments)?
        }
    };
    let vshard = collection_key.vshard();
    let ttl_ms_at = |idx: usize| ttl_secs.get(idx).copied().unwrap_or(0).saturating_mul(1000);
    let task = |plan: KvOp| PhysicalTask {
        tenant_id,
        vshard_id: vshard,
        database_id: ctx.database_id,
        plan: PhysicalPlan::Kv(plan),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    // A multi-row statement lowers to ONE `BatchPut`: one Data-Plane request
    // and one replicated write for the statement, its rows judged as the
    // point op judges each. A single row stays a point op.
    let batch_intent = match intent {
        _ if entries.len() < 2 => None,
        KvInsertIntent::Insert => Some(KvBatchIntent::Insert),
        KvInsertIntent::InsertIfAbsent => Some(KvBatchIntent::InsertIfAbsent),
        KvInsertIntent::Put if key_column.is_some() => Some(KvBatchIntent::Merge {
            updates: update_values.clone(),
            // Filled by the RLS injection pass, which runs after plan
            // conversion.
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        }),
        KvInsertIntent::Put => Some(KvBatchIntent::Upsert),
    };
    if let Some(batch_intent) = batch_intent {
        let mut batch = Vec::with_capacity(entries.len());
        let mut surrogates = Vec::with_capacity(entries.len());
        let mut entry_ttls_ms = Vec::with_capacity(entries.len());
        for (idx, (key_val, value_cols)) in entries.iter().enumerate() {
            let key = kv_entry_key(ctx, collection, key_val)?;
            if !ctx.is_metadata()
                && let Some(key_column) = key_column.as_deref()
            {
                check_assignments_keep_key(
                    collection,
                    key_column,
                    on_conflict_updates,
                    &sql_value_to_string(key_val),
                )?;
            }
            surrogates.push(assign_for_pk(ctx, collection_key, &key)?);
            batch.push((key, kv_entry_value(value_cols)?));
            entry_ttls_ms.push(ttl_ms_at(idx));
        }
        return Ok(vec![task(KvOp::BatchPut {
            collection: qualified_collection,
            // Resolved from the catalog before the write is journaled.
            declared_columns: KvDeclaredColumns::pending(),
            entries: batch,
            entry_ttls_ms,
            intent: batch_intent,
            surrogates,
            // Filled by the RLS injection pass, which runs after conversion.
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            // Both filled in after conversion: the RETURNING spec by the
            // protocol layer's injection pass, the read filter by the RLS
            // injection pass.
            returning: None,
            rls_filters: Vec::new(),
        })]);
    }
    let mut tasks = Vec::with_capacity(entries.len());
    for (idx, (key_val, value_cols)) in entries.iter().enumerate() {
        let ttl_ms = ttl_ms_at(idx);
        let key = kv_entry_key(ctx, collection, key_val)?;
        if !ctx.is_metadata()
            && let Some(key_column) = key_column.as_deref()
        {
            check_assignments_keep_key(
                collection,
                key_column,
                on_conflict_updates,
                &sql_value_to_string(key_val),
            )?;
        }
        let value = kv_entry_value(value_cols)?;
        let surrogate = assign_for_pk(ctx, collection_key, &key)?;
        let op = match intent {
            KvInsertIntent::Insert => KvOp::Insert {
                collection: qualified_collection.clone(),
                declared_columns: KvDeclaredColumns::pending(),
                key,
                value,
                ttl_ms,
                surrogate,
                // Filled by the RLS injection pass, which runs after conversion.
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                // Both filled in after conversion: the RETURNING spec by
                // the protocol layer's injection pass, the read filter by the
                // RLS injection pass.
                returning: None,
                rls_filters: Vec::new(),
            },
            KvInsertIntent::InsertIfAbsent => KvOp::InsertIfAbsent {
                collection: qualified_collection.clone(),
                declared_columns: KvDeclaredColumns::pending(),
                key,
                value,
                ttl_ms,
                surrogate,
                // Both filled in after conversion: the RETURNING spec by
                // the protocol layer's injection pass, the read filter by the
                // RLS injection pass.
                returning: None,
                rls_filters: Vec::new(),
            },
            // A conflict clause whose assignments all keep the built-in key
            // still merges: an empty merge keeps the stored body.
            KvInsertIntent::Put if key_column.is_some() => KvOp::InsertOnConflictUpdate {
                collection: qualified_collection.clone(),
                declared_columns: KvDeclaredColumns::pending(),
                key,
                value,
                ttl_ms,
                updates: update_values.clone(),
                surrogate,
                // Filled by the RLS injection pass, which runs after plan
                // conversion.
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                // Both filled in after conversion: the RETURNING spec by
                // the protocol layer's injection pass, the read filter by the
                // RLS injection pass.
                returning: None,
                rls_filters: Vec::new(),
            },
            KvInsertIntent::Put => KvOp::Put {
                collection: qualified_collection.clone(),
                declared_columns: KvDeclaredColumns::pending(),
                key,
                value,
                ttl_ms,
                surrogate,
                // Filled by the RLS injection pass, which runs after conversion.
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                // Both filled in after conversion: the RETURNING spec by
                // the protocol layer's injection pass, the read filter by the
                // RLS injection pass.
                returning: None,
                rls_filters: Vec::new(),
                provenance: None,
            },
        };
        tasks.push(task(op));
    }
    Ok(tasks)
}

/// The stored key of one row. A declared PRIMARY KEY implies NOT NULL. The
/// planner substitutes `SqlValue::Null` for a column the statement omitted,
/// so Execute refuses omitted or `NULL` keys with SQLSTATE `23502`. Metadata
/// planning accepts `NULL` placeholders so `Describe` still returns a row
/// description.
fn kv_entry_key(
    ctx: &ConvertContext,
    collection: &str,
    key_val: &SqlValue,
) -> crate::Result<Vec<u8>> {
    if matches!(key_val, SqlValue::Null) {
        if ctx.is_metadata() {
            return Ok(Vec::new());
        }
        return Err(crate::Error::RejectedConstraint {
            collection: collection.to_string(),
            constraint: "not_null".to_string(),
            detail: "primary key cannot be NULL or omitted".to_string(),
        });
    }
    sql_value_to_bytes(key_val)
}

/// The stored body of one row: the raw bytes of a lone `value` column, else
/// a msgpack map of the row's value columns.
fn kv_entry_value(value_cols: &[(String, SqlValue)]) -> crate::Result<Vec<u8>> {
    if let [(column, value)] = value_cols
        && column == "value"
    {
        return sql_value_to_bytes(value);
    }
    let mut buf = Vec::with_capacity(value_cols.len() * 32);
    write_msgpack_map_header(&mut buf, value_cols.len());
    for (col, val) in value_cols {
        write_msgpack_str(&mut buf, col);
        write_msgpack_value(&mut buf, val)?;
    }
    Ok(buf)
}

/// The column a KV collection's key is read from: its schema's primary-key
/// column, else the built-in `key` column. The SQL planner extracts the key
/// by the same rule.
fn kv_key_column(
    ctx: &ConvertContext,
    key: nodedb_types::CollectionKey<'_>,
) -> crate::Result<String> {
    let Some(credentials) = ctx.credentials.as_ref() else {
        return Ok(KV_KEY_COLUMN.to_string());
    };
    let stored = credentials.catalog().get_collection(
        key.database_id(),
        ctx.tenant_id.as_u64(),
        key.name(),
    )?;
    let declared = stored.and_then(|stored| match stored.collection_type {
        CollectionType::KeyValue(config) => config
            .schema
            .columns
            .into_iter()
            .find(|column| column.primary_key)
            .map(|column| column.name),
        CollectionType::Document(_) | CollectionType::Columnar(_) => None,
    });
    Ok(declared.unwrap_or_else(|| KV_KEY_COLUMN.to_string()))
}

/// The key column of a KV collection with no declared primary key.
const KV_KEY_COLUMN: &str = "key";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::planner::sql_plan_convert::PlanningPurpose;

    fn ctx(purpose: PlanningPurpose) -> ConvertContext {
        ConvertContext {
            purpose,
            retention_registry: None,
            array_catalog: None,
            credentials: None,
            surrogate_assigner:
                crate::control::planner::sql_plan_convert::test_support::test_assigner(),
            bitemporal_retention_registry: None,
            max_vector_dim: 0,
            force_shuffle_join: false,
            shuffle_num_parts: 0,
            force_shuffle_agg: false,
            shuffle_agg_num_parts: 0,
            broadcast_threshold_bytes: 8 * 1024 * 1024,
            shuffle_agg_threshold: 10_000,
            prefetched: Default::default(),
            reads_txn_snapshot: false,
            database_id: crate::types::DatabaseId::DEFAULT,
            tenant_id: crate::types::TenantId::new(0),
        }
    }

    #[test]
    fn metadata_allows_null_key_and_conflict_assignment_while_execute_refuses() {
        let single = vec![(
            SqlValue::Null,
            vec![("value".to_string(), SqlValue::String("v1".into()))],
        )];
        let conflict = vec![("key".to_string(), SqlExpr::Literal(SqlValue::Null))];

        convert_kv_insert(
            "rk",
            &single,
            &[0],
            KvInsertIntent::Put,
            &conflict,
            TenantId::new(1),
            &ctx(PlanningPurpose::Metadata),
        )
        .expect("Metadata allows NULL placeholder KV key");

        let err = convert_kv_insert(
            "rk",
            &single,
            &[0],
            KvInsertIntent::Insert,
            &[],
            TenantId::new(1),
            &ctx(PlanningPurpose::Execute),
        )
        .expect_err("Execute must still refuse NULL KV key");
        assert!(
            matches!(
                err,
                crate::Error::RejectedConstraint { ref constraint, .. }
                    if constraint == "not_null"
            ),
            "unexpected error: {err:?}"
        );

        let batch = vec![
            (SqlValue::Null, vec![("value".to_string(), SqlValue::Null)]),
            (
                SqlValue::String("k2".into()),
                vec![("value".to_string(), SqlValue::Null)],
            ),
        ];
        convert_kv_insert(
            "rk",
            &batch,
            &[0, 0],
            KvInsertIntent::Insert,
            &[],
            TenantId::new(1),
            &ctx(PlanningPurpose::Metadata),
        )
        .expect("Metadata allows batch NULL placeholder KV keys");
    }

    #[test]
    fn batch_insert_converts_per_row_ttl_secs_to_entry_ttls_ms() {
        let batch = vec![
            (
                SqlValue::String("k1".into()),
                vec![("value".to_string(), SqlValue::String("v1".into()))],
            ),
            (
                SqlValue::String("k2".into()),
                vec![("value".to_string(), SqlValue::String("v2".into()))],
            ),
            (
                SqlValue::String("k3".into()),
                vec![("value".to_string(), SqlValue::String("v3".into()))],
            ),
        ];
        let tasks = convert_kv_insert(
            "cache",
            &batch,
            &[60, 0, 120],
            KvInsertIntent::Insert,
            &[],
            TenantId::new(1),
            &ctx(PlanningPurpose::Execute),
        )
        .expect("convert batch insert");
        assert_eq!(tasks.len(), 1);
        match &tasks[0].plan {
            PhysicalPlan::Kv(KvOp::BatchPut { entry_ttls_ms, .. }) => {
                assert_eq!(entry_ttls_ms, &[60_000, 0, 120_000]);
            }
            other => panic!("expected BatchPut, got {other:?}"),
        }
    }
}
