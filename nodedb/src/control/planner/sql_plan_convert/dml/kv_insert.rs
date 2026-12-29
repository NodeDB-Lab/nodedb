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
    InstantForm, assignments_to_update_values, sql_value_to_bytes, sql_value_to_key_bytes,
    sql_value_to_string, write_msgpack_map_header, write_msgpack_str, write_msgpack_value_with,
};
use super::insert::assign_for_pk;
use super::key_assignment::check_assignments_keep_key;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

pub(in super::super) fn convert_kv_insert(
    collection: &str,
    entries: &[(SqlValue, Vec<(String, SqlValue)>)],
    ttl_secs: &[Option<u64>],
    intent: KvInsertIntent,
    on_conflict_updates: &[(String, SqlExpr)],
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let user_collection = collection;
    let collection_key = ctx.collection_key(collection);
    let coll_qualified = super::super::convert::db_qualified(ctx.database_id, collection);
    let qualified_collection = nodedb_types::QualifiedCollection::new(ctx.database_id, collection);
    let gen_specs = super::generated_cols::generated_specs_for(ctx, user_collection)?;
    let gen_order = super::generated_cols::generated_eval_order(user_collection, &gen_specs)?;
    let generated_names: Vec<String> = gen_specs.iter().map(|s| s.name.clone()).collect();
    if !generated_names.is_empty() {
        for (_, value_cols) in entries {
            crate::control::security::catalog::collection_generated::refuse_generated_write(
                user_collection,
                &generated_names,
                value_cols.iter().map(|(name, _)| name.as_str()),
            )?;
        }
    }
    super::write_checks::check_not_null_kv_entries(ctx, collection, entries)?;
    super::write_checks::check_not_null_assignments(ctx, collection, on_conflict_updates)?;
    let collection = coll_qualified.as_str();
    // The conflict branch merges the assignments into the body stored under
    // the row's key, and a named key column is a copy of that key in the
    // body. An assignment to the key column must name the key it keeps.
    let collection_ttl = kv_ttl_policy(ctx, collection_key)?;
    let key_column = if on_conflict_updates.is_empty()
        && gen_specs.is_empty()
        && !matches!(
            collection_ttl.as_ref(),
            Some(nodedb_types::KvTtlPolicy::FieldBased { .. })
        ) {
        None
    } else {
        Some(kv_key_column(ctx, collection_key)?)
    };
    // The built-in `key` column is not in the body, so an assignment that
    // keeps it writes nothing there.
    let update_values = match key_column.as_deref() {
        None => Vec::new(),
        Some(key_column) if on_conflict_updates.is_empty() => {
            let _ = key_column;
            Vec::new()
        }
        Some(key_column) => {
            let body_assignments: Vec<(String, SqlExpr)> = on_conflict_updates
                .iter()
                .filter(|(field, _)| {
                    !(key_column == KV_KEY_COLUMN && field.eq_ignore_ascii_case(KV_KEY_COLUMN))
                })
                .cloned()
                .collect();
            let mut vals = assignments_to_update_values(&body_assignments)?;
            super::generated_cols::append_generated_updates(
                user_collection,
                &gen_specs,
                &mut vals,
            )?;
            vals
        }
    };
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0);
    let vshard = collection_key.vshard();
    let ttl_ms_at = |idx: usize, key_val: &SqlValue, value_cols: &[(String, SqlValue)]| {
        effective_ttl_ms(
            ttl_secs.get(idx).copied().flatten(),
            collection_ttl.as_ref(),
            key_column.as_deref().map(|col| (col, key_val)),
            value_cols,
            now_ms,
        )
    };
    let zero_ttl_for =
        |idx: usize, ttl_ms: u64| match (ttl_secs.get(idx).copied().flatten(), ttl_ms) {
            (None, 0) => KvZeroTtl::Preserve,
            _ => KvZeroTtl::Clear,
        };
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
    // point op judges each. A single-row SQL `UPSERT` that omits `ttl` also
    // lowers to `UpsertPreserve` so it resolves and keeps any live key's TTL.
    let zero_ttls: Vec<KvZeroTtl> = entries
        .iter()
        .enumerate()
        .map(|(idx, (key_val, value_cols))| {
            let ttl_ms = ttl_ms_at(idx, key_val, value_cols);
            zero_ttl_for(idx, ttl_ms)
        })
        .collect();
    let any_preserve = zero_ttls.contains(&KvZeroTtl::Preserve);
    let batch_intent = match intent {
        KvInsertIntent::Put if key_column.is_none() && entries.len() == 1 && any_preserve => {
            Some(KvBatchIntent::UpsertPreserve { zero_ttls })
        }
        _ if entries.len() < 2 => None,
        KvInsertIntent::Insert => Some(KvBatchIntent::Insert),
        KvInsertIntent::InsertIfAbsent => Some(KvBatchIntent::InsertIfAbsent),
        KvInsertIntent::Put if key_column.is_some() => Some(KvBatchIntent::Merge {
            updates: update_values.clone(),
            // Filled by the RLS injection pass, which runs after plan
            // conversion.
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            zero_ttls,
        }),
        KvInsertIntent::Put if any_preserve => Some(KvBatchIntent::UpsertPreserve { zero_ttls }),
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
            let value_cols = super::generated_cols::materialize_generated_row_with_pk(
                user_collection,
                &gen_specs,
                &gen_order,
                key_column.as_deref().map(|col| (col, key_val)),
                value_cols,
            )?;
            batch.push((key, kv_entry_value(&value_cols)?));
            entry_ttls_ms.push(ttl_ms_at(idx, key_val, &value_cols));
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
        let value_cols = super::generated_cols::materialize_generated_row_with_pk(
            user_collection,
            &gen_specs,
            &gen_order,
            key_column.as_deref().map(|col| (col, key_val)),
            value_cols,
        )?;
        let ttl_ms = ttl_ms_at(idx, key_val, &value_cols);
        let value = kv_entry_value(&value_cols)?;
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
                zero_ttl: zero_ttl_for(idx, ttl_ms),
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
    sql_value_to_key_bytes(key_val)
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
        write_msgpack_value_with(&mut buf, val, InstantForm::Ext)?;
    }
    Ok(buf)
}

/// The column a KV collection's key is read from: its schema's primary-key
/// column, else the built-in `key` column. The SQL planner extracts the key
/// by the same rule.
pub(super) fn kv_key_column(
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

/// Read the collection-level `KvTtlPolicy` from the catalog when executing.
fn kv_ttl_policy(
    ctx: &ConvertContext,
    collection_key: nodedb_types::CollectionKey<'_>,
) -> crate::Result<Option<nodedb_types::KvTtlPolicy>> {
    if ctx.is_metadata() {
        return Ok(None);
    }
    let Some(credentials) = ctx.credentials.as_ref() else {
        return Ok(None);
    };
    let Some(stored) = credentials.catalog().get_collection(
        collection_key.database_id(),
        ctx.tenant_id.as_u64(),
        collection_key.name(),
    )?
    else {
        return Ok(None);
    };
    Ok(match stored.collection_type {
        CollectionType::KeyValue(config) => config.ttl,
        _ => None,
    })
}

/// Resolve the TTL (in ms) for one KV write: explicit per-row `ttl` overrides
/// the collection-level `KvTtlPolicy`. For `FieldBased` policies, a timestamp
/// whose expiry is already in the past returns `1` ms so the row expires
/// immediately instead of `0` (which means "never expire").
fn effective_ttl_ms(
    explicit_secs: Option<u64>,
    policy: Option<&nodedb_types::KvTtlPolicy>,
    key_col: Option<(&str, &SqlValue)>,
    value_cols: &[(String, SqlValue)],
    now_ms: u64,
) -> u64 {
    if let Some(secs) = explicit_secs {
        return secs.saturating_mul(1000);
    }
    match policy {
        None => 0,
        Some(nodedb_types::KvTtlPolicy::FixedDuration { duration_ms }) => *duration_ms,
        Some(nodedb_types::KvTtlPolicy::FieldBased { field, offset_ms }) => {
            let val = value_cols
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(field))
                .map(|(_, val)| val)
                .or_else(|| {
                    key_col
                        .filter(|(name, _)| name.eq_ignore_ascii_case(field))
                        .map(|(_, val)| val)
                });
            let Some(val) = val else {
                return 0;
            };
            let field_ms = match val {
                SqlValue::Timestamp(dt) | SqlValue::Timestamptz(dt) => dt.unix_millis(),
                SqlValue::Int(ms) => *ms,
                _ => return 0,
            };
            let offset = i64::try_from(*offset_ms).unwrap_or(i64::MAX);
            let now = i64::try_from(now_ms).unwrap_or(i64::MAX);
            let expires_at = field_ms.saturating_add(offset);
            let remaining = expires_at.saturating_sub(now);
            if remaining <= 0 { 1 } else { remaining as u64 }
        }
        Some(_) => 0,
    }
}

#[cfg(test)]
#[path = "kv_insert_tests.rs"]
mod tests;
