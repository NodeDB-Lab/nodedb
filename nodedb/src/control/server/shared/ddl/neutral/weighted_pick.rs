// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral WEIGHTED_PICK SQL table-valued function for weighted random
//! selection.
//!
//! `SELECT * FROM WEIGHTED_PICK('collection', weight => 'weight_col', count => N
//!     [, SEED => 'seed_string'] [, AUDIT => TRUE] [, WITH REPLACEMENT])`
//!
//! Workflow:
//! 1. Scan the collection (optionally filtered by WHERE).
//! 2. Extract weight values from the weight column.
//! 3. Build alias table (O(N) setup).
//! 4. Sample `count` items using alias method (O(1) per pick).
//! 5. Optionally log the pick to `_system.random_audit`.
//! 6. Return selected rows with (pick_index, key, weight) columns.

use serde_json::{Map, Value as JsonValue};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::response_shape::types::{ColumnSpec, DdlColType};
use crate::control::server::shared::response_payload::payload_or_typed_error;
use crate::control::state::SharedState;
use crate::engine::random::alias::AliasTable;
use crate::engine::random::csprng::SeedableRng;
use crate::types::{DatabaseId, TraceId, VShardId};
use nodedb_physical::physical_plan::KvOp;

use super::super::result::{DdlError, DdlResult};
use super::read_gate::CollectionReadGate;

/// Handle `SELECT * FROM WEIGHTED_PICK('collection', weight => 'col', count => N, ...)`
pub async fn weighted_pick(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    weighted_pick_with_mode(state, identity, database_id, sql, false).await
}

/// Handle `SELECT * FROM WEIGHTED_PICK(...)` enforcing read-only transaction rules
/// when `AUDIT => TRUE` would write `_system_random_audit`.
pub(super) async fn weighted_pick_with_mode(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    read_only: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    let args = super::kv_atomic::parse_function_args(sql, "WEIGHTED_PICK")?;
    if args.len() < 3 {
        return Err(ddl_err(
            "42601",
            "WEIGHTED_PICK requires at least 3 arguments: (collection, weight => 'col', count => N)",
        ));
    }

    // A string literal is data: the collection name resolves exactly as
    // written, with no case folding. A bare or double-quoted name follows
    // the SQL identifier rule.
    let collection = super::kv_atomic::name_arg(&args[0])?;

    // Parse named parameters from remaining args.
    let mut weight_col = String::new();
    let mut count = 1usize;
    let mut seed: Option<String> = None;
    let mut audit = false;
    let mut with_replacement = false;

    for arg in &args[1..] {
        let trimmed = arg.trim();
        let upper = trimmed.to_uppercase();

        if let Some(val) = strip_named_param(&upper, trimmed, "WEIGHT") {
            weight_col = unquote(&val);
        } else if let Some(val) = strip_named_param(&upper, trimmed, "COUNT") {
            count = val.trim().parse().map_err(|_| {
                ddl_err(
                    "42601",
                    format!("count must be a positive integer, got '{val}'"),
                )
            })?;
        } else if let Some(val) = strip_named_param(&upper, trimmed, "SEED") {
            seed = Some(unquote(&val));
        } else if upper.contains("AUDIT") {
            if upper.contains("TRUE") {
                audit = true;
            }
        } else if upper.contains("WITH REPLACEMENT") || upper.contains("REPLACEMENT") {
            with_replacement = true;
        }
    }

    if read_only && audit {
        return Err(DdlError::from_error(&crate::Error::ReadOnlyTransaction {
            statement: "weighted_pick()".to_owned(),
        }));
    }

    if weight_col.is_empty() {
        return Err(ddl_err(
            "42601",
            "WEIGHTED_PICK: missing 'weight' parameter",
        ));
    }
    if count == 0 {
        return Err(ddl_err("42601", "WEIGHTED_PICK: count must be >= 1"));
    }

    let tenant_id = identity.tenant_id;
    let vshard = nodedb_types::CollectionKey::from_bare(database_id, &collection).vshard();

    // `collection` is a caller argument, so the scan it names is authorized and
    // row-filtered here — a pick is a read of every row in the collection. The
    // weight a row is drawn with, and reported with, is the stored weight
    // column, so a redaction rule on it is refused rather than masked: a masked
    // weight will change which row is drawn, not only how it prints.
    let gate = CollectionReadGate::open(state, identity, database_id, &collection)?;
    gate.require_kv_engine(&collection, "WEIGHTED_PICK")?;
    gate.refuse_if_field_redacted(&collection, &weight_col, "the sampling weight")?;

    // Step 1: Scan the collection to get all entries.
    let entries = scan_all_entries(
        state,
        &gate,
        ScanTarget {
            tenant_id,
            database_id,
            vshard,
        },
        &collection,
    )
    .await?;
    if entries.is_empty() {
        return Ok(vec![empty_pick_rows()]);
    }

    // Step 2: Extract weights and build alias table.
    let mut weights: Vec<f64> = Vec::with_capacity(entries.len());
    let mut keys: Vec<String> = Vec::with_capacity(entries.len());

    for (key_str, row) in entries {
        let weight = extract_row_weight(&row, &weight_col, &key_str)?;
        keys.push(key_str);
        weights.push(weight);
    }

    let table = AliasTable::new(&weights)
        .ok_or_else(|| ddl_err("42601", "WEIGHTED_PICK: all weights are zero or empty"))?;

    // Step 3: Sample.
    let mut rng = match &seed {
        Some(s) => SeedableRng::from_seed_str(s),
        None => SeedableRng::from_entropy(),
    };

    let selected_indices = if with_replacement {
        table.sample_with_replacement(&mut rng, count)
    } else {
        table.sample_without_replacement(&mut rng, count)
    };

    // Step 4: Optional audit trail.
    if audit {
        let selected_keys: Vec<&str> = selected_indices.iter().map(|&i| keys[i].as_str()).collect();
        let selected_weights: Vec<f64> = selected_indices.iter().map(|&i| weights[i]).collect();
        let audit_entry = serde_json::json!({
            "collection": collection,
            "seed": seed.as_deref().unwrap_or("csprng"),
            "selected_keys": selected_keys,
            "selected_weights": selected_weights,
            "timestamp": unix_epoch_secs(),
            "tenant_id": tenant_id.as_u64(),
            "count": selected_indices.len(),
            "with_replacement": with_replacement,
        });

        // Write audit entry to _system.random_audit collection.
        let audit_key = format!(
            "{}:{}",
            tenant_id.as_u64(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        );
        let audit_value = nodedb_types::json_to_msgpack(&audit_entry)
            .map_err(|e| DdlError::internal(format!("WEIGHTED_PICK: audit entry encode: {e}")))?;
        let audit_key_bytes = audit_key.into_bytes();
        let audit_surrogate = crate::control::server::surrogate_exchange::assign_surrogate_routed(
            state,
            nodedb_types::CollectionKey::from_bare(
                crate::types::DatabaseId::DEFAULT,
                "_system_random_audit",
            ),
            tenant_id,
            &audit_key_bytes,
            crate::types::TraceId::ZERO,
        )
        .await
        .map_err(|e| DdlError::from_error_in_context("WEIGHTED_PICK: audit surrogate bind", &e))?;
        let audit_plan = PhysicalPlan::Kv(KvOp::Put {
            collection: nodedb_types::QualifiedCollection::new(
                DatabaseId::DEFAULT,
                "_system_random_audit",
            ),
            // Resolved from the catalog before the write is journaled.
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::pending(),
            key: audit_key_bytes,
            value: audit_value,
            ttl_ms: 0,
            surrogate: audit_surrogate,
            rls_write_check: nodedb_types::RlsWriteCheck::SystemInternalCollection,
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        });
        // The caller asked for an audited pick, so the pick is answered only
        // once its audit record is durable: Raft in cluster mode, else the
        // write funnel's `AppendHere`. A pick returned without its record is
        // an unaudited pick reported as an audited one.
        // A refused audit write keeps its SQLSTATE and code.
        crate::control::server::dispatch_utils::dispatch_durable_autocommit_write(
            state,
            crate::control::server::dispatch_utils::AutocommitWrite {
                tenant_id,
                database_id: DatabaseId::DEFAULT,
                vshard_id: nodedb_types::CollectionKey::from_bare(
                    DatabaseId::DEFAULT,
                    "_system_random_audit",
                )
                .vshard(),
                stream: crate::control::server::shared::session::connection_stream::current(),
                plan: audit_plan,
                trace_id: TraceId::ZERO,
                event_source: crate::event::EventSource::User,
                txn_id: None,
                // The audit row is a system write.
                user_roles: Vec::new(),
            },
        )
        .await
        .and_then(payload_or_typed_error)
        .map_err(|e| DdlError::from_error_in_context("WEIGHTED_PICK: audit write", &e))?;
    }

    // Step 5: Build response rows, redacting `"key"` when the collection's key
    // or declared primary key is covered by a redaction policy.
    let redaction = gate.redaction_for([collection.as_str()]);
    let declared_pk = crate::control::server::response_shape::redaction::kv_declared_pk_column(
        state,
        database_id,
        tenant_id,
        &collection,
    );
    let mut rows = Vec::with_capacity(selected_indices.len());
    for (pick_idx, &item_idx) in selected_indices.iter().enumerate() {
        let masked_key = crate::control::server::response_shape::redaction::redact_kv_key_json(
            &state.redaction,
            &redaction,
            &keys[item_idx],
            declared_pk.as_deref(),
        );
        let mut row = Map::new();
        row.insert(
            "pick_index".to_string(),
            JsonValue::String((pick_idx + 1).to_string()),
        );
        row.insert("key".to_string(), masked_key);
        row.insert(
            "weight".to_string(),
            JsonValue::String(weights[item_idx].to_string()),
        );
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        pick_columns(),
        rows,
    ))])
}

// ── Helpers ────────────────────────────────────────────────────────────

/// Where the picked collection's scan routes.
struct ScanTarget {
    tenant_id: crate::types::TenantId,
    database_id: DatabaseId,
    vshard: VShardId,
}

/// Scan every row of a KV collection as `(key, row)`. A KV scan row is a
/// native `Value::Object` map carrying the row's `key` beside its value fields.
async fn scan_all_entries(
    state: &SharedState,
    gate: &CollectionReadGate<'_>,
    target: ScanTarget,
    collection: &str,
) -> Result<Vec<(String, nodedb_types::Value)>, DdlError> {
    let ScanTarget {
        tenant_id,
        database_id,
        vshard,
    } = target;
    let mut plan = PhysicalPlan::Kv(KvOp::Scan {
        collection: nodedb_types::QualifiedCollection::new(database_id, collection),
        cursor: Vec::new(),
        count: 100_000,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        match_pattern: None,
        sort_keys: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        sync_envelopes: false,
    });
    gate.inject_rls(&mut plan)?;
    gate.inject_permission_tree(&mut plan).await?;

    // A refused scan is not an empty collection: a pick from it draws from
    // rows the scan never returned. It keeps its SQLSTATE and code.
    let payload = crate::control::server::dispatch_utils::dispatch_to_data_plane(
        state,
        tenant_id,
        database_id,
        vshard,
        plan,
        TraceId::ZERO,
    )
    .await
    .and_then(payload_or_typed_error)
    .map_err(|e| {
        DdlError::from_error_in_context(&format!("WEIGHTED_PICK: the scan of '{collection}'"), &e)
    })?;

    // Decode MessagePack natively so non-finite floats (NaN/Inf) are preserved
    // rather than lossy-collapsed to JSON `null`.
    let decoded =
        crate::data::executor::response_codec::decode_payload_value(&payload).map_err(|e| {
            DdlError::internal(format!(
                "WEIGHTED_PICK: the scan of '{collection}' returned undecodable rows: {e}"
            ))
        })?;

    let entries = match decoded {
        nodedb_types::Value::Array(arr) => arr,
        other => {
            return Err(DdlError::internal(format!(
                "WEIGHTED_PICK: the scan of '{collection}' returned {other:?}, not rows"
            )));
        }
    };

    let mut all_entries = Vec::with_capacity(entries.len());
    for row in entries {
        let key = scan_row_key(&row, collection)?;
        all_entries.push((key, row));
    }

    Ok(all_entries)
}

/// The key of one KV scan row. A row without a text `key` fails the pick: a
/// skipped row changes the row set the pick draws from.
fn scan_row_key(row: &nodedb_types::Value, collection: &str) -> Result<String, DdlError> {
    match row.get("key") {
        Some(nodedb_types::Value::String(s)) => Ok(s.clone()),
        _ => Err(DdlError::internal(format!(
            "WEIGHTED_PICK: a scan row of '{collection}' has no text 'key'"
        ))),
    }
}

/// Extract and check a non-negative finite weight from one KV scan row.
fn extract_row_weight(
    row: &nodedb_types::Value,
    weight_col: &str,
    key_str: &str,
) -> Result<f64, DdlError> {
    use nodedb_types::Value;
    let check = |w: f64| -> Result<f64, DdlError> {
        if !w.is_finite() {
            return Err(ddl_err(
                "22023",
                format!("WEIGHTED_PICK: non-finite weight {w} for key '{key_str}'"),
            ));
        }
        if w < 0.0 {
            return Err(ddl_err(
                "42601",
                format!("WEIGHTED_PICK: negative weight {w} for key '{key_str}'"),
            ));
        }
        Ok(w)
    };
    match row.get(weight_col) {
        None | Some(Value::Null) => Ok(0.0),
        Some(Value::Float(f)) => check(*f),
        Some(Value::Integer(i)) => check(*i as f64),
        Some(Value::Decimal(d)) => check(nodedb_types::decimal_float::decimal_to_f64(*d)),
        Some(Value::String(s)) => {
            let parsed = s.trim().parse::<f64>().map_err(|_| {
                ddl_err(
                    "22023",
                    format!("WEIGHTED_PICK: non-numeric weight '{s}' for key '{key_str}'"),
                )
            })?;
            check(parsed)
        }
        Some(other) => Err(ddl_err(
            "22023",
            format!("WEIGHTED_PICK: non-numeric weight for key '{key_str}': {other:?}"),
        )),
    }
}

/// Parse a named parameter like "weight => 'col'" or "SEED => 'value'".
fn strip_named_param(upper: &str, original: &str, name: &str) -> Option<String> {
    let prefix = format!("{name} =>");
    let prefix_eq = format!("{name}=>");
    let prefix_space = format!("{name} ");

    if upper.starts_with(&prefix) {
        Some(original[prefix.len()..].trim().to_string())
    } else if upper.starts_with(&prefix_eq) {
        Some(original[prefix_eq.len()..].trim().to_string())
    } else if upper.starts_with(&prefix_space) && original.contains("=>") {
        let after_arrow = original.split("=>").nth(1)?;
        Some(after_arrow.trim().to_string())
    } else {
        None
    }
}

/// Columns of the WEIGHTED_PICK result set.
pub(crate) const WEIGHTED_PICK_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("pick_index", DdlColType::Text),
    ColumnSpec::new("key", DdlColType::Text),
    ColumnSpec::new("weight", DdlColType::Text),
];

/// Column names for the WEIGHTED_PICK result set.
fn pick_columns() -> Vec<String> {
    ColumnSpec::names(WEIGHTED_PICK_COLUMNS)
}

/// Empty (no-rows) result set with the WEIGHTED_PICK schema.
fn empty_pick_rows() -> DdlResult {
    DdlResult::Rows(ShapedRows::text_rows(pick_columns(), Vec::new()))
}

fn unquote(s: &str) -> String {
    let t = s.trim();
    if t.starts_with('\'') && t.ends_with('\'') && t.len() >= 2 {
        t[1..t.len() - 1].to_string()
    } else {
        t.to_string()
    }
}

/// Current time as Unix epoch seconds (for audit timestamps).
fn unix_epoch_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn ddl_err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::wal::WalManager;
    use nodedb_types::Value;

    #[test]
    fn extract_row_weight_handles_valid_and_rejects_nan_inf_negative_nonnumeric() {
        let make_row = |v: Value| {
            Value::Object(HashMap::from([
                ("key".to_string(), Value::String("k1".into())),
                ("w".to_string(), v),
            ]))
        };

        assert_eq!(
            extract_row_weight(&make_row(Value::Integer(5)), "w", "k1").unwrap(),
            5.0
        );
        assert_eq!(
            extract_row_weight(&make_row(Value::Float(2.5)), "w", "k1").unwrap(),
            2.5
        );
        assert_eq!(
            extract_row_weight(&make_row(Value::Null), "w", "k1").unwrap(),
            0.0
        );
        assert_eq!(
            extract_row_weight(&Value::Object(HashMap::new()), "w", "k1").unwrap(),
            0.0
        );
        assert_eq!(
            extract_row_weight(
                &make_row(Value::Decimal(rust_decimal::Decimal::new(125, 2))),
                "w",
                "k1"
            )
            .unwrap(),
            1.25
        );

        for bad in [
            Value::Float(f64::NAN),
            Value::Float(f64::INFINITY),
            Value::Float(f64::NEG_INFINITY),
            Value::Float(-0.5),
            Value::Integer(-1),
            Value::Decimal(rust_decimal::Decimal::new(-1, 0)),
            Value::String("NaN".into()),
            Value::String("inf".into()),
            Value::String("-3".into()),
            Value::String("abc".into()),
            Value::Bool(true),
        ] {
            assert!(
                extract_row_weight(&make_row(bad.clone()), "w", "k1").is_err(),
                "weight {bad:?} must be rejected"
            );
        }
    }

    #[tokio::test]
    async fn weighted_pick_rejects_non_kv_collection() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal =
            Arc::new(WalManager::open_for_testing(&dir.path().join("wp-engine.wal")).expect("wal"));
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");

        let tenant = crate::types::TenantId::new(1);
        let mut doc_coll = crate::control::security::catalog::StoredCollection::stamped_for_test(
            tenant.as_u64(),
            "not_kv",
            "admin",
        );
        doc_coll.collection_type = nodedb_types::CollectionType::document();
        state
            .credentials
            .catalog()
            .put_collection(DatabaseId::DEFAULT, &doc_coll)
            .expect("put doc coll");

        let caller = AuthenticatedIdentity::from_catalog_principal(
            crate::control::security::identity::CatalogPrincipal {
                user_id: 1,
                username: "admin".to_string(),
                tenant_id: tenant,
                auth_method: AuthMethod::Trust,
                roles: vec![Role::Superuser],
                is_superuser: true,
                default_database: None,
                accessible_databases: DatabaseSet::All,
            },
        );
        let err = weighted_pick(
            &state,
            &caller,
            DatabaseId::DEFAULT,
            "SELECT * FROM WEIGHTED_PICK('not_kv', weight => 'w', count => 1)",
        )
        .await
        .expect_err("WEIGHTED_PICK on document collection must fail");
        assert_eq!(err.sqlstate, "0A000");
    }
}
