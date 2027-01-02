// SPDX-License-Identifier: BUSL-1.1

//! `SELECT BALANCE_AS_OF('collection', 'key', 'column', 'timestamp')`
//!
//! Returns `current_balance - SUM(value_expr over source rows WHERE created_at > timestamp)`.
//! Fast: only scans recent rows, not full history.

use nodedb_sql::parser::query_function::BalanceAsOfArgs;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::dispatch_utils;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TraceId};

use super::super::super::result::{DdlError, DdlResult};
use super::super::read_gate::CollectionReadGate;
use super::helpers::{
    canonicalize_key_for_collection, err, parse_timestamp_secs, refuse_error_status, scan_rows,
    single_result, value_text, value_to_decimal,
};

pub async fn balance_as_of(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    args: &BalanceAsOfArgs,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id;
    let collection = args.collection.clone();
    let key = args.key.clone();
    let column = args.column.clone();
    let as_of_str = args.timestamp.clone();

    let as_of_secs = parse_timestamp_secs(&as_of_str)?;

    // `collection` is a caller argument, so the read it names is authorized and
    // row-filtered here. The returned balance is arithmetic over `column`, so a
    // redaction rule on that column has no honest answer — masking it will
    // report a number no row holds.
    let gate = CollectionReadGate::open(state, identity, database_id, &collection)?;
    gate.require_document_engine(&collection, "BALANCE_AS_OF")?;
    gate.refuse_if_field_redacted(&collection, &column, "the as-of balance")?;

    let catalog = state.credentials.catalog();
    let coll = catalog
        .get_collection(database_id, tenant_id.as_u64(), &collection)
        .map_err(|e| DdlError::from_error(&e))?
        .ok_or_else(|| err("42P01", &format!("collection '{collection}' not found")))?;
    let key = canonicalize_key_for_collection(&coll, None, &key);

    // Read current balance from the target document.
    let vshard = nodedb_types::CollectionKey::from_bare(database_id, &collection).vshard();
    let pk_bytes = key.as_bytes().to_vec();
    let surrogate = crate::control::server::surrogate_exchange::lookup_surrogate_routed(
        state,
        nodedb_types::CollectionKey::from_bare(database_id, &collection),
        tenant_id,
        &pk_bytes,
        crate::types::TraceId::ZERO,
    )
    .await
    .map_err(|e| DdlError::from_error_in_context("surrogate lookup failed", &e))?;
    // A key the home never bound names no row: its current balance is zero.
    let current_balance = match surrogate {
        None => rust_decimal::Decimal::ZERO,
        Some(surrogate) => {
            let mut get_plan =
                PhysicalPlan::Document(nodedb_physical::physical_plan::DocumentOp::PointGet {
                    collection: nodedb_types::QualifiedCollection::new(database_id, &collection),
                    document_id: key.clone(),
                    surrogate: Some(surrogate),
                    pk_bytes,
                    rls_filters: Vec::new(),
                    system_time: nodedb_types::SystemTimeScope::Current,
                    valid_at_ms: None,
                    include_version: false,
                });

            gate.inject_rls(&mut get_plan)?;

            let get_resp = dispatch_utils::dispatch_to_data_plane(
                state,
                tenant_id,
                database_id,
                vshard,
                get_plan,
                TraceId::ZERO,
            )
            .await
            .and_then(refuse_error_status)
            .map_err(|e| DdlError::from_error_in_context("point get failed", &e))?;

            // A point get answers the row body itself, plain or native. An
            // absent row answers no bytes and holds no balance.
            let doc = if get_resp.payload.is_empty() {
                nodedb_types::Value::Null
            } else {
                crate::data::executor::response_codec::decode_row_body(&get_resp.payload)
                    .map_err(|e| DdlError::from_error_in_context("point get does not decode", &e))?
            };
            doc.get(&column)
                .and_then(value_to_decimal)
                .unwrap_or(rust_decimal::Decimal::ZERO)
        }
    };

    // Find materialized sum definitions to know the source collection and value_expr.
    let Some(mat_def) = coll
        .materialized_sums
        .iter()
        .find(|m| m.target_column == column)
    else {
        return Ok(single_result(&current_balance.to_string()));
    };

    // The source collection is a second read, resolved from the catalog rather
    // than the argument list, and it needs its own grant: a caller who can read
    // the balance is not thereby entitled to the ledger it was summed from.
    // `value_expr` can name any of its columns, so a redaction rule anywhere on
    // it is refused rather than silently summed over hidden values.
    gate.authorize(&mat_def.source_collection)?;
    gate.require_document_engine(&mat_def.source_collection, "BALANCE_AS_OF")?;
    gate.refuse_if_any_redaction(&mat_def.source_collection, "the as-of balance")?;

    // Scan the source collection for rows where join_column = key AND created_at > as_of.
    let source_vshard =
        nodedb_types::CollectionKey::from_bare(database_id, &mat_def.source_collection).vshard();
    let mut source_scan =
        PhysicalPlan::Document(nodedb_physical::physical_plan::DocumentOp::Scan {
            collection: nodedb_types::QualifiedCollection::new(
                database_id,
                &mat_def.source_collection,
            ),
            limit: usize::MAX,
            offset: 0,
            sort_keys: Vec::new(),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            distinct: false,
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
            prefilter: None,
        });
    gate.inject_rls(&mut source_scan)?;

    let source_resp = dispatch_utils::dispatch_to_data_plane(
        state,
        tenant_id,
        database_id,
        source_vshard,
        source_scan,
        TraceId::ZERO,
    )
    .await
    .and_then(refuse_error_status)
    .map_err(|e| DdlError::from_error_in_context("source scan failed", &e))?;

    // `scan_rows` unwraps the `{"id", "data"}` scan envelope so matching and
    // `value_expr` evaluation read the stored fields, typed.
    let source_docs = scan_rows(&source_resp.payload)?;

    // Sum value_expr for source rows where join_column = key AND created_at > as_of.
    let mut recent_sum = rust_decimal::Decimal::ZERO;
    for obj in &source_docs {
        let join_val = obj.get(&mat_def.join_column).and_then(value_text);
        if join_val.as_deref() != Some(key.as_str()) {
            continue;
        }

        let src_val = nodedb_types::Value::Object(obj.clone().into_iter().collect());
        let created_at =
            crate::data::executor::enforcement::retention::created_at_secs_of(&src_val);
        if let Some(ts) = created_at {
            if ts <= as_of_secs {
                continue;
            }
        } else {
            continue;
        }

        let delta_val = mat_def
            .value_expr
            .eval(
                &src_val,
                &crate::control::crs_context::crs_context_for(state),
            )
            .map_err(|e| {
                err(
                    crate::control::server::shared::ddl::sqlstate::eval_error_sqlstate(&e),
                    &format!("BALANCE_AS_OF: value_expr failed to evaluate: {e}"),
                )
            })?;
        if let Some(d) = value_to_decimal(&delta_val) {
            recent_sum = crate::query::checked_decimal_add(recent_sum, d, &collection)
                .map_err(|e| DdlError::from_error(&e))?;
        }
    }

    let as_of_balance = crate::query::checked_decimal_sub(current_balance, recent_sum, &collection)
        .map_err(|e| DdlError::from_error(&e))?;
    Ok(single_result(&as_of_balance.to_string()))
}
