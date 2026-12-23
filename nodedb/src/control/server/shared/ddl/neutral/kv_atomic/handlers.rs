// SPDX-License-Identifier: BUSL-1.1

//! The four public `SELECT KV_*(...)` entry points: `KV_INCR` / `KV_DECR`
//! (one function, `negate`-switched), `KV_INCR_FLOAT`, `KV_CAS`, and
//! `KV_GETSET`. Each parses its SQL-text arguments, resolves a surrogate for
//! the target key, builds the matching [`KvOp`], and hands off to
//! [`dispatch_and_respond`](super::dispatch::dispatch_and_respond) for
//! authorization, in-transaction routing, and response shaping.

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::DmlTxnCtx;
use crate::control::state::SharedState;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::{KvCounterShape, KvOp, PhysicalPlan};
use nodedb_sql::planner::dml_helpers::KvCounterKind;

use super::super::super::result::{DdlError, DdlResult};
use super::args::{name_arg, parse_function_args, parse_i64, parse_optional_ttl, unquote};
use super::dispatch::{KvAtomicDispatch, ddl_err, dispatch_and_respond};

/// Handle `SELECT KV_INCR(collection, key, delta [, TTL => seconds])`
///
/// Returns the new counter integer as a single `INT8` column.
pub async fn kv_incr(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    negate: bool,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let func_name = if negate { "KV_DECR" } else { "KV_INCR" };
    let args = parse_function_args(sql, func_name)?;

    if args.len() < 3 {
        return Err(ddl_err(
            "42601",
            format!("{func_name} requires at least 3 arguments: (collection, key, delta)"),
        ));
    }

    let collection = name_arg(&args[0])?;
    let key = unquote(&args[1]);
    let delta: i64 = parse_i64(&args[2], func_name)?;
    let delta = if negate {
        delta
            .checked_neg()
            .ok_or_else(|| ddl_err("22003", format!("{func_name}: delta overflow on negation")))?
    } else {
        delta
    };

    let ttl_ms = parse_optional_ttl(&args[3..])?;

    let vshard = nodedb_types::CollectionKey::from_bare(database_id, &collection).vshard();
    // A refused caller binds no surrogate.
    authorize_atomic_write(state, identity, database_id, &collection)?;
    let surrogate = crate::control::server::surrogate_exchange::assign_surrogate_routed(
        state,
        nodedb_types::CollectionKey::from_bare(database_id, &collection),
        identity.tenant_id,
        key.as_bytes(),
        crate::types::TraceId::ZERO,
    )
    .await
    .map_err(|e| DdlError::from_error(&e))?;
    let shape = counter_shape(
        state,
        identity,
        database_id,
        &collection,
        &key,
        KvCounterKind::Integer,
    )?;
    let plan = PhysicalPlan::Kv(KvOp::Incr {
        collection: nodedb_types::QualifiedCollection::new(database_id, &collection),
        // Resolved from the catalog before the write is journaled.
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::pending(),
        key: key.as_bytes().to_vec(),
        delta,
        ttl_ms,
        surrogate,
        // Filled by `dispatch_and_respond`, which runs the same RLS injection
        // pass the planner-driven path runs.
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        shape,
        ttl_mode: nodedb_physical::physical_plan::KvTtlMode::from_ttl_ms(ttl_ms),
    });

    dispatch_and_respond(
        state,
        identity,
        database_id,
        KvAtomicDispatch {
            vshard,
            plan,
            func_name,
            collections: &[collection.as_str()],
        },
        txn_ctx,
    )
    .await
}

/// Handle `SELECT KV_INCR_FLOAT(collection, key, delta)`
///
/// Returns `{"value": <new_value>}` as a single text column.
pub async fn kv_incr_float(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let args = parse_function_args(sql, "KV_INCR_FLOAT")?;

    if args.len() < 3 {
        return Err(ddl_err(
            "42601",
            "KV_INCR_FLOAT requires 3 arguments: (collection, key, delta)",
        ));
    }

    let collection = name_arg(&args[0])?;
    let key = unquote(&args[1]);
    // The delta stays the client's decimal text, so the engine adds every
    // digit the client wrote.
    let delta = unquote(&args[2]).trim().to_string();
    if !nodedb_physical::kv_atomic::float_text::is_decimal_number(&delta) {
        return Err(ddl_err(
            "42601",
            format!(
                "KV_INCR_FLOAT: delta must be a decimal number, got '{}'",
                args[2]
            ),
        ));
    }

    let vshard = nodedb_types::CollectionKey::from_bare(database_id, &collection).vshard();
    // A refused caller binds no surrogate.
    authorize_atomic_write(state, identity, database_id, &collection)?;
    let surrogate = crate::control::server::surrogate_exchange::assign_surrogate_routed(
        state,
        nodedb_types::CollectionKey::from_bare(database_id, &collection),
        identity.tenant_id,
        key.as_bytes(),
        crate::types::TraceId::ZERO,
    )
    .await
    .map_err(|e| DdlError::from_error(&e))?;
    let shape = counter_shape(
        state,
        identity,
        database_id,
        &collection,
        &key,
        KvCounterKind::Float,
    )?;
    let plan = PhysicalPlan::Kv(KvOp::IncrFloat {
        collection: nodedb_types::QualifiedCollection::new(database_id, &collection),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::pending(),
        key: key.as_bytes().to_vec(),
        delta,
        surrogate,
        // Filled by `dispatch_and_respond` — see `kv_incr`.
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        shape,
    });

    dispatch_and_respond(
        state,
        identity,
        database_id,
        KvAtomicDispatch {
            vshard,
            plan,
            func_name: "KV_INCR_FLOAT",
            collections: &[collection.as_str()],
        },
        txn_ctx,
    )
    .await
}

/// The grants an atomic needs: it writes, and it reports the value it
/// replaced or computed.
fn authorize_atomic_write(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
) -> Result<(), DdlError> {
    let gate =
        super::super::read_gate::CollectionReadGate::for_request(state, identity, database_id)?;
    gate.authorize(collection)?;
    gate.authorize_permission(
        collection,
        crate::control::security::identity::Permission::Write,
    )
}

/// The row an absent `key` in `collection` becomes, planned from the catalog.
///
/// The caller's grants are checked first, the same pair `dispatch_and_respond`
/// checks: planning the row reads the catalog and can evaluate a DEFAULT, so
/// a caller refused the collection must be refused before either happens.
fn counter_shape(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
    key: &str,
    kind: KvCounterKind,
) -> Result<KvCounterShape, DdlError> {
    authorize_atomic_write(state, identity, database_id, collection)?;
    crate::control::planner::sql_plan_convert::kv_counter_shape::kv_counter_shape(
        state,
        identity.tenant_id,
        database_id,
        collection,
        key,
        kind,
    )
    .map_err(|error| {
        let (_, sqlstate, message) =
            crate::control::server::pgwire::types::error_to_sqlstate(&error);
        DdlError::new(sqlstate, message)
    })
}

/// Handle `SELECT KV_CAS(collection, key, expected, new_value)`
///
/// Returns `{"success": bool, "current_value": "<base64>"}` as a single text column.
pub async fn kv_cas(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let args = parse_function_args(sql, "KV_CAS")?;

    if args.len() < 4 {
        return Err(ddl_err(
            "42601",
            "KV_CAS requires 4 arguments: (collection, key, expected, new_value)",
        ));
    }

    let collection = name_arg(&args[0])?;
    let key = unquote(&args[1]);
    let expected = unquote(&args[2]);
    let new_value = unquote(&args[3]);

    let vshard = nodedb_types::CollectionKey::from_bare(database_id, &collection).vshard();
    // A refused caller binds no surrogate.
    authorize_atomic_write(state, identity, database_id, &collection)?;
    let surrogate = crate::control::server::surrogate_exchange::assign_surrogate_routed(
        state,
        nodedb_types::CollectionKey::from_bare(database_id, &collection),
        identity.tenant_id,
        key.as_bytes(),
        crate::types::TraceId::ZERO,
    )
    .await
    .map_err(|e| DdlError::from_error(&e))?;
    let plan = PhysicalPlan::Kv(KvOp::Cas {
        collection: nodedb_types::QualifiedCollection::new(database_id, &collection),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::pending(),
        key: key.as_bytes().to_vec(),
        expected: expected.into_bytes(),
        new_value: new_value.into_bytes(),
        surrogate,
        // Filled by `dispatch_and_respond` — see `kv_incr`.
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });

    dispatch_and_respond(
        state,
        identity,
        database_id,
        KvAtomicDispatch {
            vshard,
            plan,
            func_name: "KV_CAS",
            collections: &[collection.as_str()],
        },
        txn_ctx,
    )
    .await
}

/// Handle `SELECT KV_GETSET(collection, key, new_value)`
///
/// Returns `{"old_value": "<base64>"}` as a single text column.
pub async fn kv_getset(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let args = parse_function_args(sql, "KV_GETSET")?;

    if args.len() < 3 {
        return Err(ddl_err(
            "42601",
            "KV_GETSET requires 3 arguments: (collection, key, new_value)",
        ));
    }

    let collection = name_arg(&args[0])?;
    let key = unquote(&args[1]);
    let new_value = unquote(&args[2]);

    let vshard = nodedb_types::CollectionKey::from_bare(database_id, &collection).vshard();
    // A refused caller binds no surrogate.
    authorize_atomic_write(state, identity, database_id, &collection)?;
    let surrogate = crate::control::server::surrogate_exchange::assign_surrogate_routed(
        state,
        nodedb_types::CollectionKey::from_bare(database_id, &collection),
        identity.tenant_id,
        key.as_bytes(),
        crate::types::TraceId::ZERO,
    )
    .await
    .map_err(|e| DdlError::from_error(&e))?;
    let plan = PhysicalPlan::Kv(KvOp::GetSet {
        collection: nodedb_types::QualifiedCollection::new(database_id, &collection),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::pending(),
        key: key.as_bytes().to_vec(),
        new_value: new_value.into_bytes(),
        surrogate,
        // Both filled by `dispatch_and_respond`: the read half gates the old
        // value this function returns, the write half the value it stores.
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });

    dispatch_and_respond(
        state,
        identity,
        database_id,
        KvAtomicDispatch {
            vshard,
            plan,
            func_name: "KV_GETSET",
            collections: &[collection.as_str()],
        },
        txn_ctx,
    )
    .await
}
