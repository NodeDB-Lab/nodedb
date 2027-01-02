// SPDX-License-Identifier: BUSL-1.1

//! Hash field RESP command handlers: HGET, HMGET, HSET, FLUSHDB.

use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::control::server::shared::response_payload::payload_or_typed_error;
use crate::control::state::SharedState;
use nodedb_physical::physical_plan::KvOp;
use nodedb_types::QualifiedCollection;

use super::codec::RespValue;
use super::command::RespCommand;
use super::handler::{dispatch_kv, dispatch_kv_write};
use super::key_normalize::normalize_resp_key;
use super::payload::{payload_field_i64, payload_json};
use super::redaction::resp_redaction;
use super::session::RespSession;
use crate::control::server::response_shape::redaction::redact_envelope_row;

/// A hash field name is a string in storage. Other bytes are refused, so no
/// command reads or writes a different field than the one it was sent.
fn utf8_field(bytes: &[u8], command: &str) -> Result<String, RespValue> {
    std::str::from_utf8(bytes).map(str::to_string).map_err(|_| {
        RespValue::err(format!(
            "ERR invalid UTF-8 field name for '{command}' command"
        ))
    })
}

/// A hash value is a string in storage. Other bytes are refused, so HSET
/// never stores a value different from the one it was sent.
fn utf8_value(bytes: &[u8], command: &str) -> Result<String, RespValue> {
    std::str::from_utf8(bytes)
        .map(str::to_string)
        .map_err(|_| RespValue::err(format!("ERR invalid UTF-8 value for '{command}' command")))
}

pub(super) async fn handle_hget(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    if cmd.argc() < 2 {
        return RespValue::err("ERR wrong number of arguments for 'hget' command");
    }

    let key = match normalize_resp_key(state, session, &cmd.args[0]) {
        Ok(key) => key,
        Err(e) => return RespValue::from_error(&e),
    };
    let field = match utf8_field(&cmd.args[1], "hget") {
        Ok(field) => field,
        Err(reply) => return reply,
    };

    // Resolved once for this command, before the dispatch whose field it covers.
    let redaction = match resp_redaction(state, session) {
        Ok(redaction) => redaction,
        Err(e) => return RespValue::from_error(&e),
    };

    let plan = PhysicalPlan::Kv(KvOp::FieldGet {
        collection: QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            &session.collection,
        ),
        key,
        fields: vec![field.clone()],
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    });

    match dispatch_kv(state, session, plan).await {
        Ok(resp) if resp.status == Status::Ok => {
            // A field-get payload is already a map keyed by the stored field
            // names the rules name, so it is redacted exactly as a result row.
            let mut json = payload_json(&resp.payload);
            redact_envelope_row(
                redaction.as_ref(),
                &state.redaction,
                crate::data::executor::response_codec::RowContext::Flat,
                &mut json,
            );
            match json.get(&field) {
                Some(serde_json::Value::Null) | None => RespValue::nil(),
                Some(serde_json::Value::String(s)) => RespValue::bulk_str(s),
                Some(v) => RespValue::bulk(v.to_string().into_bytes()),
            }
        }
        Ok(_) => RespValue::nil(),
        Err(e) => RespValue::from_error(&e),
    }
}

pub(super) async fn handle_hmget(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    if cmd.argc() < 2 {
        return RespValue::err("ERR wrong number of arguments for 'hmget' command");
    }

    let key = match normalize_resp_key(state, session, &cmd.args[0]) {
        Ok(key) => key,
        Err(e) => return RespValue::from_error(&e),
    };
    let fields: Vec<String> = match cmd.args[1..]
        .iter()
        .map(|a| utf8_field(a, "hmget"))
        .collect()
    {
        Ok(fields) => fields,
        Err(reply) => return reply,
    };

    // Resolved once for the whole command, not once per requested field.
    let redaction = match resp_redaction(state, session) {
        Ok(redaction) => redaction,
        Err(e) => return RespValue::from_error(&e),
    };

    let plan = PhysicalPlan::Kv(KvOp::FieldGet {
        collection: QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            &session.collection,
        ),
        key,
        fields: fields.clone(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    });

    match dispatch_kv(state, session, plan).await {
        Ok(resp) if resp.status == Status::Ok => {
            // See `handle_hget`: the payload is a stored-field-keyed map.
            let mut json = payload_json(&resp.payload);
            redact_envelope_row(
                redaction.as_ref(),
                &state.redaction,
                crate::data::executor::response_codec::RowContext::Flat,
                &mut json,
            );
            let items: Vec<RespValue> = fields
                .iter()
                .map(|f| match json.get(f) {
                    Some(serde_json::Value::Null) | None => RespValue::nil(),
                    Some(serde_json::Value::String(s)) => RespValue::bulk_str(s),
                    Some(v) => RespValue::bulk(v.to_string().into_bytes()),
                })
                .collect();
            RespValue::array(items)
        }
        Ok(_) => RespValue::nil_array(),
        Err(e) => RespValue::from_error(&e),
    }
}

pub(super) async fn handle_hset(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    if cmd.argc() < 3 || !(cmd.argc() - 1).is_multiple_of(2) {
        return RespValue::err("ERR wrong number of arguments for 'hset' command");
    }

    let key = match normalize_resp_key(state, session, &cmd.args[0]) {
        Ok(key) => key,
        Err(e) => return RespValue::from_error(&e),
    };
    // Each value is msgpack-encoded: the field-set merge decodes every
    // update as msgpack, the same encoding the SQL UPDATE lowering emits.
    let mut updates = Vec::with_capacity((cmd.argc() - 1) / 2);
    for pair in cmd.args[1..].chunks(2) {
        let field = match utf8_field(&pair[0], "hset") {
            Ok(field) => field,
            Err(reply) => return reply,
        };
        let value = match utf8_value(&pair[1], "hset") {
            Ok(value) => nodedb_types::Value::String(value),
            Err(reply) => return reply,
        };
        let encoded = match nodedb_types::value_to_msgpack(&value) {
            Ok(encoded) => encoded,
            Err(e) => return RespValue::err(format!("ERR cannot encode hash value: {e}")),
        };
        updates.push((
            field,
            nodedb_physical::physical_plan::UpdateValue::Literal(encoded),
        ));
    }

    // Content-addressed cross-engine identity so the merged row keeps the
    // surrogate its original insert assigned.
    let surrogate = match crate::control::server::surrogate_exchange::assign_surrogate_routed(
        state,
        nodedb_types::CollectionKey::from_bare(
            nodedb_types::DatabaseId::DEFAULT,
            &session.collection,
        ),
        session.tenant_id,
        &key,
        crate::types::TraceId::ZERO,
    )
    .await
    {
        Ok(s) => s,
        Err(e) => return RespValue::from_error(&e),
    };

    let plan = PhysicalPlan::Kv(KvOp::FieldSet {
        collection: QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            &session.collection,
        ),
        // Resolved from the catalog before the write is journaled.
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::pending(),
        key,
        updates,
        surrogate,
        // RESP HSET semantics: an absent key is created.
        if_present: false,
        // Filled by the RLS injection pass `dispatch_kv_write` runs.
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        // RESP has no RETURNING clause.
        returning: None,
        rls_filters: Vec::new(),
    });

    // A rejected write surfaces as the error it is, never as `0` fields
    // added.
    match dispatch_kv_write(state, session, plan)
        .await
        .and_then(payload_or_typed_error)
    {
        Ok(payload) => {
            let added = payload_field_i64(&payload, "fields_added").unwrap_or(0);
            RespValue::integer(added)
        }
        Err(e) => RespValue::from_error(&e),
    }
}

pub(super) async fn handle_flushdb(session: &RespSession, state: &SharedState) -> RespValue {
    let plan = PhysicalPlan::Kv(KvOp::Truncate {
        collection: QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            &session.collection,
        ),
        restart_identity: false,
    });

    match dispatch_kv_write(state, session, plan).await {
        Ok(_) => RespValue::ok(),
        Err(e) => RespValue::from_error(&e),
    }
}

#[cfg(test)]
#[path = "handler_hash_tests.rs"]
mod tests;
