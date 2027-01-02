// SPDX-License-Identifier: BUSL-1.1

//! RESP `SCAN` and `KEYS` handlers with primary-key redaction enforcement.

use nodedb_physical::physical_plan::KvOp;
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::{DatabaseId, QualifiedCollection, Value};

use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::control::server::response_shape::redaction::QueryRedaction;
use crate::control::state::SharedState;

use super::codec::RespValue;
use super::command::RespCommand;
use super::gateway_dispatch::dispatch_kv;
use super::payload::redacted_scan_keys;
use super::redaction::{resp_kv_key_is_redacted, resp_kv_primary_key_column, resp_redaction};
use super::session::RespSession;

const DEFAULT_KV_KEY_COLUMN: &str = "key";

struct ParsedScanOptions {
    match_pattern: Option<String>,
    count: usize,
    filters: Vec<u8>,
}

fn key_redaction_refusal(session: &RespSession, pk_col: &str, detail: &str) -> crate::Error {
    crate::Error::RejectedAuthz {
        tenant_id: session.tenant_id,
        resource: format!(
            "column '{pk_col}' on '{}' is redacted for this role: {detail} is not permitted, \
             because the stored key is read before redaction applies",
            session.collection
        ),
    }
}

fn strip_field_qualifier(field: &str) -> (&str, &str) {
    let stripped = field.strip_prefix("$.").unwrap_or(field);
    let bare = stripped.rsplit_once('.').map_or(stripped, |(_, col)| col);
    (stripped, bare)
}

/// Decode a RESP `SCAN` cursor. `"0"` starts from the beginning; a positive
/// decimal integer names the engine's slot or index cursor; valid base64
/// remains accepted for legacy opaque cursors. Other text is refused.
fn decode_cursor(cursor: &str) -> Result<Vec<u8>, RespValue> {
    if cursor == "0" {
        return Ok(Vec::new());
    }
    if !cursor.is_empty() && cursor.bytes().all(|b| b.is_ascii_digit()) {
        let pos = cursor
            .parse::<u64>()
            .map_err(|_| RespValue::err("ERR invalid cursor"))?;
        return Ok(pos.to_be_bytes().to_vec());
    }
    base64::Engine::decode(&base64::engine::general_purpose::STANDARD, cursor)
        .map_err(|_| RespValue::err("ERR invalid cursor"))
}

fn parse_scan_cursor(
    cmd: &RespCommand,
    session: &RespSession,
    pk_col: &str,
    key_is_redacted: bool,
) -> Result<Vec<u8>, RespValue> {
    let Some(raw_cursor) = cmd.arg(0) else {
        return Err(RespValue::err(
            "ERR wrong number of arguments for 'scan' command",
        ));
    };
    if key_is_redacted && raw_cursor != b"0" {
        return Err(RespValue::from_error(&key_redaction_refusal(
            session,
            pk_col,
            "a non-zero SCAN cursor",
        )));
    }
    let Some(cursor_str) = cmd.arg_str(0) else {
        return Err(RespValue::err("ERR invalid cursor"));
    };
    let cursor = decode_cursor(cursor_str)?;
    if key_is_redacted && !cursor.is_empty() {
        return Err(RespValue::from_error(&key_redaction_refusal(
            session,
            pk_col,
            "a non-zero SCAN cursor",
        )));
    }
    Ok(cursor)
}

fn parse_scan_options(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
    redaction: Option<&QueryRedaction>,
    pk_col: &str,
    key_is_redacted: bool,
) -> Result<ParsedScanOptions, RespValue> {
    let mut match_pattern: Option<String> = None;
    let mut count: usize = 10;
    let mut parsed_filters: Vec<ScanFilter> = Vec::new();

    let mut i = 1;
    while i < cmd.argc() {
        let Some(flag) = cmd.arg_str(i).map(str::to_ascii_uppercase) else {
            return Err(RespValue::err("ERR syntax error"));
        };
        match flag.as_str() {
            "MATCH" => {
                if i + 1 >= cmd.argc() {
                    return Err(RespValue::err("ERR syntax error"));
                }
                if key_is_redacted && cmd.arg(i + 1).is_some_and(|raw| raw != b"*") {
                    return Err(RespValue::from_error(&key_redaction_refusal(
                        session,
                        pk_col,
                        "a MATCH pattern over a redacted key column",
                    )));
                }
                let Some(pattern) = cmd.arg_str(i + 1) else {
                    return Err(RespValue::err("ERR syntax error"));
                };
                if key_is_redacted && pattern != "*" {
                    return Err(RespValue::from_error(&key_redaction_refusal(
                        session,
                        pk_col,
                        "a MATCH pattern over a redacted key column",
                    )));
                }
                match_pattern = Some(pattern.to_string());
                i += 2;
            }
            "COUNT" => {
                if i + 1 >= cmd.argc() {
                    return Err(RespValue::err("ERR syntax error"));
                }
                match cmd.arg_i64(i + 1) {
                    Some(n) if n > 0 => count = n as usize,
                    _ => {
                        return Err(RespValue::err(
                            "ERR value is not an integer or out of range",
                        ));
                    }
                }
                i += 2;
            }
            // NodeDB extension: SCAN 0 FILTER <field> = <value>
            "FILTER" => {
                if i + 4 > cmd.argc() {
                    return Err(RespValue::err("ERR syntax error"));
                }
                let Some(field) = cmd.arg_str(i + 1) else {
                    return Err(RespValue::err("ERR syntax error"));
                };
                let Some(op_str) = cmd.arg_str(i + 2) else {
                    return Err(RespValue::err("ERR syntax error"));
                };
                let Some(value) = cmd.arg_str(i + 3) else {
                    return Err(RespValue::err("ERR syntax error"));
                };
                let (stripped, bare) = strip_field_qualifier(field);
                let references_key = stripped == DEFAULT_KV_KEY_COLUMN
                    || bare == DEFAULT_KV_KEY_COLUMN
                    || stripped == pk_col
                    || bare == pk_col;
                if key_is_redacted && references_key {
                    return Err(RespValue::from_error(&key_redaction_refusal(
                        session,
                        pk_col,
                        "a FILTER predicate over a redacted key column",
                    )));
                }
                if redaction.is_some_and(|resolved| {
                    resolved.field_has_rule(&state.redaction, bare)
                        || (stripped != bare && resolved.field_has_rule(&state.redaction, stripped))
                }) {
                    return Err(RespValue::from_error(&crate::Error::RejectedAuthz {
                        tenant_id: session.tenant_id,
                        resource: format!(
                            "column '{field}' on '{}' is redacted for this role: \
                             a SCAN FILTER over a redacted column is not permitted",
                            session.collection
                        ),
                    }));
                }
                if op_str != "=" && !op_str.eq_ignore_ascii_case("eq") {
                    return Err(RespValue::err("ERR syntax error"));
                }
                parsed_filters.push(ScanFilter {
                    field: stripped.to_string(),
                    op: FilterOp::Eq,
                    value: Value::String(value.to_string()),
                    clauses: Vec::new(),
                    expr: None,
                });
                i += 4;
            }
            _ => {
                return Err(RespValue::err("ERR syntax error"));
            }
        }
    }

    let filters = if parsed_filters.is_empty() {
        Vec::new()
    } else {
        zerompk::to_msgpack_vec(&parsed_filters)
            .map_err(|_| RespValue::err("ERR filter serialization failed"))?
    };

    Ok(ParsedScanOptions {
        match_pattern,
        count,
        filters,
    })
}

/// `SCAN cursor [MATCH pattern] [COUNT count] [FILTER field = value]`
pub(super) async fn handle_scan(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    let redaction = match resp_redaction(state, session) {
        Ok(redaction) => redaction,
        Err(e) => return RespValue::from_error(&e),
    };
    let pk_col = match resp_kv_primary_key_column(state, session) {
        Ok(pk) => pk,
        Err(e) => return RespValue::from_error(&e),
    };
    let key_is_redacted = resp_kv_key_is_redacted(state, redaction.as_ref(), &pk_col);

    let cursor = match parse_scan_cursor(cmd, session, &pk_col, key_is_redacted) {
        Ok(cursor) => cursor,
        Err(resp) => return resp,
    };
    let options = match parse_scan_options(
        cmd,
        session,
        state,
        redaction.as_ref(),
        &pk_col,
        key_is_redacted,
    ) {
        Ok(opts) => opts,
        Err(resp) => return resp,
    };

    let plan = PhysicalPlan::Kv(KvOp::Scan {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, &session.collection),
        cursor,
        count: options.count,
        filters: options.filters,
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        match_pattern: options.match_pattern,
        sort_keys: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        sync_envelopes: false,
        include_cursor: true,
    });

    match dispatch_kv(state, session, plan).await {
        Ok(resp) if resp.status == Status::Ok => {
            match super::payload::redacted_scan_page(
                &resp.payload,
                redaction.as_ref(),
                &state.redaction,
                &pk_col,
            ) {
                Some((next_cursor, keys)) => RespValue::array(vec![
                    RespValue::bulk_str(&next_cursor),
                    RespValue::array(keys.into_iter().map(RespValue::bulk).collect()),
                ]),
                None => {
                    tracing::warn!("RESP SCAN: failed to decode KV scan payload");
                    RespValue::err("ERR scan result could not be decoded")
                }
            }
        }
        Ok(_) => RespValue::array(vec![RespValue::bulk_str("0"), RespValue::array(vec![])]),
        Err(e) => RespValue::from_error(&e),
    }
}

/// `KEYS pattern`
pub(super) async fn handle_keys(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    let redaction = match resp_redaction(state, session) {
        Ok(redaction) => redaction,
        Err(e) => return RespValue::from_error(&e),
    };
    let pk_col = match resp_kv_primary_key_column(state, session) {
        Ok(pk) => pk,
        Err(e) => return RespValue::from_error(&e),
    };
    let key_is_redacted = resp_kv_key_is_redacted(state, redaction.as_ref(), &pk_col);

    if key_is_redacted && cmd.arg(0).is_some_and(|raw| raw != b"*") {
        return RespValue::from_error(&key_redaction_refusal(
            session,
            &pk_col,
            "a KEYS pattern over a redacted key column",
        ));
    }
    let pattern = match cmd.arg(0) {
        None => "*",
        Some(_) => match cmd.arg_str(0) {
            Some(pat) => pat,
            None => return RespValue::err("ERR invalid pattern for 'keys' command"),
        },
    };
    if key_is_redacted && pattern != "*" {
        return RespValue::from_error(&key_redaction_refusal(
            session,
            &pk_col,
            "a KEYS pattern over a redacted key column",
        ));
    }

    let plan = PhysicalPlan::Kv(KvOp::Scan {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, &session.collection),
        cursor: Vec::new(),
        count: usize::MAX,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        match_pattern: Some(pattern.to_string()),
        sort_keys: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        sync_envelopes: false,
        include_cursor: false,
    });

    match dispatch_kv(state, session, plan).await {
        Ok(resp) if resp.status == Status::Ok => {
            match redacted_scan_keys(&resp.payload, redaction.as_ref(), &state.redaction, &pk_col) {
                Some(keys) => RespValue::array(keys.into_iter().map(RespValue::bulk).collect()),
                None => {
                    tracing::warn!("RESP KEYS: failed to decode KV scan payload");
                    RespValue::err("ERR keys result could not be decoded")
                }
            }
        }
        Ok(_) => RespValue::array(vec![]),
        Err(e) => RespValue::from_error(&e),
    }
}

#[cfg(test)]
#[path = "handler_scan_tests.rs"]
mod tests;
