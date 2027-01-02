// SPDX-License-Identifier: BUSL-1.1

//! RESP handlers for Redis-compatible sorted set commands.
//!
//! ZADD, ZREM, ZRANK, ZREVRANK, ZRANGE, ZRANGEBYSCORE, ZCARD, ZSCORE, ZINCRBY.
//!
//! These commands operate on a sorted index (created via CREATE SORTED INDEX).
//! The sorted index name is the RESP session's current collection (SELECT db).

use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::control::state::SharedState;
use nodedb_physical::physical_plan::KvOp;
use nodedb_types::QualifiedCollection;

use super::codec::RespValue;
use super::command::RespCommand;
use super::handler::{dispatch_kv, dispatch_kv_write};
use super::key_normalize::{normalize_resp_key, normalize_resp_key_str, normalize_resp_keys};
use super::payload::{payload_field_i64, payload_json};
use super::redaction::resp_redaction;
use super::session::RespSession;
use crate::control::server::response_shape::redaction::redact_envelope_row;

/// A ZADD score: a finite float or an infinity. NaN is refused, as Redis does.
fn parse_score(text: &str) -> Result<f64, RespValue> {
    match text.parse::<f64>() {
        Ok(score) if !score.is_nan() => Ok(score),
        _ => Err(RespValue::err("ERR value is not a valid float")),
    }
}

/// A sorted set member is a string in storage. Other bytes are refused, so no
/// command stores a different member than the one it was sent.
fn utf8_member(bytes: &[u8], command: &str) -> Result<String, RespValue> {
    String::from_utf8(bytes.to_vec())
        .map_err(|_| RespValue::err(format!("ERR invalid UTF-8 member for '{command}' command")))
}

/// The stored value of one ZADD entry. Infinite scores keep their value.
fn encode_entry(score: f64, member: &str) -> Result<Vec<u8>, RespValue> {
    let entry = nodedb_types::Value::Object(std::collections::HashMap::from([
        ("score".to_string(), nodedb_types::Value::Float(score)),
        (
            "member".to_string(),
            nodedb_types::Value::String(member.to_string()),
        ),
    ]));
    nodedb_types::value_to_msgpack(&entry)
        .map_err(|e| RespValue::err(format!("ERR cannot encode sorted set entry: {e}")))
}

/// ZADD key score member [score member ...]
///
/// Adds members with scores to a sorted index. The "key" is the sorted index name.
/// Each score/member pair is inserted by writing to the underlying KV collection
/// (which triggers sorted index auto-maintenance).
///
/// For RESP compatibility, ZADD dispatches a KV PUT with the score embedded
/// in the value, which auto-updates the sorted index.
pub(super) async fn handle_zadd(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    // ZADD needs at least: score member
    if cmd.argc() < 2 || !cmd.argc().is_multiple_of(2) {
        return RespValue::err("ERR wrong number of arguments for 'zadd' command");
    }

    // In RESP mode, the sorted index name = session.collection.
    // The args are: score1 member1 [score2 member2 ...]
    let index_name = session.collection.clone();

    // Every pair is parsed before any write, so an invalid score refuses the
    // whole command.
    let mut members: Vec<(f64, String)> = Vec::with_capacity(cmd.argc() / 2);
    let mut i = 0;
    while i + 1 < cmd.argc() {
        let score_str = match cmd.arg_str(i) {
            Some(s) => s,
            None => return RespValue::err("ERR value is not a valid float"),
        };
        let score = match parse_score(score_str) {
            Ok(score) => score,
            Err(reply) => return reply,
        };
        let member = match utf8_member(&cmd.args[i + 1], "zadd") {
            Ok(member) => member,
            Err(reply) => return reply,
        };
        let member = match normalize_resp_key_str(state, session, &member) {
            Ok(member) => member,
            Err(e) => return RespValue::from_error(&e),
        };
        members.push((score, member));
        i += 2;
    }

    // Every member's identity, in one batch at the index collection's home.
    let keys: Vec<&[u8]> = members
        .iter()
        .map(|(_, member)| member.as_bytes())
        .collect();
    let surrogates = match crate::control::server::surrogate_exchange::assign_surrogates_routed(
        state,
        nodedb_types::CollectionKey::from_bare(crate::types::DatabaseId::DEFAULT, &index_name),
        session.tenant_id,
        &keys,
        crate::types::TraceId::ZERO,
    )
    .await
    {
        Ok(s) => s,
        Err(e) => return RespValue::from_error(&e),
    };

    let mut added = 0i64;
    for ((score, member), surrogate) in members.into_iter().zip(surrogates) {
        // Write to the underlying KV collection as a MessagePack document
        // containing the score and member. The sorted index auto-maintenance
        // in KvEngine::put will update the order-statistic tree.
        let value = match encode_entry(score, &member) {
            Ok(value) => value,
            Err(reply) => return reply,
        };

        let plan = PhysicalPlan::Kv(KvOp::Put {
            collection: QualifiedCollection::new(crate::types::DatabaseId::DEFAULT, &index_name),
            // Resolved from the catalog before the write is journaled.
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::pending(),
            key: member.into_bytes(),
            value,
            ttl_ms: 0,
            surrogate,
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        });

        match dispatch_kv_write(state, session, plan).await {
            Ok(_) => added += 1,
            Err(e) => return RespValue::from_error(&e),
        }
    }

    RespValue::integer(added)
}

/// ZREM key member [member ...]
pub(super) async fn handle_zrem(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    if cmd.argc() < 1 {
        return RespValue::err("ERR wrong number of arguments for 'zrem' command");
    }

    let keys = match normalize_resp_keys(state, session, &cmd.args) {
        Ok(keys) => keys,
        Err(e) => return RespValue::from_error(&e),
    };
    let plan = PhysicalPlan::Kv(KvOp::Delete {
        collection: QualifiedCollection::new(
            crate::types::DatabaseId::DEFAULT,
            &session.collection,
        ),
        keys,
        // Filled by the RLS injection pass `dispatch_kv_write` runs.
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        // RESP has no RETURNING clause.
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });

    match dispatch_kv_write(state, session, plan).await {
        Ok(resp) => {
            let count = payload_field_i64(&resp.payload, "deleted").unwrap_or(0);
            RespValue::integer(count)
        }
        Err(e) => RespValue::from_error(&e),
    }
}

/// ZRANK key member — returns 0-based rank (Redis convention).
pub(super) async fn handle_zrank(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    let Some(raw_member) = cmd.arg(0) else {
        return RespValue::err("ERR wrong number of arguments for 'zrank' command");
    };
    let primary_key = match normalize_resp_key(state, session, raw_member) {
        Ok(key) => key,
        Err(e) => return RespValue::from_error(&e),
    };

    let plan = PhysicalPlan::Kv(KvOp::SortedIndexRank {
        index_name: session.collection.clone(),
        primary_key,
        system_time: nodedb_types::SystemTimeScope::Current,
    });

    match dispatch_kv(state, session, plan).await {
        Ok(resp) if resp.status == Status::Ok => {
            let rank = payload_field_i64(&resp.payload, "rank");
            match rank {
                Some(r) if r > 0 => RespValue::integer(r - 1), // Convert to 0-based.
                _ => RespValue::nil(),
            }
        }
        Ok(_) => RespValue::nil(),
        Err(e) => RespValue::from_error(&e),
    }
}

/// The `start` and `stop` of ZRANGE. A non-integer is refused, never read as 0.
fn parse_range(cmd: &RespCommand) -> Result<(i64, i64), RespValue> {
    match (cmd.arg_i64(0), cmd.arg_i64(1)) {
        (Some(start), Some(stop)) => Ok((start, stop)),
        _ => Err(RespValue::err(
            "ERR value is not an integer or out of range",
        )),
    }
}

/// ZRANGE key start stop — returns members in rank range [start, stop] (0-based).
pub(super) async fn handle_zrange(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    if cmd.argc() < 2 {
        return RespValue::err("ERR wrong number of arguments for 'zrange' command");
    }

    // Resolved once for this command, before the dispatch whose rows it covers.
    let redaction = match resp_redaction(state, session) {
        Ok(redaction) => redaction,
        Err(e) => return RespValue::from_error(&e),
    };

    let (start, stop) = match parse_range(cmd) {
        Ok(range) => range,
        Err(reply) => return reply,
    };

    // Fetch enough entries to cover the range.
    // ZRANGE uses 0-based inclusive indices; negative means from end.
    // An index from the end needs the member count, so it fetches every entry.
    let k = top_k_for_range(start, stop);

    let plan = PhysicalPlan::Kv(KvOp::SortedIndexTopK {
        index_name: session.collection.clone(),
        k,
        system_time: nodedb_types::SystemTimeScope::Current,
    });

    match dispatch_kv(state, session, plan).await {
        Ok(resp) if resp.status == Status::Ok => {
            let mut rows: Vec<serde_json::Value> = match payload_json(&resp.payload) {
                serde_json::Value::Array(rows) => rows,
                _ => Vec::new(),
            };
            // Each row is `{rank, key}`: `rank` is index metadata, `key` is the
            // member's primary key — the same column a KV scan lists, so the
            // same rule covers it here.
            for row in &mut rows {
                redact_envelope_row(
                    redaction.as_ref(),
                    &state.redaction,
                    crate::data::executor::response_codec::RowContext::Flat,
                    row,
                );
            }
            let total = rows.len() as i64;

            let actual_start = if start < 0 {
                total.saturating_add(start).max(0) as usize
            } else {
                start as usize
            };
            let actual_stop = if stop < 0 {
                let s = total.saturating_add(stop);
                if s < 0 {
                    return RespValue::array(vec![]);
                }
                s as usize
            } else {
                (stop as usize).min(rows.len().saturating_sub(1))
            };

            if actual_start > actual_stop || actual_start >= rows.len() {
                return RespValue::array(vec![]);
            }

            let items: Vec<RespValue> = rows[actual_start..=actual_stop]
                .iter()
                .filter_map(|row| {
                    row.get("key")
                        .and_then(|v| v.as_str())
                        .map(|k| RespValue::bulk(k.as_bytes().to_vec()))
                })
                .collect();
            RespValue::array(items)
        }
        Ok(_) => RespValue::array(vec![]),
        Err(e) => RespValue::from_error(&e),
    }
}

/// ZCARD key — returns cardinality.
pub(super) async fn handle_zcard(session: &RespSession, state: &SharedState) -> RespValue {
    let plan = PhysicalPlan::Kv(KvOp::SortedIndexCount {
        index_name: session.collection.clone(),
        system_time: nodedb_types::SystemTimeScope::Current,
    });

    match dispatch_kv(state, session, plan).await {
        Ok(resp) if resp.status == Status::Ok => {
            let count = payload_field_i64(&resp.payload, "count").unwrap_or(0);
            RespValue::integer(count)
        }
        Ok(_) => RespValue::integer(0),
        Err(e) => RespValue::from_error(&e),
    }
}

/// ZSCORE key member — returns score as bulk string.
pub(super) async fn handle_zscore(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    let Some(raw_member) = cmd.arg(0) else {
        return RespValue::err("ERR wrong number of arguments for 'zscore' command");
    };
    let primary_key = match normalize_resp_key(state, session, raw_member) {
        Ok(key) => key,
        Err(e) => return RespValue::from_error(&e),
    };

    // Resolved once for this command, before the dispatch whose value it covers.
    let redaction = match resp_redaction(state, session) {
        Ok(redaction) => redaction,
        Err(e) => return RespValue::from_error(&e),
    };

    let plan = PhysicalPlan::Kv(KvOp::SortedIndexScore {
        index_name: session.collection.clone(),
        primary_key,
        system_time: nodedb_types::SystemTimeScope::Current,
    });

    match dispatch_kv(state, session, plan).await {
        Ok(resp) if resp.status == Status::Ok => {
            // The payload names its one cell `score`, which is also the field
            // ZADD stores the ordering value under, so a rule on `score`
            // covers this read the same way it covers a SELECT of that column.
            let mut json = payload_json(&resp.payload);
            redact_envelope_row(
                redaction.as_ref(),
                &state.redaction,
                crate::data::executor::response_codec::RowContext::Flat,
                &mut json,
            );
            if let Some(serde_json::Value::String(score)) = json.get("score") {
                if score == "null" {
                    return RespValue::nil();
                }
                return RespValue::bulk(score.as_bytes().to_vec());
            }
            RespValue::nil()
        }
        Ok(_) => RespValue::nil(),
        Err(e) => RespValue::from_error(&e),
    }
}

/// The number of leading entries an inclusive ZRANGE `start stop` needs. A
/// negative index counts from the end, so it needs every entry.
fn top_k_for_range(start: i64, stop: i64) -> u32 {
    if start < 0 || stop < 0 {
        return u32::MAX;
    }
    u32::try_from(stop.saturating_add(1)).unwrap_or(u32::MAX)
}

#[cfg(test)]
#[path = "handler_sorted_tests.rs"]
mod tests;
