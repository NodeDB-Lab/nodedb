// SPDX-License-Identifier: BUSL-1.1

//! Single-key string commands: GET, SET, DEL, EXISTS, GETSET.

use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::control::server::shared::response_payload::payload_or_typed_error;
use crate::control::state::SharedState;
use nodedb_physical::physical_plan::KvOp;
use nodedb_types::{DatabaseId, QualifiedCollection};

use super::super::codec::RespValue;
use super::super::command::RespCommand;
use super::super::handler::{dispatch_kv, dispatch_kv_write, parse_positive_ttl_ms};
use super::super::payload::{payload_field_i64, payload_json};
use super::super::redaction::resp_redaction;
use super::super::session::RespSession;
use super::surrogate::resp_kv_surrogate;
use crate::control::server::response_shape::redaction::redact_stored_value_bytes;

pub(in crate::control::server::resp) async fn handle_get(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    let Some(key) = cmd.arg(0) else {
        return RespValue::err("ERR wrong number of arguments for 'get' command");
    };

    // Resolved once for this command, before the dispatch whose value it covers.
    let redaction = match resp_redaction(state, session) {
        Ok(redaction) => redaction,
        Err(e) => return RespValue::from_error(&e),
    };

    let plan = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, &session.collection),
        key: key.to_vec(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });

    match dispatch_kv(state, session, plan).await {
        Ok(resp) if resp.status == Status::Ok && !resp.payload.is_empty() => {
            // The Data Plane returns the stored bytes verbatim (`kv get` is a
            // raw passthrough), so the masking hook is applied to those bytes
            // rather than to a decoded row map.
            let mut value = resp.payload.to_vec();
            redact_stored_value_bytes(redaction.as_ref(), &state.redaction, &mut value);
            if value.is_empty() {
                RespValue::nil()
            } else {
                RespValue::bulk(value)
            }
        }
        Ok(_) => RespValue::nil(),
        Err(e) => RespValue::from_error(&e),
    }
}

struct SetOptions {
    ttl_ms: u64,
    nx: bool,
    xx: bool,
}

fn parse_set_options(cmd: &RespCommand) -> Result<SetOptions, RespValue> {
    let mut ttl_ms: u64 = 0;
    let mut nx = false;
    let mut xx = false;
    let mut i = 2;
    while i < cmd.argc() {
        match cmd.arg_str(i).map(|s| s.to_ascii_uppercase()) {
            Some(ref flag) if flag == "EX" => {
                ttl_ms = parse_positive_ttl_ms(cmd, i + 1, false)?;
                i += 2;
            }
            Some(ref flag) if flag == "PX" => {
                ttl_ms = parse_positive_ttl_ms(cmd, i + 1, true)?;
                i += 2;
            }
            Some(ref flag) if flag == "NX" => {
                nx = true;
                i += 1;
            }
            Some(ref flag) if flag == "XX" => {
                xx = true;
                i += 1;
            }
            _ => {
                return Err(RespValue::err(format!(
                    "ERR syntax error at '{}'",
                    cmd.arg_str(i).unwrap_or("?")
                )));
            }
        }
    }
    if nx && xx {
        return Err(RespValue::err("ERR syntax error: NX and XX are exclusive"));
    }
    Ok(SetOptions { ttl_ms, nx, xx })
}

pub(in crate::control::server::resp) async fn handle_set(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    if cmd.argc() < 2 {
        return RespValue::err("ERR wrong number of arguments for 'set' command");
    }

    let key = cmd.args[0].clone();
    let value = cmd.args[1].clone();

    let SetOptions { ttl_ms, nx, xx } = match parse_set_options(cmd) {
        Ok(opts) => opts,
        Err(err) => return err,
    };

    let surrogate = match resp_kv_surrogate(state, session, &key).await {
        Ok(s) => s,
        Err(e) => return e,
    };
    let plan = set_plan(session, key, value, ttl_ms, surrogate, (nx, xx));
    let conditional = nx || xx;

    // A rejected write surfaces as the error it is, never as `OK`.
    match dispatch_kv_write(state, session, plan)
        .await
        .and_then(payload_or_typed_error)
    {
        Ok(payload) if conditional => match payload_field_i64(&payload, "affected") {
            Some(n) if n > 0 => RespValue::ok(),
            Some(_) => RespValue::nil(),
            None => RespValue::err("ERR conditional SET reply carries no affected count"),
        },
        Ok(_) => RespValue::ok(),
        Err(e) => RespValue::from_error(&e),
    }
}

/// The write one `SET` sends. `NX` and `XX` each decide against the stored
/// key inside the single write, so concurrent callers never both pass.
// Binding the surrogate before the conditional write costs one binding per
// attempted key, as an SQL `ON CONFLICT DO NOTHING` does.
fn set_plan(
    session: &RespSession,
    key: Vec<u8>,
    value: Vec<u8>,
    ttl_ms: u64,
    surrogate: nodedb_types::Surrogate,
    (nx, xx): (bool, bool),
) -> PhysicalPlan {
    let collection = QualifiedCollection::new(DatabaseId::DEFAULT, &session.collection);
    // Resolved from the catalog before the write is journaled.
    let declared_columns = nodedb_physical::physical_plan::KvDeclaredColumns::pending();
    if nx {
        return PhysicalPlan::Kv(KvOp::InsertIfAbsent {
            collection,
            declared_columns,
            key,
            value,
            ttl_ms,
            surrogate,
            returning: None,
            rls_filters: Vec::new(),
        });
    }
    if xx {
        return PhysicalPlan::Kv(KvOp::BatchPut {
            collection,
            declared_columns,
            entries: vec![(key, value)],
            entry_ttls_ms: vec![ttl_ms],
            intent: nodedb_physical::physical_plan::KvBatchIntent::UpdateIfPresent,
            surrogates: vec![surrogate],
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
        });
    }
    PhysicalPlan::Kv(KvOp::Put {
        collection,
        declared_columns,
        key,
        value,
        ttl_ms,
        surrogate,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    })
}

pub(in crate::control::server::resp) async fn handle_del(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    if cmd.argc() < 1 {
        return RespValue::err("ERR wrong number of arguments for 'del' command");
    }

    let keys: Vec<Vec<u8>> = cmd.args.clone();
    let plan = PhysicalPlan::Kv(KvOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, &session.collection),
        keys,
        // Filled by the RLS injection pass `dispatch_kv_write` runs.
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        // RESP has no RETURNING clause.
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });

    // A rejected delete surfaces as the error it is, never as `0` deleted.
    match dispatch_kv_write(state, session, plan)
        .await
        .and_then(payload_or_typed_error)
    {
        Ok(payload) => {
            let count = payload_field_i64(&payload, "deleted").unwrap_or(0);
            RespValue::integer(count)
        }
        Err(e) => RespValue::from_error(&e),
    }
}

pub(in crate::control::server::resp) async fn handle_exists(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    if cmd.argc() < 1 {
        return RespValue::err("ERR wrong number of arguments for 'exists' command");
    }

    let mut count = 0i64;
    for key in &cmd.args {
        let plan = PhysicalPlan::Kv(KvOp::Get {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, &session.collection),
            key: key.clone(),
            rls_filters: Vec::new(),
            surrogate_ceiling: None,
            system_time: nodedb_types::SystemTimeScope::Current,
        });
        match dispatch_kv(state, session, plan).await {
            Ok(resp) if resp.status == Status::Ok && !resp.payload.is_empty() => count += 1,
            Ok(_) => {}
            // A policy refusal is not an absent key: reporting it as one will
            // let EXISTS answer a question the caller is not allowed to ask.
            Err(e) => return RespValue::from_error(&e),
        }
    }

    RespValue::integer(count)
}

/// GETSET key value — atomically set new value and return old.
pub(in crate::control::server::resp) async fn handle_getset(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    if cmd.argc() < 2 {
        return RespValue::err("ERR wrong number of arguments for 'getset' command");
    }

    let key = cmd.args[0].clone();
    let new_value = cmd.args[1].clone();

    // Resolved once for this command: GETSET returns the row's PREVIOUS stored
    // value, which carries exactly the disclosure a GET of it does.
    let redaction = match resp_redaction(state, session) {
        Ok(redaction) => redaction,
        Err(e) => return RespValue::from_error(&e),
    };

    let surrogate = match resp_kv_surrogate(state, session, &key).await {
        Ok(s) => s,
        Err(e) => return e,
    };
    let plan = PhysicalPlan::Kv(KvOp::GetSet {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, &session.collection),
        // Resolved from the catalog before the write is journaled.
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::pending(),
        key,
        new_value,
        surrogate,
        // Both filled by the RLS injection pass `dispatch_kv_write` runs: the
        // read half gates the old value this returns, the write half the value
        // it stores.
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });

    // A rejected write surfaces as the error it is, never as `nil`.
    match dispatch_kv_write(state, session, plan)
        .await
        .and_then(payload_or_typed_error)
    {
        Ok(payload) => {
            if let Some(serde_json::Value::String(b64)) = payload_json(&payload).get("old_value")
                && let Ok(mut data) =
                    base64::Engine::decode(&base64::engine::general_purpose::STANDARD, b64)
            {
                // `old_value` is the stored bytes, base64-framed for transport
                // only — redaction applies to the bytes inside the frame. An
                // already-empty previous value still answers as it always did;
                // only a value a rule emptied degrades to nil.
                let was_empty = data.is_empty();
                redact_stored_value_bytes(redaction.as_ref(), &state.redaction, &mut data);
                if was_empty || !data.is_empty() {
                    return RespValue::bulk(data);
                }
            }
            RespValue::nil()
        }
        Err(e) => RespValue::from_error(&e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::wal::WalManager;

    fn make_cmd(parts: &[&str]) -> RespCommand {
        let arr = RespValue::array(parts.iter().map(|s| RespValue::bulk_str(s)).collect());
        RespCommand::parse(&arr).expect("valid RESP command")
    }

    #[test]
    fn parse_set_options_validates_ex_and_px_ttl() {
        let ex_cmd = make_cmd(&["SET", "k", "v", "EX", "60", "NX"]);
        let ex_opts = parse_set_options(&ex_cmd).expect("valid EX");
        assert_eq!(ex_opts.ttl_ms, 60_000);
        assert!(ex_opts.nx);
        assert!(!ex_opts.xx);

        let px_cmd = make_cmd(&["SET", "k", "v", "px", "250", "xx"]);
        let px_opts = parse_set_options(&px_cmd).expect("valid PX");
        assert_eq!(px_opts.ttl_ms, 250);
        assert!(!px_opts.nx);
        assert!(px_opts.xx);

        let max_valid_secs = (u64::MAX / 1000).to_string();
        let max_cmd = make_cmd(&["SET", "k", "v", "EX", &max_valid_secs]);
        assert_eq!(
            parse_set_options(&max_cmd).expect("boundary EX").ttl_ms,
            (u64::MAX / 1000) * 1000
        );

        let overflow_secs = (u64::MAX / 1000 + 1).to_string();
        for parts in [
            vec!["SET", "k", "v", "EX", "0"],
            vec!["SET", "k", "v", "EX", "-1"],
            vec!["SET", "k", "v", "PX", "0"],
            vec!["SET", "k", "v", "PX", "-100"],
            vec!["SET", "k", "v", "EX", &overflow_secs],
            vec!["SET", "k", "v", "EX", &i64::MAX.to_string()],
            vec!["SET", "k", "v", "EX", "abc"],
            vec!["SET", "k", "v", "EX"],
        ] {
            let cmd = make_cmd(&parts);
            assert!(
                matches!(parse_set_options(&cmd), Err(RespValue::Error(_))),
                "expected error for {:?}",
                parts
            );
        }
    }

    #[test]
    fn parse_set_options_refuses_nx_with_xx() {
        for parts in [["SET", "k", "v", "NX", "XX"], ["SET", "k", "v", "xx", "nx"]] {
            let cmd = make_cmd(&parts);
            assert!(
                matches!(parse_set_options(&cmd), Err(RespValue::Error(_))),
                "expected syntax error for {:?}",
                parts
            );
        }
    }

    #[test]
    fn set_plan_selects_the_write_by_condition() {
        use nodedb_physical::physical_plan::KvBatchIntent;
        let session = RespSession::default();
        let plan = |cond| {
            set_plan(
                &session,
                b"k".to_vec(),
                b"v".to_vec(),
                0,
                nodedb_types::Surrogate::new(1),
                cond,
            )
        };
        assert!(matches!(
            plan((true, false)),
            PhysicalPlan::Kv(KvOp::InsertIfAbsent { .. })
        ));
        assert!(matches!(
            plan((false, true)),
            PhysicalPlan::Kv(KvOp::BatchPut {
                intent: KvBatchIntent::UpdateIfPresent,
                ..
            })
        ));
        assert!(matches!(
            plan((false, false)),
            PhysicalPlan::Kv(KvOp::Put { .. })
        ));
    }

    #[tokio::test]
    async fn handle_set_returns_error_on_invalid_or_overflowing_ttl() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = std::sync::Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 16);
        let state = SharedState::new(dispatcher, wal).expect("shared state");
        let session = RespSession::default();

        for parts in [
            ["SET", "k", "v", "EX", "0"],
            ["SET", "k", "v", "EX", "-5"],
            ["SET", "k", "v", "PX", "0"],
            ["SET", "k", "v", "PX", "-1"],
            ["SET", "k", "v", "EX", "9223372036854775807"],
        ] {
            let cmd = make_cmd(&parts);
            let resp = handle_set(&cmd, &session, &state).await;
            assert!(
                matches!(resp, RespValue::Error(_)),
                "expected RESP error for {:?}",
                parts
            );
        }
    }
}
