// SPDX-License-Identifier: BUSL-1.1

//! RESP command handlers: translate Redis commands into KvOp dispatches.

use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::control::state::SharedState;
use nodedb_physical::physical_plan::KvOp;
use nodedb_types::{DatabaseId, QualifiedCollection};

use super::codec::RespValue;
use super::command::RespCommand;
// Re-export for sub-handlers that import via `super::handler::dispatch_kv` etc.
pub(super) use super::gateway_dispatch::{dispatch_kv, dispatch_kv_write};
use super::payload::{payload_field_i64, scan_row_count};
use super::session::RespSession;

/// Execute a RESP command and return the response.
pub async fn execute(
    cmd: &RespCommand,
    session: &mut RespSession,
    state: &SharedState,
) -> RespValue {
    match cmd.name.as_str() {
        "PING" => handle_ping(cmd),
        "ECHO" => handle_echo(cmd),
        "SELECT" => handle_select(cmd, session),
        "DBSIZE" => handle_dbsize(session, state).await,
        "GET" => super::handler_kv::handle_get(cmd, session, state).await,
        "SET" => super::handler_kv::handle_set(cmd, session, state).await,
        "DEL" => super::handler_kv::handle_del(cmd, session, state).await,
        "EXISTS" => super::handler_kv::handle_exists(cmd, session, state).await,
        "MGET" => super::handler_kv::handle_mget(cmd, session, state).await,
        "MSET" => super::handler_kv::handle_mset(cmd, session, state).await,
        "INCR" => super::handler_kv::handle_incr(cmd, session, state, 1).await,
        "DECR" => super::handler_kv::handle_incr(cmd, session, state, -1).await,
        "INCRBY" => super::handler_kv::handle_incrby(cmd, session, state).await,
        "DECRBY" => super::handler_kv::handle_decrby(cmd, session, state).await,
        "INCRBYFLOAT" => super::handler_kv::handle_incrbyfloat(cmd, session, state).await,
        "GETSET" => super::handler_kv::handle_getset(cmd, session, state).await,
        "ZADD" => super::handler_sorted::handle_zadd(cmd, session, state).await,
        "ZREM" => super::handler_sorted::handle_zrem(cmd, session, state).await,
        "ZRANK" => super::handler_sorted::handle_zrank(cmd, session, state).await,
        "ZRANGE" => super::handler_sorted::handle_zrange(cmd, session, state).await,
        "ZCARD" => super::handler_sorted::handle_zcard(session, state).await,
        "ZSCORE" => super::handler_sorted::handle_zscore(cmd, session, state).await,
        "EXPIRE" => handle_expire(cmd, session, state, false).await,
        "PEXPIRE" => handle_expire(cmd, session, state, true).await,
        "TTL" => handle_ttl(cmd, session, state, false).await,
        "PTTL" => handle_ttl(cmd, session, state, true).await,
        "PERSIST" => handle_persist(cmd, session, state).await,
        "SCAN" => super::handler_scan::handle_scan(cmd, session, state).await,
        "KEYS" => super::handler_scan::handle_keys(cmd, session, state).await,
        "HGET" => super::handler_hash::handle_hget(cmd, session, state).await,
        "HMGET" => super::handler_hash::handle_hmget(cmd, session, state).await,
        "HSET" => super::handler_hash::handle_hset(cmd, session, state).await,
        "FLUSHDB" => super::handler_hash::handle_flushdb(session, state).await,
        "AUTH" => super::handler_auth::handle_auth(cmd, session, state).await,
        "PUBLISH" => super::handler_pubsub::handle_publish(cmd, session, state).await,
        "INFO" => handle_info(cmd, session, state).await,
        "COMMAND" => RespValue::ok(), // Stub: redis-cli sends COMMAND on connect.
        "QUIT" => RespValue::ok(),
        _ => RespValue::err(format!("ERR unknown command '{}'", cmd.name)),
    }
}

// ---------------------------------------------------------------------------
// Simple commands
// ---------------------------------------------------------------------------

fn handle_ping(cmd: &RespCommand) -> RespValue {
    match cmd.arg(0) {
        Some(msg) => RespValue::bulk(msg.to_vec()),
        None => RespValue::SimpleString("PONG".into()),
    }
}

fn handle_echo(cmd: &RespCommand) -> RespValue {
    match cmd.arg(0) {
        Some(msg) => RespValue::bulk(msg.to_vec()),
        None => RespValue::err("ERR wrong number of arguments for 'echo' command"),
    }
}

fn handle_select(cmd: &RespCommand, session: &mut RespSession) -> RespValue {
    match cmd.arg_str(0) {
        Some(name) if is_internal_collection(name) => {
            RespValue::err("NOPERM the internal catalog collection cannot be selected")
        }
        // A RESP session runs in the default database. A name that carries
        // a database qualifier names no collection it can select.
        Some(name) => match QualifiedCollection::from_request(DatabaseId::DEFAULT, name) {
            Ok(qualified) => {
                session.collection = qualified.as_str().to_string();
                RespValue::ok()
            }
            Err(e) => RespValue::err(format!("ERR invalid collection name: {e}")),
        },
        None => RespValue::err("ERR wrong number of arguments for 'select' command"),
    }
}

/// Whether `name` addresses server-internal catalog storage.
///
/// Authorization refuses these collections at dispatch, but SELECT is where the
/// client names one, and refusing it there both reports the mistake at its
/// source and keeps the session from carrying an internal collection in its
/// state at all.
fn is_internal_collection(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    name == "_system" || name.starts_with("_system.")
}

// ---------------------------------------------------------------------------
// TTL commands
// ---------------------------------------------------------------------------

/// Parse a positive integer TTL at `cmd` argument `index` into milliseconds.
///
/// Rejects non-integers, values `<= 0`, and millisecond conversion overflow.
pub(super) fn parse_positive_ttl_ms(
    cmd: &RespCommand,
    index: usize,
    is_ms: bool,
) -> Result<u64, RespValue> {
    let ttl_ms = cmd
        .arg_i64(index)
        .filter(|&v| v > 0)
        .and_then(|v| u64::try_from(v).ok())
        .and_then(|v| if is_ms { Some(v) } else { v.checked_mul(1000) });
    ttl_ms.ok_or_else(|| RespValue::err("ERR value is not an integer or out of range"))
}

async fn handle_expire(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
    is_pexpire: bool,
) -> RespValue {
    if cmd.argc() < 2 {
        let name = if is_pexpire { "pexpire" } else { "expire" };
        return RespValue::err(format!(
            "ERR wrong number of arguments for '{name}' command"
        ));
    }

    let key = cmd.args[0].clone();
    let ttl_ms = match parse_positive_ttl_ms(cmd, 1, is_pexpire) {
        Ok(ms) => ms,
        Err(err) => return err,
    };

    let plan = PhysicalPlan::Kv(KvOp::Expire {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, &session.collection),
        key,
        ttl_ms,
        // Filled by the RLS injection pass `dispatch_kv_write` runs.
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });

    match dispatch_kv_write(state, session, plan).await {
        Ok(resp) if resp.status == Status::Ok => RespValue::integer(1),
        Ok(_) => RespValue::integer(0),
        Err(e) => RespValue::from_error(&e),
    }
}

async fn handle_ttl(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
    is_pttl: bool,
) -> RespValue {
    let Some(key) = cmd.arg(0) else {
        let name = if is_pttl { "pttl" } else { "ttl" };
        return RespValue::err(format!(
            "ERR wrong number of arguments for '{name}' command"
        ));
    };

    let plan = PhysicalPlan::Kv(KvOp::GetTtl {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, &session.collection),
        key: key.to_vec(),
    });

    match dispatch_kv(state, session, plan).await {
        Ok(resp) if resp.status == Status::Ok => {
            let ttl_ms = payload_field_i64(&resp.payload, "ttl_ms").unwrap_or(-2);
            if ttl_ms < 0 {
                // -1 (no TTL) or -2 (not found) — same for both TTL and PTTL.
                RespValue::integer(ttl_ms)
            } else if is_pttl {
                RespValue::integer(ttl_ms)
            } else {
                // TTL returns seconds, round up to avoid reporting 0 for sub-second TTLs.
                let secs = (ttl_ms / 1000) + i64::from(ttl_ms % 1000 != 0);
                RespValue::integer(secs)
            }
        }
        Ok(_) => RespValue::integer(-2),
        Err(e) => RespValue::from_error(&e),
    }
}

async fn handle_persist(
    cmd: &RespCommand,
    session: &RespSession,
    state: &SharedState,
) -> RespValue {
    let Some(key) = cmd.arg(0) else {
        return RespValue::err("ERR wrong number of arguments for 'persist' command");
    };

    let plan = PhysicalPlan::Kv(KvOp::Persist {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, &session.collection),
        key: key.to_vec(),
        // Filled by the RLS injection pass `dispatch_kv_write` runs.
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });

    match dispatch_kv_write(state, session, plan).await {
        Ok(resp) if resp.status == Status::Ok => RespValue::integer(1),
        Ok(_) => RespValue::integer(0),
        Err(e) => RespValue::from_error(&e),
    }
}

// ---------------------------------------------------------------------------
// Info / stats
// ---------------------------------------------------------------------------

async fn handle_dbsize(session: &RespSession, state: &SharedState) -> RespValue {
    let plan = PhysicalPlan::Kv(KvOp::Scan {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, &session.collection),
        cursor: Vec::new(),
        count: usize::MAX,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: vec!["key".to_string()],
        computed_columns: Vec::new(),
        match_pattern: None,
        sort_keys: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        sync_envelopes: false,
    });

    match dispatch_kv(state, session, plan).await {
        Ok(resp) if resp.status == Status::Ok => match scan_row_count(&resp.payload) {
            Some(count) => RespValue::integer(count as i64),
            None => {
                tracing::warn!("RESP DBSIZE: failed to decode KV scan payload");
                RespValue::err("ERR dbsize result could not be decoded")
            }
        },
        Ok(_) => RespValue::integer(0),
        Err(e) => RespValue::from_error(&e),
    }
}

async fn handle_info(_cmd: &RespCommand, session: &RespSession, _state: &SharedState) -> RespValue {
    let info = format!(
        "# Server\r\nnodedb_version:{}\r\n\r\n# Keyspace\r\ndb:{}\r\n",
        crate::version::VERSION,
        session.collection
    );
    RespValue::bulk(info.into_bytes())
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
    fn parse_positive_ttl_ms_rejects_non_positive_and_overflow() {
        let valid_sec = make_cmd(&["EXPIRE", "k", "12"]);
        assert_eq!(parse_positive_ttl_ms(&valid_sec, 1, false), Ok(12_000));

        let max_valid_secs = (u64::MAX / 1000).to_string();
        let boundary = make_cmd(&["EXPIRE", "k", &max_valid_secs]);
        assert_eq!(
            parse_positive_ttl_ms(&boundary, 1, false),
            Ok((u64::MAX / 1000) * 1000)
        );

        let valid_ms = make_cmd(&["PEXPIRE", "k", &i64::MAX.to_string()]);
        assert_eq!(
            parse_positive_ttl_ms(&valid_ms, 1, true),
            Ok(i64::MAX as u64)
        );

        let overflow_secs = (u64::MAX / 1000 + 1).to_string();
        for (arg, is_ms) in [
            ("0", false),
            ("0", true),
            ("-1", false),
            ("-50", true),
            (&i64::MIN.to_string(), true),
            (&overflow_secs, false),
            (&i64::MAX.to_string(), false),
            ("notanint", false),
        ] {
            let cmd = make_cmd(&["EXPIRE", "k", arg]);
            assert!(
                matches!(
                    parse_positive_ttl_ms(&cmd, 1, is_ms),
                    Err(RespValue::Error(_))
                ),
                "expected error for arg={arg} is_ms={is_ms}"
            );
        }
    }

    #[tokio::test]
    async fn execute_expire_returns_error_for_invalid_and_overflowing_ttls() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = std::sync::Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 16);
        let state = SharedState::new(dispatcher, wal).expect("shared state");
        let mut session = RespSession::default();

        for parts in [
            ["EXPIRE", "k", "0"],
            ["EXPIRE", "k", "-5"],
            ["EXPIRE", "k", "9223372036854775807"],
            ["PEXPIRE", "k", "0"],
            ["PEXPIRE", "k", "-1"],
            ["PEXPIRE", "k", "abc"],
        ] {
            let cmd = make_cmd(&parts);
            let resp = execute(&cmd, &mut session, &state).await;
            assert!(
                matches!(resp, RespValue::Error(_)),
                "expected RESP error for {:?}",
                parts
            );
        }
    }
}
