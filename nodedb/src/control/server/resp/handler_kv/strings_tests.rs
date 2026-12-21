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
