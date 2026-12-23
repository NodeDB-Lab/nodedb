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

#[tokio::test]
async fn select_validates_kv_collection_existence_and_engine() {
    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::identity::{
        AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
    };
    use nodedb_types::{ColumnDef, ColumnType, StrictSchema};

    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let tenant = nodedb_types::TenantId::from(1u64);
    let mut session = RespSession {
        tenant_id: tenant,
        collection: "initial_kv".into(),
        identity: Some(AuthenticatedIdentity::new_regular(
            1,
            "resp-user",
            tenant,
            AuthMethod::Trust,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::All,
        )),
        ..RespSession::default()
    };

    let kv_schema = StrictSchema::new(vec![
        ColumnDef::required("key", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("value", ColumnType::String),
    ])
    .expect("valid kv schema");
    let mut kv_coll = StoredCollection::stamped_for_test(tenant.as_u64(), "sessions", "owner");
    kv_coll.collection_type = CollectionType::kv(kv_schema.clone());
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &kv_coll)
        .expect("store kv");

    let doc_coll = StoredCollection::stamped_for_test(tenant.as_u64(), "orders", "owner");
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &doc_coll)
        .expect("store doc");

    let mut dropped_kv = StoredCollection::stamped_for_test(tenant.as_u64(), "old_kv", "owner");
    dropped_kv.collection_type = CollectionType::kv(kv_schema);
    dropped_kv.is_active = false;
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &dropped_kv)
        .expect("store dropped kv");

    // Unknown collection fails and leaves session.collection unchanged.
    let resp = execute(&make_cmd(&["SELECT", "sesions"]), &mut session, &state).await;
    assert!(matches!(resp, RespValue::Error(_)));
    assert_eq!(session.collection, "initial_kv");

    // Non-KV collection fails and leaves session.collection unchanged.
    let resp = execute(&make_cmd(&["SELECT", "orders"]), &mut session, &state).await;
    assert!(matches!(resp, RespValue::Error(_)));
    assert_eq!(session.collection, "initial_kv");

    // Soft-dropped KV collection fails and leaves session.collection unchanged.
    let resp = execute(&make_cmd(&["SELECT", "old_kv"]), &mut session, &state).await;
    assert!(matches!(resp, RespValue::Error(_)));
    assert_eq!(session.collection, "initial_kv");

    // Valid active KV collection succeeds and updates session.collection.
    let resp = execute(&make_cmd(&["SELECT", "sessions"]), &mut session, &state).await;
    assert!(matches!(&resp, RespValue::SimpleString(s) if s == "OK"));
    assert_eq!(session.collection, "sessions");

    // Implicit unregistered "default" remains selectable.
    let resp = execute(&make_cmd(&["SELECT", "default"]), &mut session, &state).await;
    assert!(matches!(&resp, RespValue::SimpleString(s) if s == "OK"));
    assert_eq!(session.collection, "default");
}
