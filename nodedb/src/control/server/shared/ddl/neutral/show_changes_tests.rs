// SPDX-License-Identifier: BUSL-1.1

//! Unit tests for protocol-neutral `SHOW CHANGES FOR <collection>`.

use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::change_stream::{ChangeEvent, ChangeOperation};
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};
use crate::control::security::rls::{PolicyType, RlsPolicy};
use crate::types::{Lsn, TenantId};
use crate::wal::WalManager;
use nodedb_types::RowIdentity;

#[test]
fn since_value_unquotes_a_literal_and_keeps_its_spaces() {
    assert_eq!(
        since_value("'2026-01-01T00:00:00Z' LIMIT 5").expect("quoted ISO"),
        "2026-01-01T00:00:00Z"
    );
    assert_eq!(
        since_value("'2026-01-01 00:00:00' LIMIT 5").expect("quoted space"),
        "2026-01-01 00:00:00"
    );
    assert_eq!(since_value("'it''s'").expect("escaped quote"), "it's");
}

#[test]
fn since_value_reads_a_bare_word_without_its_semicolon() {
    assert_eq!(since_value("0;").expect("bare zero"), "0");
    assert_eq!(
        since_value("1700000000000 LIMIT 5").expect("bare epoch"),
        "1700000000000"
    );
    assert_eq!(since_value("").expect("empty"), "0");
}

#[test]
fn since_value_rejects_unterminated_quoted_literal() {
    for input in ["'2026-01-01T00:00:00Z", "'", "'it''s"] {
        let err = since_value(input).expect_err("unterminated quote must fail");
        assert_eq!(err.sqlstate, "42601", "input={input}");
    }
}

#[test]
fn a_quoted_iso_since_parses_like_the_bare_one() {
    let quoted = since_value("'2026-01-01T00:00:00Z'").expect("quoted ISO");
    assert_eq!(
        crate::control::server::shared::ddl::sql_parse::parse_since_timestamp(&quoted).unwrap(),
        crate::control::server::shared::ddl::sql_parse::parse_since_timestamp(
            "2026-01-01T00:00:00Z"
        )
        .unwrap()
    );
}

fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("show-changes.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    (dir, state)
}

/// An insert into `orders` by `tenant` at `lsn`.
fn order_event(lsn: u64, tenant: u64, document: &str) -> ChangeEvent {
    ChangeEvent {
        lsn: Lsn::new(lsn),
        tenant_id: TenantId::new(tenant),
        collection: "orders".into(),
        document_id: RowIdentity::from_user_key(document),
        operation: ChangeOperation::Insert,
        timestamp_ms: 1,
        after: None,
    }
}

fn identity(tenant_id: TenantId, roles: Vec<Role>) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        42,
        "show-changes-reader",
        tenant_id,
        AuthMethod::Trust,
        roles,
        None,
        AuthenticatedIdentity::default_database_set(false),
    )
}

#[tokio::test]
async fn show_changes_denies_custom_role_without_collection_read_grant() {
    let (_dir, state) = test_state();
    state.change_stream.settle_entry(
        1,
        1,
        DatabaseId::DEFAULT,
        vec![order_event(1, 1, "hidden-order")],
    );
    let identity = identity(TenantId::new(1), vec![Role::Custom("auditor".into())]);

    let error = show_changes(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "SHOW CHANGES FOR orders SINCE 0",
    )
    .await
    .expect_err("custom role without a READ grant must be denied");

    assert_eq!(error.sqlstate, "42501");
}

#[tokio::test]
async fn show_changes_isolates_events_by_selected_database() {
    let (_dir, state) = test_state();
    let second_database = DatabaseId::new(9);
    for (index, database_id, document_id) in [
        (1, DatabaseId::DEFAULT, "default-database-order"),
        (2, second_database, "second-database-order"),
    ] {
        state.change_stream.settle_entry(
            1,
            index,
            database_id,
            vec![order_event(index, 1, document_id)],
        );
    }
    let mut identity = identity(TenantId::new(1), vec![Role::ReadOnly]);
    identity.accessible_databases =
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT, second_database]);

    for (database_id, expected_document_id) in [
        (DatabaseId::DEFAULT, "default-database-order"),
        (second_database, "second-database-order"),
    ] {
        let mut results = show_changes(
            &state,
            &identity,
            database_id,
            "SHOW CHANGES FOR orders SINCE 0",
        )
        .await
        .expect("readonly tenant identity may read changes from its selected database");
        let DdlResult::Rows(rows) = results.pop().expect("one rows result") else {
            panic!("SHOW CHANGES must return rows");
        };
        assert_eq!(
            rows.rows
                .iter()
                .map(|row| {
                    row.get("document_id")
                        .and_then(nodedb_types::Value::as_str)
                        .expect("document id column")
                })
                .collect::<Vec<_>>(),
            vec![expected_document_id],
            "SHOW CHANGES must return events only from the selected database"
        );
    }
}

#[tokio::test]
async fn show_changes_returns_only_callers_tenant_events_from_shared_ring_buffer() {
    let (_dir, state) = test_state();
    state.change_stream.settle_entry(
        1,
        1,
        DatabaseId::DEFAULT,
        vec![order_event(1, 1, "tenant-1-order")],
    );
    state.change_stream.settle_entry(
        1,
        2,
        DatabaseId::DEFAULT,
        vec![order_event(2, 2, "tenant-2-order")],
    );
    let identity = identity(TenantId::new(1), vec![Role::ReadOnly]);

    let mut results = show_changes(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "SHOW CHANGES FOR orders SINCE 0",
    )
    .await
    .expect("readonly tenant identity may read changes");
    let DdlResult::Rows(rows) = results.pop().expect("one rows result") else {
        panic!("SHOW CHANGES must return rows");
    };
    let document_ids: Vec<_> = rows
        .rows
        .iter()
        .map(|row| {
            row.get("document_id")
                .and_then(nodedb_types::Value::as_str)
                .expect("document id column")
        })
        .collect();

    assert!(document_ids.contains(&"tenant-1-order"));
    assert!(!document_ids.contains(&"tenant-2-order"));
}

#[tokio::test]
async fn show_changes_accepts_quoted_iso_since_and_limit() {
    let (_dir, state) = test_state();
    let cutoff_ms = crate::control::server::shared::ddl::sql_parse::parse_since_timestamp(
        "2026-01-01T00:00:00Z",
    )
    .expect("ISO timestamp");
    for (lsn, ts, doc) in [
        (1, cutoff_ms - 1000, "before-cutoff"),
        (2, cutoff_ms + 1000, "after-cutoff-1"),
        (3, cutoff_ms + 2000, "after-cutoff-2"),
    ] {
        let mut ev = order_event(lsn, 1, doc);
        ev.timestamp_ms = ts;
        state
            .change_stream
            .settle_entry(1, lsn, DatabaseId::DEFAULT, vec![ev]);
    }
    let identity = identity(TenantId::new(1), vec![Role::ReadOnly]);

    let mut results = show_changes(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "SHOW CHANGES FOR orders SINCE '2026-01-01T00:00:00Z' LIMIT 1",
    )
    .await
    .expect("quoted ISO SINCE with LIMIT must succeed");
    let DdlResult::Rows(rows) = results.pop().expect("one rows result") else {
        panic!("SHOW CHANGES must return rows");
    };
    let document_ids: Vec<_> = rows
        .rows
        .iter()
        .map(|row| {
            row.get("document_id")
                .and_then(nodedb_types::Value::as_str)
                .expect("document id column")
        })
        .collect();
    assert_eq!(document_ids, vec!["after-cutoff-1"]);
}

#[tokio::test]
async fn show_changes_rejects_unterminated_since_quote() {
    let (_dir, state) = test_state();
    let identity = identity(TenantId::new(1), vec![Role::ReadOnly]);

    let error = show_changes(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "SHOW CHANGES FOR orders SINCE '2026-01-01T00:00:00Z",
    )
    .await
    .expect_err("unterminated single-quoted SINCE must fail");
    assert_eq!(error.sqlstate, "42601");
}

#[tokio::test]
async fn show_changes_refuses_read_rls_policy_and_redacted_primary_key() {
    let (_dir, state) = test_state();
    state.change_stream.settle_entry(
        1,
        1,
        DatabaseId::DEFAULT,
        vec![order_event(1, 1, "policed-order")],
    );
    let reader = identity(TenantId::new(1), vec![Role::ReadOnly]);

    state
        .rls
        .create_policy(RlsPolicy {
            name: "orders_read_guard".into(),
            collection: "orders".into(),
            display_collection: "orders".into(),
            tenant_id: 1,
            policy_type: PolicyType::Read,
            compiled_predicate: Some(RlsPredicate::Compare {
                field: "owner".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("username".into()),
            }),
            mode: Default::default(),
            on_deny: Default::default(),
            enabled: true,
            created_by: "admin".into(),
            created_at: 0,
        })
        .expect("create read policy");

    let rls_err = show_changes(
        &state,
        &reader,
        DatabaseId::DEFAULT,
        "SHOW CHANGES FOR orders SINCE 0",
    )
    .await
    .expect_err("SHOW CHANGES over read RLS policy must refuse");
    assert_eq!(rls_err.sqlstate, "0A000");

    state.rls.drop_policy(1, "orders", "orders_read_guard");
    state.redaction.create_policy(RedactionPolicy {
        name: "mask_orders_pk".into(),
        tenant_id: 1,
        collection: "orders".into(),
        display_collection: "orders".into(),
        for_role: "readonly".into(),
        rules: vec![RedactionRule {
            field: "id".into(),
            mode: RedactionMode::Mask("***".into()),
        }],
    });

    let pk_err = show_changes(
        &state,
        &reader,
        DatabaseId::DEFAULT,
        "SHOW CHANGES FOR orders SINCE 0",
    )
    .await
    .expect_err("SHOW CHANGES with redacted PK must refuse");
    assert_eq!(pk_err.sqlstate, "0A000");
}
