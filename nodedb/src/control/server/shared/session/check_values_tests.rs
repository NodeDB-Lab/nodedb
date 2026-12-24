// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::{DocumentOp, KvDeclaredColumns, KvOp, MetaOp};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate};

use super::super::conn_scope::scoped_system_txn;
use super::super::deadline;
use super::*;
use crate::control::security::identity::{AuthMethod, DatabaseSet};
use crate::types::VShardId;

const SUBQUERY: &str = "SELECT q FROM allowed";

fn session() -> (SessionStore, SessionId) {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:6100".parse().expect("address");
    store.ensure_session(addr);
    let id = SessionId::from(addr);
    begin(&store, id, 7);
    (store, id)
}

fn begin(store: &SessionStore, id: SessionId, ordinal: i64) {
    store.begin(id).expect("begin");
    let cut = TxnSnapshotCut {
        ordinal,
        cut_marker: 0,
    };
    assert_eq!(store.install_tx_snapshot(id, cut, None), Some(cut));
}

fn reader(user_id: u64) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        user_id,
        format!("user{user_id}"),
        TenantId::new(1),
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    )
}

fn collection(name: &str) -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, name)
}

fn read_of(name: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::EstimateCount {
        collection: collection(name),
        field: "q".into(),
    })
}

fn truncate(name: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::Truncate {
        collection: collection(name),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    })
}

fn write(store: &SessionStore, id: SessionId, plan: PhysicalPlan) {
    assert!(store.buffer_write(
        id,
        PhysicalTask {
            tenant_id: TenantId::new(1),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(1),
            plan,
            post_set_op: PostSetOp::None,
            txn_id: None,
        }
    ));
}

fn key(store: &SessionStore, id: SessionId, user_id: u64, schema_version: u64) -> CheckValuesKey {
    store
        .check_values_key(
            id,
            schema_version,
            &reader(user_id),
            DatabaseId::DEFAULT,
            SUBQUERY,
        )
        .expect("a transaction with a snapshot")
}

fn keep(store: &SessionStore, id: SessionId, source: &PhysicalPlan) {
    let mut sources = CheckSources::none_read();
    sources.add(source);
    let values: Arc<[Value]> = vec![Value::Integer(5)].into();
    store.keep_check_values(id, key(store, id, 1, 1), sources, values);
}

fn kept(store: &SessionStore, id: SessionId) -> bool {
    store
        .kept_check_values(id, &key(store, id, 1, 1))
        .is_some_and(|values| *values == [Value::Integer(5)])
}

/// Mutation that turns it red: clear the values on every buffered write. Each
/// row of the statement then runs the subquery again.
#[test]
fn a_write_to_another_collection_keeps_the_values() {
    let (store, id) = session();
    keep(&store, id, &read_of("allowed"));
    write(&store, id, truncate("orders"));
    assert!(kept(&store, id));
}

/// Mutation that turns it red: drop the `forget_written` call of
/// `buffer_write`. A `CHECK` on its own collection then misses the rows staged
/// ahead of the judged one.
#[test]
fn a_write_to_a_source_drops_the_values() {
    let (store, id) = session();
    keep(&store, id, &read_of("allowed"));
    write(&store, id, truncate("allowed"));
    assert!(!kept(&store, id));
}

/// A moved item leaves its source collection and enters the other one.
#[test]
fn both_sides_of_a_transfer_drop_the_values() {
    for source in ["bag", "chest"] {
        let (store, id) = session();
        keep(&store, id, &read_of(source));
        write(
            &store,
            id,
            PhysicalPlan::Kv(KvOp::TransferItem {
                source_collection: collection("bag"),
                dest_collection: collection("chest"),
                declared_columns: KvDeclaredColumns::none(),
                item_key: b"sword".to_vec(),
                dest_key: b"sword".to_vec(),
                surrogate: Surrogate::new(1),
                source_rls_write_check: RlsWriteCheck::NoPolicyApplies,
                dest_rls_write_check: RlsWriteCheck::NoPolicyApplies,
            }),
        );
        assert!(!kept(&store, id), "{source}");
    }
}

/// A plan that does not name every collection it writes drops every value.
#[test]
fn a_write_with_unnamed_collections_drops_the_values() {
    let (store, id) = session();
    keep(&store, id, &read_of("allowed"));
    write(
        &store,
        id,
        PhysicalPlan::Meta(MetaOp::WalAppend {
            payload: Vec::new(),
        }),
    );
    assert!(!kept(&store, id));
}

/// A read whose plan names no collection has unknown sources.
#[test]
fn values_with_unnamed_sources_are_not_kept() {
    let (store, id) = session();
    keep(
        &store,
        id,
        &PhysicalPlan::Meta(MetaOp::WalAppend {
            payload: Vec::new(),
        }),
    );
    assert!(!kept(&store, id));
}

#[test]
fn another_reader_or_catalog_reads_again() {
    let (store, id) = session();
    keep(&store, id, &read_of("allowed"));
    assert!(
        store
            .kept_check_values(id, &key(&store, id, 2, 1))
            .is_none()
    );
    assert!(
        store
            .kept_check_values(id, &key(&store, id, 1, 2))
            .is_none()
    );
    assert!(kept(&store, id));
}

#[test]
fn a_savepoint_rollback_drops_the_values() {
    let (store, id) = session();
    store.create_savepoint(id, "sp".into(), 1, 0);
    keep(&store, id, &read_of("allowed"));
    store.rollback_to_savepoint(id, "sp").expect("rollback");
    assert!(!kept(&store, id));
}

#[test]
fn the_next_transaction_reads_again() {
    let (store, id) = session();
    keep(&store, id, &read_of("allowed"));
    let ended = key(&store, id, 1, 1);
    store.commit(id);
    assert!(store.kept_check_values(id, &ended).is_none());
    begin(&store, id, 7);
    assert!(!kept(&store, id));
}

#[test]
fn an_ended_statement_leaves_no_values() {
    let (store, id) = session();
    keep(&store, id, &read_of("allowed"));
    store.end_statement_check_values(id);
    assert!(!kept(&store, id));
}

/// Two statements of one block run under two deadlines.
#[tokio::test]
async fn the_next_statement_reads_again() {
    scoped_system_txn(async {
        let (store, id) = session();
        let first = deadline::enter(None, 30);
        keep(&store, id, &read_of("allowed"));
        assert!(kept(&store, id));
        drop(first);
        let _second = deadline::enter(None, 60);
        assert!(!kept(&store, id));
    })
    .await;
}
