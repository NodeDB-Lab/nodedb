// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;

use nodedb_physical::physical_plan::KvDeclaredColumns;
use nodedb_physical::physical_task::PostSetOp;
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::catalog::types::CheckConstraintDef;
use crate::types::VShardId;
use crate::wal::WalManager;

fn named(name: &str) -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, name)
}

fn put(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Put {
        collection: named(collection),
        declared_columns: KvDeclaredColumns::pending(),
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    })
}

fn delete(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Delete {
        collection: named(collection),
        keys: vec![b"k".to_vec()],
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    })
}

fn move_item(from: &str, to: &str) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::TransferItem {
        source_collection: named(from),
        dest_collection: named(to),
        declared_columns: KvDeclaredColumns::pending(),
        item_key: b"k".to_vec(),
        dest_key: b"d".to_vec(),
        surrogate: Surrogate::new(1),
        source_rls_write_check: RlsWriteCheck::NoPolicyApplies,
        dest_rls_write_check: RlsWriteCheck::NoPolicyApplies,
    })
}

fn task(plan: PhysicalPlan) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

/// A state whose collection `checked` has one subquery `CHECK`.
fn state_with_checked(dir: &tempfile::TempDir) -> Arc<SharedState> {
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("written.wal")).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let mut stored = StoredCollection::stamped_for_test(1, "checked", "owner");
    stored.check_constraints = vec![CheckConstraintDef {
        name: "known".into(),
        check_sql: "NEW.code IN (SELECT code FROM refs)".into(),
        has_subquery: true,
    }];
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &stored)
        .expect("put collection");
    state
}

/// Wrong value: `src` for a move, whose row leaves it. Mutation that turns it
/// red: answer `written_collections` for `TransferItem`.
#[test]
fn a_move_stores_its_row_in_the_destination() {
    let mut stored = row_writing_collections(&move_item("src", "dst"));
    stored.dedup();
    assert_eq!(stored, vec![named("dst").to_string()]);
    assert_eq!(
        row_writing_collections(&put("dst")),
        vec![named("dst").to_string()]
    );
    assert!(row_writing_collections(&delete("dst")).is_empty());
}

/// Wrong value: `Ok` for the put, which then applies with no judged `CHECK`.
/// Mutation that turns it red: return `Ok(())` for every task.
#[test]
fn a_write_no_stage_carries_is_refused_for_a_checked_collection_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = state_with_checked(&dir);
    let refused = refuse_unjudged_write(&state, &task(put("checked")), "this route");
    assert!(
        matches!(&refused, Err(crate::Error::FeatureNotSupported { detail })
            if detail.contains("this route") && detail.contains("checked")),
        "{refused:?}"
    );
    for plan in [
        put("other"),
        delete("checked"),
        move_item("checked", "other"),
    ] {
        assert!(refuse_unjudged_write(&state, &task(plan), "this route").is_ok());
    }
}

/// Mutation that turns it red: read the first task alone.
#[test]
fn a_statement_is_checked_when_any_task_is() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = state_with_checked(&dir);
    let writes = |plans: Vec<PhysicalPlan>| {
        let tasks: Vec<PhysicalTask> = plans.into_iter().map(task).collect();
        tasks_write_subquery_checked_row(&state, &tasks).expect("classify")
    };
    assert!(writes(vec![put("other"), put("checked")]));
    assert!(!writes(vec![put("other"), delete("checked")]));
}
