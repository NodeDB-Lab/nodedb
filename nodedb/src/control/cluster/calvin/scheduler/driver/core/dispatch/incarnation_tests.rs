use nodedb_cluster::calvin::types::CalvinIncarnation;
use nodedb_types::DatabaseId;

use super::super::super::test_support::{
    make_sequenced_txn, scheduler_with_pending, staged_response,
};
use super::*;
use crate::bridge::envelope::{StageVote, Status};
use crate::control::cluster::calvin::scheduler::driver::types::CommitState;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::control::security::catalog::StoredCollection;

fn named(collection: &str, incarnation: Hlc) -> CalvinIncarnation {
    CalvinIncarnation {
        collection: collection.into(),
        incarnation,
        kind: IncarnationKind::Collection,
    }
}

fn named_array(array: &str, incarnation: Hlc) -> CalvinIncarnation {
    CalvinIncarnation {
        collection: array.into(),
        incarnation,
        kind: IncarnationKind::Array,
    }
}

/// Register array `name` in the default database at `incarnation`.
fn register_array(scheduler: &Scheduler, name: &str, incarnation: Hlc) {
    let mut mirror = scheduler
        .shared
        .array_catalog
        .write()
        .unwrap_or_else(|p| p.into_inner());
    mirror
        .register(crate::control::array_catalog::ArrayCatalogEntry {
            array_id: nodedb_array::types::ArrayId::in_database(
                nodedb_types::TenantId::new(1),
                DatabaseId::DEFAULT,
                name,
            ),
            name: name.to_string(),
            schema_msgpack: vec![0x90],
            schema_hash: 7,
            created_at_ms: 0,
            prefix_bits: 8,
            audit_retain_ms: None,
            minimum_audit_retain_ms: None,
            modification_hlc: incarnation,
            incarnation,
        })
        .expect("register");
}

/// An array holds its own incarnation's gate. A purge of a same-name
/// collection holds the collection gate exclusive and leaves the array's
/// write alone. A recreated array no longer holds the planned
/// incarnation.
#[tokio::test]
async fn an_array_holds_its_own_gate_and_incarnation() {
    let txn_id = TxnId::new(6, 0);
    let (scheduler, _dir) = scheduler_with_pending(txn_id, CommitState::Staged);
    let planned = Hlc::new(9_100, 0);
    register_array(&scheduler, "grid", planned);
    let collection_purge = write_gate::exclusive(GateKey::Collection {
        database_id: DatabaseId::DEFAULT.as_u64(),
        tenant_id: 1,
        name: "grid".into(),
    })
    .await;

    let mut tx_class = make_sequenced_txn(6, 0).tx_class;
    std::sync::Arc::make_mut(&mut tx_class).set_incarnations(vec![named_array("grid", planned)]);
    let (superseded, gates) = scheduler.check_incarnations(&tx_class);
    assert!(!superseded, "the collection gate is not the array's");
    assert_eq!(gates.len(), 1);
    drop(gates);
    drop(collection_purge);

    let rekey = write_gate::exclusive(GateKey::Array(planned)).await;
    let (superseded, gates) = scheduler.check_incarnations(&tx_class);
    assert!(superseded, "a rekey of the array holds its gate");
    assert!(gates.is_empty());
    drop(rekey);

    let mut stale = make_sequenced_txn(6, 1).tx_class;
    std::sync::Arc::make_mut(&mut stale)
        .set_incarnations(vec![named_array("grid", Hlc::new(9_000, 0))]);
    let (superseded, _gates) = scheduler.check_incarnations(&stale);
    assert!(superseded, "a dropped incarnation is not the array's");
}

/// A transaction staged against `orders` before a purge and a same-name
/// create is superseded on this replica, though `ledger` is unchanged. The
/// leader's vote is an abort, which the global verdict applies to every
/// participant, `ledger`'s included. A leader that staged it under a
/// COMMIT verdict halts instead of committing it.
#[test]
fn a_txn_staged_before_a_recreate_is_superseded_everywhere() {
    let txn_id = TxnId::new(3, 0);
    let (mut scheduler, _dir) = scheduler_with_pending(txn_id, CommitState::Staged);
    let catalog = scheduler.shared.credentials.catalog();
    let incarnation = |name: &str| {
        catalog
            .get_committed_collection(DatabaseId::DEFAULT, 1, name)
            .expect("read")
            .expect("row")
            .incarnation
    };
    for name in ["orders", "ledger"] {
        catalog
            .put_collection(
                DatabaseId::DEFAULT,
                &StoredCollection::stamped_for_test(1, name, "admin"),
            )
            .expect("create");
    }
    let planned = incarnation("orders");
    let ledger = incarnation("ledger");

    let mut tx_class = make_sequenced_txn(3, 0).tx_class;
    std::sync::Arc::make_mut(&mut tx_class)
        .set_incarnations(vec![named("orders", planned), named("ledger", ledger)]);
    let (superseded, gates) = scheduler.check_incarnations(&tx_class);
    assert!(
        !superseded,
        "both collections hold their planned incarnations"
    );
    assert_eq!(gates.len(), 2);
    drop(gates);

    catalog
        .delete_collection(DatabaseId::DEFAULT, 1, "orders")
        .expect("purge");
    catalog
        .put_collection(
            DatabaseId::DEFAULT,
            &StoredCollection::stamped_for_test(1, "orders", "admin"),
        )
        .expect("recreate");
    assert_ne!(incarnation("orders"), planned);
    let (superseded, _gates) = scheduler.check_incarnations(&tx_class);
    assert!(
        superseded,
        "the recreated collection is not the planned one"
    );

    // The staged slice votes abort, whatever its own read-set says, and
    // cannot commit under a COMMIT verdict.
    if let Some(pending) = scheduler.pending.get_mut(&txn_id) {
        pending.superseded = true;
    }
    scheduler.resolve_staged_commit(
        txn_id,
        &staged_response(Status::Ok, Some(StageVote::Commit)),
    );
    let pending = scheduler.pending.get(&txn_id).expect("still parked");
    assert_eq!(pending.commit_state, CommitState::AwaitingVerdict);
    assert!(pending.stage_error.is_some(), "a COMMIT verdict halts it");
}

/// A reclaim in progress holds the gate exclusive: the check does not
/// wait on it and reports the collection superseded.
#[tokio::test]
async fn a_reclaim_in_progress_supersedes_without_waiting() {
    let txn_id = TxnId::new(4, 0);
    let (scheduler, _dir) = scheduler_with_pending(txn_id, CommitState::Staged);
    let reclaim = write_gate::exclusive(GateKey::Collection {
        database_id: DatabaseId::DEFAULT.as_u64(),
        tenant_id: 1,
        name: "purging".into(),
    })
    .await;
    let mut tx_class = make_sequenced_txn(4, 0).tx_class;
    std::sync::Arc::make_mut(&mut tx_class).set_incarnations(vec![named("purging", Hlc::ZERO)]);
    let (superseded, gates) = scheduler.check_incarnations(&tx_class);
    assert!(superseded);
    assert!(gates.is_empty());
    drop(reclaim);
}

/// A leader that halts on a committed txn whose collection it found
/// superseded gives back the gates the txn held: a purge of its
/// collection proceeds. The txn checks again before a proposal and fails
/// once the collection was recreated.
#[tokio::test]
async fn a_halt_releases_the_gates_and_a_later_proposal_checks_again() {
    let txn_id = TxnId::new(5, 0);
    let (mut scheduler, _dir) = scheduler_with_pending(txn_id, CommitState::AwaitingVerdict);
    let shared = std::sync::Arc::clone(&scheduler.shared);
    let catalog = shared.credentials.catalog();
    catalog
        .put_collection(
            DatabaseId::DEFAULT,
            &StoredCollection::stamped_for_test(1, "orders", "admin"),
        )
        .expect("create");
    let planned = catalog
        .get_committed_collection(DatabaseId::DEFAULT, 1, "orders")
        .expect("read")
        .expect("row")
        .incarnation;
    let mut tx_class = make_sequenced_txn(5, 0).tx_class;
    std::sync::Arc::make_mut(&mut tx_class).set_incarnations(vec![named("orders", planned)]);
    let (superseded, gates) = scheduler.check_incarnations(&tx_class);
    assert!(!superseded);
    if let Some(pending) = scheduler.pending.get_mut(&txn_id) {
        pending.txn.tx_class = tx_class;
        pending.gates = gates;
        pending.superseded = true;
        pending.stage_error = Some("a collection was superseded on this replica".into());
    }

    scheduler.resume_on_verdict(txn_id, true);
    assert!(scheduler.is_apply_halted());
    let pending = scheduler.pending.get(&txn_id).expect("held unapplied");
    assert!(pending.gates.is_empty(), "the halt released the gates");
    assert!(pending.ungated);

    let key = GateKey::Collection {
        database_id: DatabaseId::DEFAULT.as_u64(),
        tenant_id: 1,
        name: "orders".into(),
    };
    let reclaim = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        write_gate::exclusive(key),
    )
    .await
    .expect("a purge never waits on a halted scheduler");
    drop(reclaim);

    scheduler.regate(txn_id).expect("nothing changed yet");
    let pending = scheduler.pending.get(&txn_id).expect("pending");
    assert_eq!(pending.gates.len(), 1, "the check took the gate back");
    assert!(!pending.ungated);

    scheduler.release_gates_on_halt();
    catalog
        .delete_collection(DatabaseId::DEFAULT, 1, "orders")
        .expect("purge");
    catalog
        .put_collection(
            DatabaseId::DEFAULT,
            &StoredCollection::stamped_for_test(1, "orders", "admin"),
        )
        .expect("recreate");
    assert!(
        scheduler.regate(txn_id).is_err(),
        "a redo never commits into the recreated collection"
    );
}
