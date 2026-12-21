use nodedb_raft::message::LogEntry;

use super::*;
use crate::control::wal_replication::{ReplicatedEntry, ReplicatedWrite};

const DB: u64 = 1600;

fn client(databases: &[&str]) -> MirrorClient {
    MirrorClient {
        name: "dr".to_string(),
        spki: [0; 32],
        databases: databases.iter().map(ToString::to_string).collect(),
    }
}

fn hello(database: &str) -> MirrorHello {
    MirrorHello {
        source_cluster: "prod".to_string(),
        source_database: database.to_string(),
        mirror_cluster_id: 2,
        link_id: 7,
        protocol_version: MIRROR_PROTOCOL_VERSION,
        fresh: false,
        mode: MirrorMode::Async,
    }
}

fn pin(owner: &str, state: MirrorPinState) -> MirrorPin {
    MirrorPin {
        link_id: 7,
        client: owner.to_string(),
        database: DB,
        positions: Vec::new(),
        acked_ms: 0,
        state,
        mode: MirrorMode::Async,
        acked_ordinal: 0,
    }
}

#[test]
fn a_hello_for_an_allowed_database_passes() {
    assert!(check_hello(&client(&["orders"]), &hello("orders"), "prod", 1).is_ok());
}

#[test]
fn a_hello_for_a_database_off_the_allowlist_is_refused() {
    assert!(matches!(
        check_hello(&client(&["orders"]), &hello("payroll"), "prod", 1),
        Err(MirrorRefusal::DatabaseNotAllowed { .. })
    ));
}

#[test]
fn a_hello_naming_another_cluster_is_refused() {
    assert!(matches!(
        check_hello(&client(&["orders"]), &hello("orders"), "staging", 1),
        Err(MirrorRefusal::WrongCluster { .. })
    ));
}

#[test]
fn a_hello_from_this_cluster_is_refused() {
    assert!(matches!(
        check_hello(&client(&["orders"]), &hello("orders"), "prod", 2),
        Err(MirrorRefusal::SameCluster)
    ));
}

#[test]
fn a_hello_of_another_version_is_refused() {
    let mut stale = hello("orders");
    stale.protocol_version = MIRROR_PROTOCOL_VERSION + 1;
    assert!(matches!(
        check_hello(&client(&["orders"]), &stale, "prod", 1),
        Err(MirrorRefusal::BadVersion { .. })
    ));
}

#[test]
fn a_link_of_another_client_is_refused() {
    let held = pin("someone-else", MirrorPinState::Live);
    assert!(matches!(
        check_link(&client(&["orders"]), 7, Some(&held)),
        Err(MirrorRefusal::LinkNotOwned { link_id: 7 })
    ));
}

#[test]
fn a_link_with_no_pin_is_refused() {
    assert!(matches!(
        check_link(&client(&["orders"]), 7, None),
        Err(MirrorRefusal::LinkUnknown { link_id: 7 })
    ));
}

#[test]
fn an_expired_or_dropped_link_is_refused_and_a_live_one_names_its_database() {
    let me = client(&["orders"]);
    assert!(matches!(
        check_link(&me, 7, Some(&pin("dr", MirrorPinState::Expired))),
        Err(MirrorRefusal::PinExpired { link_id: 7 })
    ));
    assert!(matches!(
        check_link(&me, 7, Some(&pin("dr", MirrorPinState::SourceDropped))),
        Err(MirrorRefusal::SourceDropped { link_id: 7 })
    ));
    assert_eq!(
        check_link(&me, 7, Some(&pin("dr", MirrorPinState::Live))),
        Ok(DB)
    );
}

/// A link cannot move to another database by saying hello again.
#[test]
fn a_hello_cannot_move_a_link_to_another_database() {
    let held = pin("dr", MirrorPinState::Live);
    let me = client(&["orders"]);
    assert!(check_rehello(&me, 7, DB, &held).is_ok());
    assert!(matches!(
        check_rehello(&me, 7, DB + 1, &held),
        Err(MirrorRefusal::LinkNotOwned { link_id: 7 })
    ));
}

/// A clone's lineage holds on the database or on any one collection.
#[test]
fn an_unmaterialized_clone_is_refused() {
    assert!(check_materialized("orders", false, [false, false].into_iter()).is_ok());
    assert!(matches!(
        check_materialized("orders", true, [false].into_iter()),
        Err(MirrorRefusal::UnmaterializedClone { .. })
    ));
    assert!(matches!(
        check_materialized("orders", false, [false, true].into_iter()),
        Err(MirrorRefusal::UnmaterializedClone { .. })
    ));
}

#[test]
fn the_sequencer_log_is_never_tailed() {
    assert!(matches!(
        check_group(SEQUENCER_GROUP_ID),
        Err(MirrorRefusal::GroupNotTailed { .. })
    ));
    assert!(check_group(METADATA_GROUP_ID).is_ok());
    assert!(check_group(1).is_ok());
}

fn log_entry(index: u64, database: u64) -> LogEntry {
    LogEntry {
        term: 1,
        index,
        data: ReplicatedEntry::new(
            1,
            database,
            2,
            ReplicatedWrite::CalvinReadTimeout {
                epoch: 1,
                position: 0,
                tenant_id: 1,
            },
        )
        .encode()
        .expect("encode"),
    }
}

fn surrogate_bind(index: u64, database: u64) -> LogEntry {
    LogEntry {
        term: 1,
        index,
        data: ReplicatedEntry::new(
            1,
            database,
            2,
            ReplicatedWrite::SurrogateBind {
                collection: "c".into(),
                binds: vec![(vec![1], 9)],
            },
        )
        .encode()
        .expect("encode"),
    }
}

/// Another database's entries never leave, and the scan still moves past
/// them, so a fetch over a busy foreign range makes progress.
#[test]
fn a_batch_holds_only_the_database_and_moves_past_the_rest() {
    let entries = vec![
        surrogate_bind(5, DB + 1),
        surrogate_bind(6, DB),
        log_entry(7, DB),
        surrogate_bind(8, DB + 1),
    ];
    let (leaving, next_index) = filtered_batch(1, DB, 5, entries);
    assert_eq!(leaving.iter().map(|e| e.index).collect::<Vec<_>>(), vec![6]);
    assert_eq!(next_index, 9);
}

#[test]
fn an_empty_scan_stays_at_its_start() {
    let (leaving, next_index) = filtered_batch(1, DB, 5, Vec::new());
    assert!(leaving.is_empty());
    assert_eq!(next_index, 5);
}
