use nodedb_types::Hlc;

use super::*;
use crate::control::security::catalog::collection_purge_log::StoredPurgeRecord;

fn purge(index: u64, name: &str) -> CollectionPurge {
    CollectionPurge {
        database_id: 0,
        tenant_id: 1,
        purge_index: index,
        name: name.to_string(),
        record: StoredPurgeRecord {
            incarnation: Hlc::new(index, 0),
            purged_at_ms: 0,
        },
    }
}

fn held(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|n| n.to_string()).collect()
}

fn tail(floor: u64, purges: Vec<CollectionPurge>) -> PurgeLogTail {
    PurgeLogTail {
        retention_floor: floor,
        purges,
    }
}

#[test]
fn only_held_collections_are_replayed() {
    let log = tail(0, vec![purge(11, "orders"), purge(12, "users")]);
    assert_eq!(
        select_catch_up(10, 20, &held(&["orders"]), &log),
        CatchUp::Replay(vec![purge(11, "orders")])
    );
    assert_eq!(
        select_catch_up(10, 20, &held(&["other"]), &log),
        CatchUp::Current
    );
}

#[test]
fn a_purge_at_or_below_the_watermark_is_not_replayed() {
    let log = tail(0, vec![purge(10, "orders")]);
    assert_eq!(
        select_catch_up(10, 20, &held(&["orders"]), &log),
        CatchUp::Current
    );
}

#[test]
fn the_newest_purge_of_a_name_is_replayed_once() {
    let log = tail(0, vec![purge(11, "orders"), purge(15, "orders")]);
    assert_eq!(
        select_catch_up(10, 20, &held(&["orders"]), &log),
        CatchUp::Replay(vec![purge(15, "orders")])
    );
}

#[test]
fn a_watermark_below_the_floor_resyncs() {
    let log = tail(30, vec![purge(31, "orders")]);
    assert_eq!(
        select_catch_up(10, 40, &held(&["orders"]), &log),
        CatchUp::Resync(DatabaseResyncReason::BelowRetentionFloor {
            client_watermark: 10,
            retention_floor: 30,
        })
    );
    assert_eq!(
        select_catch_up(0, 40, &held(&["orders"]), &log),
        CatchUp::Resync(DatabaseResyncReason::BelowRetentionFloor {
            client_watermark: 0,
            retention_floor: 30,
        })
    );
}

#[test]
fn a_zero_watermark_with_the_whole_log_replays_it() {
    let log = tail(0, vec![purge(5, "orders")]);
    assert_eq!(
        select_catch_up(0, 40, &held(&["orders"]), &log),
        CatchUp::Replay(vec![purge(5, "orders")])
    );
}

#[test]
fn a_watermark_ahead_of_the_server_resyncs() {
    assert_eq!(
        select_catch_up(50, 40, &held(&["orders"]), &tail(0, Vec::new())),
        CatchUp::Resync(DatabaseResyncReason::AheadOfServer {
            client_watermark: 50,
            server_watermark: 40,
        })
    );
}

#[test]
fn a_client_holding_nothing_owes_nothing() {
    let log = tail(30, vec![purge(31, "orders")]);
    assert_eq!(select_catch_up(0, 40, &held(&[]), &log), CatchUp::Current);
}
