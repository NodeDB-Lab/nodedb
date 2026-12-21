use nodedb_types::Hlc;

use super::*;

const DB: DatabaseId = DatabaseId::new(1900);
const TENANT: u64 = 1;
const INCARNATION: Hlc = Hlc::new(5, 0);

fn record(incarnation: Hlc) -> Vec<u8> {
    StorageConversionRecord {
        generation: 2,
        incarnation,
        target: StorageMode::Schemaless,
    }
    .to_bytes()
    .expect("encode")
}

fn incarnations() -> HashMap<&'static str, Hlc> {
    HashMap::from([("orders", INCARNATION)])
}

#[test]
fn a_record_of_the_held_incarnation_installs_under_the_bare_name() {
    let found = live_record(
        TENANT,
        DB,
        "1900:1:1900/orders",
        &record(INCARNATION),
        &incarnations(),
    )
    .expect("read")
    .expect("a live record");
    assert_eq!(found.0, "orders");
    assert_eq!(found.1.generation, 2);
}

#[test]
fn a_record_of_an_earlier_incarnation_stays_out() {
    assert!(
        live_record(
            TENANT,
            DB,
            "1900:1:1900/orders",
            &record(Hlc::new(1, 0)),
            &incarnations(),
        )
        .expect("read")
        .is_none()
    );
}

#[test]
fn a_record_of_a_collection_the_catalog_lacks_stays_out() {
    assert!(
        live_record(
            TENANT,
            DB,
            "1900:1:1900/gone",
            &record(INCARNATION),
            &incarnations(),
        )
        .expect("read")
        .is_none()
    );
}

/// The entry names the record's generation and target, and passes the gates
/// as a follower's write.
#[test]
fn the_entry_carries_the_record() {
    let entry = record_entry(
        TENANT,
        DB,
        "orders",
        StorageConversionRecord {
            generation: 7,
            incarnation: INCARNATION,
            target: StorageMode::Schemaless,
        },
    );
    match entry.write {
        ReplicatedWrite::CollectionConvert {
            generation,
            incarnation,
            ref collection,
            ..
        } => {
            assert_eq!(generation, 7);
            assert_eq!(incarnation, INCARNATION);
            assert_eq!(collection, "orders");
        }
        other => panic!("not a conversion: {other:?}"),
    }
    assert_eq!(
        entry.event_source,
        crate::control::wal_replication::types::ReplicatedEventSource::from(
            EventSource::RaftFollower
        )
    );
}
