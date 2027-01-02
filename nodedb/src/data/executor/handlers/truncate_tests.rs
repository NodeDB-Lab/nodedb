//! TRUNCATE on a bitemporal collection closes every current version and
//! keeps the history before it.

use super::*;
use crate::bridge::envelope::{RowEffect, Status};
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::doc_format;
use crate::engine::document::store::{CollectionConfig, IndexPath};
use crate::engine::sparse::btree_versioned::{VersionedIndexEntry, VersionedPut};
use crate::types::{DatabaseId, TenantId};
use nodedb_types::{StorageKey, Surrogate};

const TID: u64 = 1;
const LEDGER: &str = "ledger";
/// The system time every seeded version lands at, before the TRUNCATE.
const SEEDED_AT: i64 = 1_000;

fn key(surrogate: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate(surrogate))
}

/// A bitemporal `ledger` with a secondary index on `kind`, holding rows
/// 1 (`x`), 2 (`y`) and 3 (`x`) at `SEEDED_AT`.
fn bitemporal_ledger(core: &mut CoreLoop, database_id: u64) {
    let mut config = CollectionConfig::new(LEDGER);
    config.bitemporal = true;
    config.index_paths.push(IndexPath::new("kind"));
    core.doc_configs.insert(
        (
            DatabaseId::new(database_id),
            TenantId::new(TID),
            LEDGER.to_string(),
        ),
        config,
    );
    core.maintain_registered_paths_for_test();
    for (surrogate, kind) in [(1, "x"), (2, "y"), (3, "x")] {
        let body = doc_format::encode_to_msgpack(&serde_json::json!({ "kind": kind }));
        core.sparse
            .versioned_put(VersionedPut {
                database_id,
                tenant: TID,
                coll: LEDGER,
                doc_id: &key(surrogate),
                sys_from: SEEDED_AT,
                valid_from_ms: i64::MIN,
                valid_until_ms: i64::MAX,
                body: &body,
            })
            .expect("seed version");
        core.sparse
            .versioned_index_put(VersionedIndexEntry {
                database_id,
                tenant: TID,
                coll: LEDGER,
                field: "kind",
                value: kind,
                doc_id: &key(surrogate),
                sys_from: SEEDED_AT,
            })
            .expect("seed index entry");
    }
}

fn version_at(
    core: &CoreLoop,
    database_id: u64,
    surrogate: u32,
    sys_cutoff: Option<i64>,
) -> Option<Vec<u8>> {
    core.sparse
        .versioned_get_as_of(database_id, TID, LEDGER, &key(surrogate), sys_cutoff, None)
        .expect("read version")
}

#[test]
fn truncate_closes_every_current_version_of_a_bitemporal_collection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let database_id = task.request.database_id.as_u64();
    bitemporal_ledger(&mut core, database_id);

    let response = core.execute_truncate(
        &task,
        TID,
        TruncateParams {
            collection: LEDGER,
            resolved_sum_targets: &[],
            declared_primary_key: None,
        },
    );

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    let payload =
        nodedb_types::json_from_msgpack(response.payload.as_bytes()).expect("payload decodes");
    assert_eq!(payload["truncated"], serde_json::json!(3));
    for surrogate in [1, 2, 3] {
        assert!(
            version_at(&core, database_id, surrogate, None).is_none(),
            "row {surrogate} has no current version"
        );
        assert!(
            version_at(&core, database_id, surrogate, Some(SEEDED_AT)).is_some(),
            "row {surrogate} keeps its history"
        );
    }
    let current_x = core
        .sparse
        .versioned_index_lookup_as_of(database_id, TID, LEDGER, "kind", "s:x\x01", None)
        .expect("index lookup");
    assert!(current_x.is_empty(), "the index tombstones every value");

    // Each removal journals its tombstone at one statement system time.
    let stamps: Vec<i64> = response
        .write_set
        .iter()
        .filter_map(|entry| match entry.effect {
            RowEffect::Delete { system_from } => Some(system_from),
            _ => None,
        })
        .collect();
    assert_eq!(stamps.len(), 3);
    let first = stamps[0];
    assert!(first > SEEDED_AT);
    assert!(stamps.iter().all(|stamp| *stamp == first));
}

/// The write note of a collection another database owns fails after the first
/// row is committed. The row stays removed, so no cached aggregate may still
/// count it.
#[test]
fn a_partly_refused_truncate_drops_the_cached_aggregates() {
    const FOREIGN: &str = "db_999/rows";
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = crate::data::executor::core_loop::tests::wal_task(9);
    let database_id = task.request.database_id.as_u64();
    let rows = [1, 2].map(|row| StorageKey::for_surrogate(Surrogate(row)));
    for row in &rows {
        let body = doc_format::encode_to_msgpack(&serde_json::json!({ "n": 1 }));
        let ordinal = core.bitemporal_ordinal();
        core.sparse
            .put(database_id, TID, FOREIGN, row, &body, ordinal)
            .expect("seed row");
    }
    core.aggregate_cache.insert(
        (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            format!("{FOREIGN}\0count(*)"),
        ),
        crate::data::executor::handlers::aggregate::AggregateCacheEntry {
            kv_epoch: 0,
            payload: vec![2],
        },
    );

    let response = core.execute_truncate(
        &task,
        TID,
        TruncateParams {
            collection: FOREIGN,
            resolved_sum_targets: &[],
            declared_primary_key: None,
        },
    );

    assert_eq!(response.status, Status::Error);
    let left = rows
        .iter()
        .filter(|row| {
            core.sparse
                .get(database_id, TID, FOREIGN, row)
                .expect("read row")
                .is_some()
        })
        .count();
    assert_eq!(left, 1, "one row is removed before the refusal");
    assert!(core.aggregate_cache.is_empty());
}
