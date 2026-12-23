use super::*;

/// A catalog written and read back keeps every id, key and attempt, so
/// a key resolves to the id its stored rows carry.
#[test]
fn a_catalog_round_trips_its_ids() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut catalog = SeriesCatalog::new();
    let a = SeriesKey::new("cpu", vec![("host".into(), "a".into())]);
    let b = SeriesKey::new("cpu", vec![("host".into(), "b".into())]);
    let id_a = catalog.resolve(&a);
    let id_b = catalog.resolve(&b);
    write_ts_series_catalog(dir.path(), &catalog).expect("write");
    let mut read = read_ts_series_catalog(dir.path())
        .expect("read")
        .expect("present");
    assert_eq!(read, catalog);
    assert_eq!(read.resolve(&b), id_b);
    assert_eq!(read.resolve(&a), id_a);
}

/// A follower that installs a snapshot gives every key the id the
/// leader gave it, a rehashed one included, so the rows it installs and
/// the rows it ingests later agree with the leader's.
#[test]
fn a_snapshot_install_keeps_the_leader_series_ids() {
    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::data::executor::handlers::timeseries::cagg_test_support::{
        COLLECTION, TENANT, flush, ingest, task_at,
    };
    use crate::types::{DatabaseId, TenantId};

    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(TENANT),
        COLLECTION.to_string(),
    );
    let host_a = SeriesKey::new(COLLECTION, vec![("host".into(), "a".into())]);
    let leader_dir = tempfile::tempdir().expect("tempdir");
    let (mut leader, _tx, _rx) = make_core_with_dir(leader_dir.path());
    // Another key holds `host=a`'s natural slot, so the leader rehashes it.
    leader
        .ts_series_catalogs
        .entry(key.clone())
        .or_default()
        .install(host_a.to_series_id(0), SeriesKey::new("blocker", vec![]), 0);
    let rows = format!("{COLLECTION},host=a value=1.5 1700000000000000000\n");
    assert_eq!(ingest(&mut leader, &rows, 1), Status::Ok);
    flush(&mut leader);
    let leader_catalog = leader
        .ts_series_catalogs
        .get(&key)
        .expect("catalog")
        .clone();
    let rehashed = host_a.to_series_id(1);
    assert_eq!(
        leader_catalog
            .entries()
            .find(|(_, k, _)| **k == host_a)
            .map(|e| e.0),
        Some(rehashed)
    );

    let snapshot = leader.execute_create_tenant_snapshot(&task_at(2), TENANT, false);
    assert_eq!(snapshot.status, Status::Ok, "{:?}", snapshot.error_code);

    let follower_dir = tempfile::tempdir().expect("tempdir");
    let (mut follower, _tx2, _rx2) = make_core_with_dir(follower_dir.path());
    let installed = follower.execute_restore_tenant_snapshot(
        &task_at(3),
        TENANT,
        snapshot.payload.as_ref(),
        true,
        &[],
        &[],
    );
    assert_eq!(installed.status, Status::Ok, "{:?}", installed.error_code);
    assert_eq!(follower.ts_series_catalogs.get(&key), Some(&leader_catalog));

    // A row the follower ingests stores the leader's id for its key.
    let later = format!("{COLLECTION},host=a value=2.5 1700000001000000000\n");
    assert_eq!(ingest(&mut follower, &later, 4), Status::Ok);
    let memtable = follower.columnar_memtables.get(&key).expect("memtable");
    let idx = memtable.schema().ts_series_idx().expect("series column");
    let stored = match memtable.column(idx) {
        crate::engine::timeseries::columnar_memtable::ColumnData::Int64(ids) => {
            ids.values().to_vec()
        }
        other => panic!("series column holds {other:?}"),
    };
    assert_eq!(
        stored.last().copied(),
        Some(i64::from_ne_bytes(rehashed.to_ne_bytes()))
    );
}

#[test]
fn a_missing_file_names_no_series_and_a_bad_one_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert!(read_ts_series_catalog(dir.path()).expect("read").is_none());
    std::fs::write(dir.path().join(TS_SERIES_CATALOG_FILE), [9u8, 1]).expect("write");
    assert!(read_ts_series_catalog(dir.path()).is_err());
}
