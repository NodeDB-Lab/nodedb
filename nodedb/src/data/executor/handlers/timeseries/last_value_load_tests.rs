use super::super::cagg_test_support::{COLLECTION, TENANT, flush, ingest};
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::types::{DatabaseId, TenantId};

fn key() -> super::TsCollectionKey {
    (
        DatabaseId::DEFAULT,
        TenantId::new(TENANT),
        COLLECTION.to_string(),
    )
}

/// `(ts, value)` of every cached series, sorted.
fn cached(core: &CoreLoop) -> Vec<(i64, Option<f64>)> {
    let mut values: Vec<(i64, Option<f64>)> = core
        .ts_last_value_caches
        .get(&key())
        .expect("cache")
        .all()
        .map(|(_, entry)| (entry.ts, entry.value))
        .collect();
    values.sort_by_key(|entry| entry.0);
    values
}

/// A cache built from flushed and memtable rows holds what live
/// updates leave, and a disabled flag drops it.
#[test]
fn a_rebuilt_cache_matches_the_live_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.ts_last_value_caches.insert(
        key(),
        crate::engine::timeseries::last_value_cache::LastValueCache::new(),
    );
    let rows = "metrics,host=a value=1.5 1700000000000000000\n\
                metrics,host=b value=7.5 1700000001000000000\n";
    assert_eq!(ingest(&mut core, rows, 1), Status::Ok);
    flush(&mut core);
    let later = "metrics,host=a value=2.5 1700000002000000000\n\
                 metrics,host=c other=1i 1700000003000000000\n";
    assert_eq!(ingest(&mut core, later, 2), Status::Ok);
    let live = cached(&core);
    assert_eq!(
        live,
        vec![
            (1_700_000_001_000, Some(7.5)),
            (1_700_000_002_000, Some(2.5)),
            // Host c's newest row holds no float value: NULL, not 0.
            (1_700_000_003_000, None),
        ]
    );

    core.rebuild_last_value_cache(&key()).expect("rebuild");
    assert_eq!(cached(&core), live);

    core.sync_last_value_cache(&key(), false).expect("disable");
    assert!(!core.ts_last_value_caches.contains_key(&key()));
    core.sync_last_value_cache(&key(), true).expect("enable");
    assert_eq!(cached(&core), live);
}

/// A flush writes the series catalog, and a core that reloads the
/// collection gives each key the id its flushed rows carry.
#[test]
fn a_flush_persists_the_ids_a_reload_resolves() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let rows = "metrics,host=a value=1.5 1700000000000000000
";
    assert_eq!(ingest(&mut core, rows, 1), Status::Ok);
    flush(&mut core);
    let held = core
        .ts_series_catalogs
        .get(&key())
        .expect("catalog")
        .clone();
    let ts_dir = super::ts_collection_dir(dir.path(), 0, TENANT, COLLECTION);
    let stored =
        crate::data::executor::timeseries_checkpoint::series_catalog::read_ts_series_catalog(
            &ts_dir,
        )
        .expect("read")
        .expect("written by the flush");
    assert_eq!(stored, held);

    drop(core);
    let (mut reopened, _tx2, _rx2) = make_core_with_dir(dir.path());
    reopened
        .ensure_ts_registry(TenantId::new(TENANT), DatabaseId::DEFAULT, COLLECTION)
        .expect("load");
    assert_eq!(reopened.ts_series_catalogs.get(&key()), Some(&held));
}
