use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::handlers::timeseries::cagg_test_support::{
    COLLECTION, TENANT, flush, ingest, task_at,
};

fn key() -> (DatabaseId, TenantId, String) {
    (
        DatabaseId::DEFAULT,
        TenantId::new(TENANT),
        COLLECTION.to_string(),
    )
}

fn ended_partitions(core: &CoreLoop) -> Vec<Option<i64>> {
    core.ts_registries
        .get(&key())
        .map(|registry| {
            registry
                .iter()
                .filter(|(_, e)| e.meta.state != nodedb_types::timeseries::PartitionState::Deleted)
                .map(|(_, e)| e.meta.ended_at)
                .collect()
        })
        .unwrap_or_default()
}

/// A purge below the truncate's end keeps the ended partition. A purge
/// at or above it removes the partition and its directory, and keeps
/// every current partition.
#[test]
fn a_purge_removes_only_partitions_ended_at_or_below_the_horizon() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert_eq!(
        ingest(&mut core, "metrics,host=a value=1i 1000000000", 1),
        Status::Ok
    );
    let resp = core.execute_timeseries_truncate(&task_at(2), COLLECTION, None);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let ended: Vec<i64> = ended_partitions(&core).into_iter().flatten().collect();
    assert_eq!(ended.len(), 1, "the truncate ended the flushed partition");
    let end = ended[0];
    assert_eq!(
        ingest(&mut core, "metrics,host=b value=2i 2000000000", 3),
        Status::Ok
    );
    flush(&mut core);

    let purged = core
        .purge_timeseries_truncated_below(
            DatabaseId::DEFAULT,
            TenantId::new(TENANT),
            COLLECTION,
            end - 1,
        )
        .expect("purge");
    assert_eq!(purged, 0, "a horizon below the end keeps the history");
    assert_eq!(ended_partitions(&core).len(), 2);

    let purged = core
        .purge_timeseries_truncated_below(
            DatabaseId::DEFAULT,
            TenantId::new(TENANT),
            COLLECTION,
            end,
        )
        .expect("purge");
    assert_eq!(purged, 1);
    assert_eq!(
        ended_partitions(&core),
        vec![None],
        "only the current partition stays"
    );
}
