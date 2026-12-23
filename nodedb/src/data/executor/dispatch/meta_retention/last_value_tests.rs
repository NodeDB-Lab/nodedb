use nodedb_types::SystemTimeScope;

use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::handlers::timeseries::cagg_test_support::{
    COLLECTION, TENANT, ingest, task_at,
};
use crate::engine::timeseries::last_value_cache::LastValueCache;
use crate::types::{DatabaseId, TenantId};

const ROW_1: &str = "metrics,host=a value=1.5 1700000000000000000\n";
const ROW_2: &str = "metrics,host=a value=2.5 1700000001000000000\n";

fn decode(resp: &crate::bridge::envelope::Response) -> Vec<(u64, i64, Option<f64>)> {
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    crate::data::executor::response_codec::decode_payload(resp.payload.as_ref()).expect("decode")
}

/// A read at a snapshot answers with the value current at the
/// snapshot. A value written after it stays invisible, and the current
/// read sees it.
#[test]
fn a_snapshot_read_sees_the_value_current_at_the_snapshot() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(TENANT),
        COLLECTION.to_string(),
    );
    core.ts_last_value_caches.insert(key, LastValueCache::new());
    let first = 7_000 * nodedb_types::NANOS_PER_MS;
    core.apply_scope.replicated_ordinal = Some(first);
    assert_eq!(ingest(&mut core, ROW_1, 1), Status::Ok);
    core.apply_scope.replicated_ordinal = Some(first + 1_000);
    assert_eq!(ingest(&mut core, ROW_2, 2), Status::Ok);
    core.apply_scope.replicated_ordinal = None;

    let at = |ordinal: i64| SystemTimeScope::TxnSnapshot {
        ordinal,
        cut_marker: 0,
    };
    let task = task_at(20);
    let snapshot = decode(&core.meta_query_last_values(&task, COLLECTION, at(first)));
    assert_eq!(snapshot.len(), 1);
    assert_eq!(
        snapshot[0].2,
        Some(1.5),
        "the value current at the snapshot"
    );
    let current = decode(&core.meta_query_last_values(&task, COLLECTION, SystemTimeScope::Current));
    assert_eq!(current[0].2, Some(2.5));
    let before = decode(&core.meta_query_last_values(&task, COLLECTION, at(first - 1)));
    assert!(before.is_empty(), "no value before the first write");
}
