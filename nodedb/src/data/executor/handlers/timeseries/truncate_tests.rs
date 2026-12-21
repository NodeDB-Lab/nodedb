use super::*;
use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use nodedb_physical::physical_plan::TimeseriesOp;
use nodedb_types::SystemTimeScope;

const TENANT: u64 = 1;
const COLLECTION: &str = "metrics";

fn key() -> (DatabaseId, TenantId, String) {
    (
        DatabaseId::DEFAULT,
        TenantId::new(TENANT),
        COLLECTION.to_string(),
    )
}

/// The ordinal every write at millisecond `ms` stamps in these tests.
fn ordinal(ms: i64) -> i64 {
    ms * nodedb_types::NANOS_PER_MS + 1
}

/// A task stamped `lsn` on this collection. The plan is the truncate;
/// the ingest helper below reads only the envelope.
fn task_at(lsn: u64) -> ExecutionTask {
    CoreLoop::replay_task(
        TenantId::new(TENANT),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            restart_identity: false,
        }),
        Some(Lsn::new(lsn)),
    )
}

/// An autocommit ILP ingest stamped `lsn`, its rows at the ordinal of
/// millisecond `ms`.
fn ingest(core: &mut CoreLoop, lines: &str, lsn: u64, ms: i64) -> Status {
    use super::super::{TimeseriesApplyMode, TimeseriesIngestExec};
    let task = task_at(lsn);
    core.apply_scope.replicated_ordinal = Some(ordinal(ms));
    let status = core
        .execute_timeseries_ingest(TimeseriesIngestExec {
            task: &task,
            tid: TenantId::new(TENANT),
            collection: COLLECTION,
            payload: lines.as_bytes(),
            format: "ilp",
            wal_lsn: Some(lsn),
            provenance: None,
            mode: TimeseriesApplyMode::Immediate,
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
        })
        .status;
    core.apply_scope.replicated_ordinal = None;
    status
}

/// A truncate stamped `lsn` at the ordinal of millisecond `ms`.
fn truncate(core: &mut CoreLoop, lsn: u64, ms: i64, undo: Option<&mut Vec<UndoEntry>>) -> Response {
    core.apply_scope.replicated_ordinal = Some(ordinal(ms));
    let resp = core.execute_timeseries_truncate(&task_at(lsn), COLLECTION, undo);
    core.apply_scope.replicated_ordinal = None;
    resp
}

fn flush(core: &mut CoreLoop) {
    core.flush_ts_collection(TenantId::new(TENANT), DatabaseId::DEFAULT, COLLECTION, 0)
        .expect("flush");
}

fn memtable_rows(core: &CoreLoop) -> u64 {
    core.columnar_memtables
        .get(&key())
        .map(|m| m.row_count())
        .unwrap_or(0)
}

/// The end of every partition, in registry order.
fn ends(core: &CoreLoop) -> Vec<Option<i64>> {
    core.ts_registries
        .get(&key())
        .map(|r| r.iter().map(|(_, e)| e.meta.ended_at).collect())
        .unwrap_or_default()
}

fn decode_truncated(resp: &Response) -> u64 {
    let v = nodedb_types::value_from_msgpack(resp.payload.as_bytes()).expect("payload");
    v.as_object()
        .and_then(|m| m.get("truncated"))
        .and_then(|n| n.as_i64())
        .expect("truncated count") as u64
}

/// `a` at 100 and `b` at 200 (`a` flushed), a truncate at 300, and `z`
/// at 400.
fn truncated_core(dir: &std::path::Path) -> (CoreLoop, impl Sized, impl Sized) {
    let (mut core, tx, rx) = make_core_with_dir(dir);
    assert_eq!(
        ingest(&mut core, "metrics,host=a value=1i 1000000000", 1, 100),
        Status::Ok
    );
    flush(&mut core);
    assert_eq!(
        ingest(&mut core, "metrics,host=b value=2i 2000000000", 2, 200),
        Status::Ok
    );
    let resp = truncate(&mut core, 3, 300, None);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(decode_truncated(&resp), 2);
    assert_eq!(
        ingest(&mut core, "metrics,host=z value=9i 9000000000", 4, 400),
        Status::Ok
    );
    (core, tx, rx)
}

/// The truncate flushes the memtable, ends every partition at its
/// ordinal, keeps every partition on disk, names itself in the stamp,
/// and drops the caches. A later row lands in the memtable.
#[test]
fn a_truncate_ends_every_partition_and_keeps_the_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (core, _tx, _rx) = truncated_core(dir.path());
    assert_eq!(ends(&core), vec![Some(ordinal(300)); 2]);
    assert_eq!(memtable_rows(&core), 1, "only the post-truncate row");
    let ts_dir = super::super::paths::ts_collection_dir(dir.path(), 0, TENANT, COLLECTION);
    for (_, entry) in core.ts_registries.get(&key()).expect("registry").iter() {
        assert!(
            ts_dir.join(&entry.dir_name).exists(),
            "the rows stay on disk"
        );
    }
    let stamp = core.ts_replay.stamps.get(&key()).expect("stamp");
    assert!(stamp.truncates.skips(3) && !stamp.truncates.skips(2));
    assert_eq!(
        read_ts_stamp(&ts_dir).expect("read").as_ref(),
        Some(stamp),
        "the stamp is on disk"
    );
    assert!(
        core.ts_series_catalogs.contains_key(&key()),
        "the catalog keeps the ids the ended rows carry"
    );
}

/// The collection scan reads the rows before the truncate at a cut
/// below it, and only the later row at the current cut.
#[test]
fn the_collection_scan_reads_ended_rows_only_before_the_end() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (core, _tx, _rx) = truncated_core(dir.path());
    let rows = |at| {
        core.scan_timeseries_docs_at(0, TENANT, COLLECTION, usize::MAX, at)
            .expect("scan")
            .len()
    };
    assert_eq!(rows(None), 1, "a current read sees only the later row");
    assert_eq!(rows(Some(ordinal(250))), 2, "before the truncate");
    assert_eq!(rows(Some(ordinal(150))), 1, "before `b`");
    assert_eq!(
        rows(Some(ordinal(350))),
        0,
        "after the truncate, before `z`"
    );
}

/// The universal scan: a raw read, the COUNT(*) fast path, a grouped
/// count at a cut, and an audit read.
#[test]
fn the_timeseries_scan_applies_the_end_on_every_branch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = truncated_core(dir.path());
    let count = vec![("count".to_string(), "*".to_string())];
    let mut scan = |system_time, aggregates: &[(String, String)]| {
        let task = task_at(10);
        let resp = core.execute_timeseries_scan(super::super::TimeseriesScanParams {
            task: &task,
            tid: TenantId::new(TENANT),
            collection: COLLECTION,
            time_range: (0, i64::MAX),
            limit: usize::MAX,
            filters: &[],
            rls_filters: &[],
            sort_keys: &[],
            bucket_interval_ms: 0,
            group_by: &[],
            aggregates,
            gap_fill: "",
            computed_columns: &[],
            system_time,
            valid_at_ms: None,
            having: &[],
            tiering: None,
            output_columns: &[],
        });
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let value: rmpv::Value =
            rmpv::decode::read_value(&mut resp.payload.as_bytes()).expect("decode");
        value.as_array().cloned().unwrap_or_default()
    };
    let counted = |rows: Vec<rmpv::Value>| -> i64 {
        rows.first()
            .and_then(|row| row.as_map())
            .and_then(|map| map.first())
            .and_then(|(_, n)| n.as_i64())
            .expect("count")
    };
    assert_eq!(scan(SystemTimeScope::Current, &[]).len(), 1);
    assert_eq!(counted(scan(SystemTimeScope::Current, &count)), 1);
    let before = SystemTimeScope::Pinned {
        ordinal: ordinal(250),
        cut_marker: 0,
    };
    assert_eq!(scan(before, &[]).len(), 2);
    assert_eq!(counted(scan(before, &count)), 2);
    assert_eq!(scan(SystemTimeScope::AllVersions, &[]).len(), 3);
}

/// The clone read at a millisecond before the truncate reads the rows
/// it ended; a current clone read does not.
#[test]
fn the_clone_read_reads_ended_rows_only_before_the_end() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (core, _tx, _rx) = truncated_core(dir.path());
    let entries = |as_of_ms| {
        let resp = core.execute_ts_materialize_scan(&task_at(10), COLLECTION, &[], 1000, as_of_ms);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let value: rmpv::Value =
            rmpv::decode::read_value(&mut resp.payload.as_bytes()).expect("decode");
        value
            .as_array()
            .and_then(|parts| parts.get(1))
            .and_then(|entries| entries.as_array())
            .map_or(0, Vec::len)
    };
    assert_eq!(entries(None), 1);
    assert_eq!(entries(Some(250)), 2);
}

/// A catch-up redelivery of a record whose rows the truncate's flush
/// stored is refused: the stamp names it. A record below the truncate's
/// LSN that was still on its way applies after it.
#[test]
fn only_a_record_the_flush_stored_is_refused_after_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert_eq!(
        ingest(&mut core, "metrics,host=a value=1i\n", 1, 100),
        Status::Ok
    );
    let resp = truncate(&mut core, 5, 300, None);
    assert_eq!(resp.status, Status::Ok);

    assert_eq!(
        ingest(&mut core, "metrics,host=a value=1i\n", 1, 100),
        Status::Ok
    );
    assert_eq!(
        memtable_rows(&core),
        0,
        "the redelivered record writes nothing"
    );
    assert_eq!(
        ingest(&mut core, "metrics,host=a value=1i\n", 4, 400),
        Status::Ok
    );
    assert_eq!(
        memtable_rows(&core),
        1,
        "a record in flight applies after it"
    );
}

/// Inside a batch the undo entry holds what the truncate changed; a
/// rollback reopens every partition and rewinds the stamp. The
/// truncate's flush is not undone: its partition keeps the rows, so the
/// stamp keeps naming their record and drops only the truncate.
#[test]
fn batch_truncate_undo_reopens_the_partitions() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert_eq!(
        ingest(&mut core, "metrics,host=a value=1i\n", 1, 100),
        Status::Ok
    );
    flush(&mut core);
    assert_eq!(
        ingest(&mut core, "metrics,host=b value=2i\n", 2, 200),
        Status::Ok
    );
    let ts_dir = super::super::paths::ts_collection_dir(dir.path(), 0, TENANT, COLLECTION);
    let file_before = read_ts_stamp(&ts_dir).expect("read");

    let mut undo = Vec::new();
    let resp = truncate(&mut core, 3, 300, Some(&mut undo));
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(decode_truncated(&resp), 2);
    assert!(ends(&core).iter().all(Option::is_some));

    core.rollback_undo_log(0, TENANT, undo).expect("rollback");
    assert!(
        ends(&core).iter().all(Option::is_none),
        "every partition reopens"
    );
    let stamp = core.ts_replay.stamps.get(&key()).expect("stamp");
    assert!(
        stamp.rows.skips(1),
        "the record flushed before the truncate stays named"
    );
    assert!(
        !stamp.rows.skips(2),
        "the truncate's own flush is undone, so its memtable record is not named"
    );
    assert!(!stamp.truncates.skips(3), "the truncate is no longer named");
    assert_eq!(read_ts_stamp(&ts_dir).expect("read"), file_before);
    assert_eq!(
        core.scan_timeseries_docs_at(0, TENANT, COLLECTION, usize::MAX, None)
            .expect("scan")
            .len(),
        2,
        "the current read sees both rows again"
    );
}

#[test]
fn remove_dir_tree_treats_a_missing_directory_as_removed() {
    let tmp = tempfile::tempdir().expect("tempdir");
    remove_dir_tree(&tmp.path().join("nope")).expect("missing is fine");
}
