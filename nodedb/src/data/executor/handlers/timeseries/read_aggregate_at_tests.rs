use super::super::cagg_test_support::{
    COLLECTION, ROWS_A, ROWS_B, TENANT, flush, host_def, ingest, register,
};
use super::{CaggReadAt, ColumnLayout};
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::timeseries::continuous_agg::{AggregateExpr, RefreshPolicy};
use crate::types::{DatabaseId, TenantId};

/// `ROWS_A` is written at this ordinal, `ROWS_B` one millisecond later.
const WRITTEN_A: i64 = 7_000 * nodedb_types::NANOS_PER_MS;
const WRITTEN_B: i64 = 8_000 * nodedb_types::NANOS_PER_MS;

/// Ingest `rows` at `ordinal`.
fn ingest_at(core: &mut CoreLoop, rows: &str, lsn: u64, ordinal: i64) {
    core.apply_scope.replicated_ordinal = Some(ordinal);
    assert_eq!(ingest(core, rows, lsn), Status::Ok);
    core.apply_scope.replicated_ordinal = None;
}

fn read_at(at: i64) -> CaggReadAt<'static> {
    CaggReadAt {
        database_id: DatabaseId::DEFAULT,
        tid: TenantId::new(TENANT),
        root: COLLECTION,
        aggregate: "by_host",
        at,
    }
}

/// Total `(COUNT, SUM)` of the buckets a read at `at` sees.
fn totals_at(core: &mut CoreLoop, at: i64) -> crate::Result<(i64, i64)> {
    core.complete_cagg_root(0, TENANT, COLLECTION, 0)?;
    let buckets = core.cagg_buckets_at(read_at(at))?;
    let def = core
        .continuous_agg_mgr
        .get_definition(0, TENANT, "by_host")
        .expect("registered");
    let layout = ColumnLayout::of(def);
    let int = |bucket: &crate::engine::timeseries::continuous_agg::PartialAggregate,
               expr: &AggregateExpr| match bucket.finalize(expr, &layout) {
        Ok(nodedb_types::Value::Integer(i)) => i,
        Ok(nodedb_types::Value::Null) => 0,
        other => panic!("unexpected {other:?}"),
    };
    Ok(buckets.values().fold((0, 0), |(c, s), bucket| {
        (
            c + int(bucket, &def.aggregates[0]),
            s + int(bucket, &def.aggregates[1]),
        )
    }))
}

/// The bucket holding a row newer than the snapshot is rebuilt from
/// the raw rows visible at the snapshot. Memtable rows at or below the
/// snapshot count, newer ones do not.
#[test]
fn a_read_at_a_cut_sees_only_the_rows_written_by_then() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    ingest_at(&mut core, ROWS_A, 1, WRITTEN_A);
    flush(&mut core);
    ingest_at(&mut core, ROWS_B, 2, WRITTEN_B);

    // `ROWS_B` sits in the memtable.
    assert_eq!(totals_at(&mut core, WRITTEN_A).expect("read"), (3, 111));
    assert_eq!(totals_at(&mut core, WRITTEN_B).expect("read"), (5, 11_111));

    // `ROWS_B` folds into the bucket `ROWS_A` sits in.
    flush(&mut core);
    assert_eq!(totals_at(&mut core, WRITTEN_A).expect("read"), (3, 111));
    assert_eq!(totals_at(&mut core, WRITTEN_B).expect("read"), (5, 11_111));
    assert_eq!(totals_at(&mut core, WRITTEN_A - 1).expect("read"), (0, 0));
}

/// A read below a rewrite, or one whose rebuild needs raw rows
/// retention removed, is refused.
#[test]
fn a_read_no_source_answers_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    ingest_at(&mut core, ROWS_A, 1, WRITTEN_A);
    flush(&mut core);
    ingest_at(&mut core, ROWS_B, 2, WRITTEN_B);
    flush(&mut core);

    core.continuous_agg_mgr
        .note_raw_dropped(0, TENANT, COLLECTION, 1_700_000_000_000);
    assert!(
        totals_at(&mut core, WRITTEN_A).is_err(),
        "the bucket needs rebuilding and its raw rows are gone"
    );
    assert_eq!(
        totals_at(&mut core, WRITTEN_B).expect("the buckets are exact"),
        (5, 11_111)
    );

    core.continuous_agg_mgr
        .note_rewritten(0, TENANT, COLLECTION, "by_host", WRITTEN_B + 1);
    assert!(totals_at(&mut core, WRITTEN_B).is_err());
    assert!(totals_at(&mut core, WRITTEN_B + 1).is_ok());
}
