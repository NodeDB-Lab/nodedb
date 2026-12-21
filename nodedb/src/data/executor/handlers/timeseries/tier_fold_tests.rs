use super::*;
use crate::engine::timeseries::continuous_agg::test_support::exact_def;

fn bucket(bucket_ts: i64, max_ordinal: i64) -> PartialAggregate {
    let mut bucket = PartialAggregate::new(
        bucket_ts,
        Vec::new(),
        &ColumnLayout::of(&exact_def("t", "s", "1m")),
    );
    bucket.max_ordinal = max_ordinal;
    bucket
}

/// A tier answers a read at `S` only while no bucket holds a row newer
/// than `S` and no truncate above `S` reset it.
#[test]
fn a_tier_is_exact_only_up_to_its_newest_row_and_truncate() {
    let old = bucket(0, 10);
    let late = bucket(60_000, 50);
    assert_eq!(tier_inexact_at(&[&old], None, 10), None);
    assert!(tier_inexact_at(&[&old, &late], None, 40).is_some());
    assert_eq!(tier_inexact_at(&[&old, &late], None, 50), None);
    assert!(
        tier_inexact_at(&[&old], Some(30), 20).is_some(),
        "a truncate after the snapshot reset the tier"
    );
    assert_eq!(tier_inexact_at(&[&old], Some(30), 30), None);
}

/// A tier whose buckets hold a row newer than the snapshot moves to raw
/// rows, while retention removed none of them. Once retention removed
/// raw rows of that range, the read is refused.
#[test]
fn a_snapshot_reads_raw_rows_where_the_tier_is_newer() {
    use super::super::cagg_test_support::{
        COLLECTION, ROWS_A, TENANT, flush, host_def, ingest, register,
    };
    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::engine::timeseries::continuous_agg::RefreshPolicy;
    use nodedb_physical::physical_plan::TierRead;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    core.fold_pending_cagg_partitions(0);
    let written = 7_000 * nodedb_types::NANOS_PER_MS;
    core.apply_scope.replicated_ordinal = Some(written);
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    core.apply_scope.replicated_ordinal = None;
    flush(&mut core);

    // `ROWS_A` lands in the hour bucket starting at `HOUR`.
    const HOUR: i64 = 1_699_999_200_000;
    const NEXT: i64 = HOUR + 3_600_000;
    let split = || TierSplit {
        raw_range: Some((NEXT, NEXT + 10_000)),
        tiers: vec![TierSpan {
            tier: TierRead {
                tier_index: 1,
                aggregate: "by_host".into(),
                resolution_ms: 3_600_000,
                retain_ms: 0,
            },
            start: HOUR,
            end: NEXT,
        }],
    };
    let root = TierRoot {
        database_id: DatabaseId::DEFAULT,
        tid: TenantId::new(TENANT),
        collection: COLLECTION,
    };

    let exact = core
        .exact_tier_split_at(root, split(), written, 0)
        .expect("exact at the write");
    assert_eq!(exact.tiers.len(), 1, "the tier is exact at its newest row");

    let before = core
        .exact_tier_split_at(root, split(), written - 1, 0)
        .expect("raw rows serve the range");
    assert!(before.tiers.is_empty());
    assert_eq!(before.raw_range, Some((HOUR, NEXT + 10_000)));

    core.continuous_agg_mgr
        .note_raw_dropped(0, TENANT, COLLECTION, HOUR + 1_000);
    assert!(
        core.exact_tier_split_at(root, split(), written - 1, 0)
            .is_err(),
        "neither source holds the rows the snapshot sees"
    );
}
