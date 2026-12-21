use super::*;
use crate::engine::timeseries::continuous_agg::definition::{AggFunction, AggregateExpr};
use crate::engine::timeseries::continuous_agg::partial::{ColumnLayout, GroupCell};
use crate::engine::timeseries::continuous_agg::test_support::exact_def;

#[test]
fn image_round_trips_every_partial_part() {
    let mut def = exact_def("v_1m", "metrics", "1m");
    def.aggregates.extend([
        AggregateExpr {
            function: AggFunction::CountDistinct,
            source_column: "v".into(),
            output_column: "d".into(),
        },
        AggregateExpr {
            function: AggFunction::Percentile(0.5),
            source_column: "v".into(),
            output_column: "p".into(),
        },
        AggregateExpr {
            function: AggFunction::TopK(2),
            source_column: "v".into(),
            output_column: "k".into(),
        },
    ]);
    let layout = ColumnLayout::of(&def);
    let mut bucket = PartialAggregate::new(60_000, vec![GroupCell::Text("a".into())], &layout);
    for (ts, v) in [(1, 5), (2, i64::MAX), (3, 7)] {
        bucket.count += 1;
        bucket.columns[0].add_int(ts, v);
    }
    let mut cut = CutState {
        pending_ids: vec![4, 5],
        pending: HashSet::from(["p3".to_string()]),
        completed: VecDeque::from([1, 2]),
        last_slot: 9,
        parked_rows: 3,
        parked_max_ts: 7,
        ..CutState::default()
    };
    let parked = PartialAggregate::new(60_000, vec![GroupCell::Text("a".into())], &layout);
    cut.parked
        .insert((parked.bucket_ts, parked.group_key.clone()), parked);
    let orphans = vec![OrphanCut {
        cut: nodedb_physical::physical_plan::RefreshCut {
            aggregate: "later".into(),
            incarnation: nodedb_types::Hlc::new(5, 0),
            refresh_id: 11,
            periodic: false,
        },
        partitions: vec!["p1".into()],
    }];
    let view = CaggImageView {
        entries: vec![CaggImageEntryView {
            def: &def,
            watermark_ts: 3,
            rows_aggregated: 3,
            last_refresh_ms: 9,
            time_kind: Some(TimeKind::Millis),
            folded: vec!["p1", "p2"],
            buckets: vec![&bucket],
            cut: Some(&cut),
        }],
        orphans: &orphans,
        raw_dropped_through: Some(42),
        rewritten: vec![("by_host", 7)],
    };
    let bytes = encode_image(&view).expect("encode");
    let image = decode_image(&bytes).expect("decode");
    assert_eq!(image.entries.len(), 1);
    assert_eq!(image.orphans, orphans);
    assert_eq!(image.raw_dropped_through, Some(42));
    assert_eq!(image.rewritten, vec![("by_host".to_string(), 7)]);
    let entry = &image.entries[0];
    assert_eq!(entry.def, def);
    assert_eq!(entry.folded, vec!["p1".to_string(), "p2".to_string()]);
    assert_eq!(entry.time_kind, Some(TimeKind::Millis));
    assert_eq!(entry.cut.pending_ids, cut.pending_ids);
    assert_eq!(entry.cut.pending, cut.pending);
    assert_eq!(entry.cut.completed, cut.completed);
    assert_eq!(
        (
            entry.cut.last_slot,
            entry.cut.parked_rows,
            entry.cut.parked_max_ts
        ),
        (9, 3, 7)
    );
    assert_eq!(entry.cut.parked.len(), 1);
    let back = &entry.buckets[0];
    assert_eq!(back.group_key, bucket.group_key);
    for expr in &def.aggregates {
        assert_eq!(
            back.finalize(expr, &layout).expect("finalize back"),
            bucket.finalize(expr, &layout).expect("finalize original"),
            "{expr:?}"
        );
    }
}

#[test]
fn a_foreign_version_is_refused() {
    assert!(matches!(
        decode_image(&[CAGG_IMAGE_FORMAT_VERSION + 1]),
        Err(CaggImageError::Version { .. })
    ));
    assert!(matches!(decode_image(&[]), Err(CaggImageError::Empty)));
}
