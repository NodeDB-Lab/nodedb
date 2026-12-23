use super::super::super::super::columnar_memtable::ColumnType;
use super::super::super::types::AggColInfo;
use super::*;

fn make_resolved_count(col_types: &[(usize, ColumnType)]) -> ResolvedSchema {
    ResolvedSchema {
        group_cols: col_types.to_vec(),
        agg_cols: vec![AggColInfo::CountStar],
        ts_idx: 0,
        group_reps: std::collections::HashMap::new(),
    }
}

/// Build a full-set mask for `row_count` rows.
fn full_mask(row_count: usize) -> Vec<u64> {
    let words = row_count.div_ceil(64);
    let mut mask = vec![u64::MAX; words];
    let rem = row_count % 64;
    if rem != 0 {
        *mask.last_mut().unwrap() = (1u64 << rem) - 1;
    }
    mask
}

/// Collect aggregation results into a sorted Vec of (key, count) for comparison.
fn collect_counts(results: Vec<(IntGroupKey, Vec<AggAccum>)>) -> Vec<(Vec<u64>, u64)> {
    let mut out: Vec<(Vec<u64>, u64)> = results
        .into_iter()
        .map(|(key, accums)| {
            let k = match key {
                IntGroupKey::Multi(v) => v,
                IntGroupKey::SingleU32(v) => vec![v as u64],
                IntGroupKey::None => vec![],
            };
            let count = accums.first().map(|a| a.count).unwrap_or(0);
            (k, count)
        })
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

#[test]
fn two_level_matches_generic_multi_column() {
    // Build two Int64 columns with 8 distinct combinations repeated many times.
    let n = 200_000usize;
    let col_a: Vec<i64> = (0..n).map(|i| (i % 4) as i64).collect();
    let col_b: Vec<i64> = (0..n).map(|i| (i % 2) as i64).collect();

    let data_a = ColumnData::Int64(col_a.into());
    let data_b = ColumnData::Int64(col_b.into());
    let columns: Vec<Option<&ColumnData>> = vec![Some(&data_a), Some(&data_b)];

    let resolved = make_resolved_count(&[(0, ColumnType::Int64), (1, ColumnType::Int64)]);
    let mask = full_mask(n);

    // num_aggs = 1 so AggAccum::count tracks row membership.
    let generic = aggregate_hash_generic(&resolved, &columns, &mask, n, 1);
    let two_level = aggregate_two_level(&resolved, &columns, &mask, n, 1);

    assert_eq!(
        collect_counts(generic),
        collect_counts(two_level),
        "two-level and generic must produce identical group counts"
    );
}
