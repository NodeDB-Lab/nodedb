use std::cell::Cell;

use nodedb_query::scan_filter::FilterOp;
use nodedb_types::Value;

use super::*;

/// Candidates `0..count`, scored highest first. Candidates below
/// `keep_from` are in category `skip`, the rest in `keep`.
struct Index {
    count: u32,
    keep_from: u32,
}

impl Index {
    fn rank(&self, k: usize) -> Vec<SparseSearchResult> {
        (0..self.count)
            .take(k)
            .map(|i| SparseSearchResult {
                internal_id: i,
                score: 1000.0 - i as f32,
                doc_id: None,
            })
            .collect()
    }

    fn body(&self, hit: VectorSearchHit) -> crate::Result<VectorSearchHit> {
        let HybridFusionKey::Headless(i) = &hit.id else {
            panic!("test hits are headless");
        };
        let category = if *i < self.keep_from { "skip" } else { "keep" };
        let mut map = std::collections::HashMap::new();
        map.insert("category".to_string(), Value::String(category.into()));
        let body = nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode body");
        Ok(VectorSearchHit {
            body: Some(body),
            ..hit
        })
    }
}

fn keep_filter() -> Vec<ScanFilter> {
    vec![ScanFilter {
        field: "category".into(),
        op: FilterOp::Eq,
        value: Value::String("keep".into()),
        clauses: Vec::new(),
        expr: None,
    }]
}

/// The nearest candidates all fail the filter and outnumber the first
/// window. The window widens until `top_k` matching candidates rank.
#[test]
fn the_window_widens_past_candidates_that_fail_the_filter() {
    let index = Index {
        count: 43,
        keep_from: 40,
    };
    let windows = Cell::new(0);
    let filter = keep_filter();
    let hits = rank_sparse_window(
        2,
        &[],
        &filter,
        &nodedb_crs::CrsContext::builtin_only(),
        |k| {
            windows.set(windows.get() + 1);
            index.rank(k)
        },
        |hit| index.body(hit),
    )
    .expect("rank");
    assert!(windows.get() > 1, "the first window held no match");
    assert!(
        passing(&hits, &[], &filter, &nodedb_crs::CrsContext::builtin_only()).expect("pass") >= 2,
        "two matching candidates rank in the final window"
    );
}

/// Fewer matches than `top_k` stop the widening once the index runs out.
#[test]
fn the_window_stops_when_the_index_is_exhausted() {
    let index = Index {
        count: 30,
        keep_from: 29,
    };
    let filter = keep_filter();
    let hits = rank_sparse_window(
        5,
        &[],
        &filter,
        &nodedb_crs::CrsContext::builtin_only(),
        |k| index.rank(k),
        |hit| index.body(hit),
    )
    .expect("rank");
    assert_eq!(hits.len(), 30, "every candidate ranked");
    assert_eq!(
        passing(&hits, &[], &filter, &nodedb_crs::CrsContext::builtin_only()).expect("pass"),
        1
    );
}

/// Without a filter the search ranks `top_k` in one window, and each hit
/// carries its body for the projection.
#[test]
fn an_unfiltered_search_ranks_top_k_with_bodies() {
    let index = Index {
        count: 10,
        keep_from: 0,
    };
    let windows = Cell::new(0);
    let hits = rank_sparse_window(
        3,
        &[],
        &[],
        &nodedb_crs::CrsContext::builtin_only(),
        |k| {
            windows.set(windows.get() + 1);
            index.rank(k)
        },
        |hit| index.body(hit),
    )
    .expect("rank");
    assert_eq!(windows.get(), 1);
    assert_eq!(hits.len(), 3);
    assert!(hits.iter().all(|hit| hit.body.is_some()));
}
