use super::*;

fn make_sv(entries: &[(u32, f32)]) -> SparseVector {
    SparseVector::from_entries(entries.to_vec()).unwrap()
}

#[test]
fn basic_search() {
    let mut idx = SparseInvertedIndex::new();
    idx.insert("doc1", &make_sv(&[(10, 0.5), (20, 0.8)]));
    idx.insert("doc2", &make_sv(&[(10, 0.3), (30, 1.0)]));
    idx.insert("doc3", &make_sv(&[(20, 0.9), (30, 0.2)]));

    let query = make_sv(&[(10, 1.0), (20, 1.0)]);
    let results = dot_product_topk(&idx, &query, 3);

    assert_eq!(results.len(), 3);
    // doc1: 0.5*1.0 + 0.8*1.0 = 1.3
    // doc2: 0.3*1.0 = 0.3
    // doc3: 0.9*1.0 = 0.9
    assert_eq!(results[0].doc_id.as_deref(), Some("doc1"));
    assert!((results[0].score - 1.3).abs() < 1e-6);
    assert_eq!(results[1].doc_id.as_deref(), Some("doc3"));
    assert_eq!(results[2].doc_id.as_deref(), Some("doc2"));
}

#[test]
fn topk_limits_results() {
    let mut idx = SparseInvertedIndex::new();
    for i in 1..=100 {
        idx.insert(&format!("doc{i}"), &make_sv(&[(1, i as f32)]));
    }

    let query = make_sv(&[(1, 1.0)]);
    let results = dot_product_topk(&idx, &query, 5);
    assert_eq!(results.len(), 5);
    // Highest scores should be doc100, doc99, ...
    assert!((results[0].score - 100.0).abs() < 1e-6);
}

#[test]
fn empty_query() {
    let mut idx = SparseInvertedIndex::new();
    idx.insert("doc1", &make_sv(&[(10, 0.5)]));
    let query = SparseVector::empty();
    let results = dot_product_topk(&idx, &query, 10);
    assert!(results.is_empty());
}

/// Insert at 10, overwrite at 20, delete at 30: each cut scores the
/// version visible there.
#[test]
fn a_read_at_a_cut_scores_the_version_visible_there() {
    let mut idx = SparseInvertedIndex::new();
    idx.insert_at("doc1", &make_sv(&[(10, 1.0)]), 10);
    idx.insert_at("doc1", &make_sv(&[(10, 2.0)]), 20);
    idx.insert_at("doc2", &make_sv(&[(10, 0.5)]), 15);
    idx.delete_at("doc1", 30);
    let query = make_sv(&[(10, 1.0)]);
    let at = |s: i64| -> Vec<(String, f32)> {
        dot_product_topk_at(&idx, &query, 10, s)
            .into_iter()
            .map(|r| (r.doc_id.unwrap_or_default(), r.score))
            .collect()
    };
    assert!(at(5).is_empty());
    assert_eq!(at(12), vec![("doc1".to_string(), 1.0)]);
    assert_eq!(
        at(25),
        vec![("doc1".to_string(), 2.0), ("doc2".to_string(), 0.5)]
    );
    assert_eq!(at(30), vec![("doc2".to_string(), 0.5)]);
    let current: Vec<String> = dot_product_topk(&idx, &query, 10)
        .into_iter()
        .filter_map(|r| r.doc_id)
        .collect();
    assert_eq!(current, vec!["doc2".to_string()]);
}

#[test]
fn no_overlap() {
    let mut idx = SparseInvertedIndex::new();
    idx.insert("doc1", &make_sv(&[(10, 0.5)]));
    let query = make_sv(&[(20, 1.0)]);
    let results = dot_product_topk(&idx, &query, 10);
    assert!(results.is_empty());
}

#[test]
fn topk_zero_and_usize_max() {
    let mut idx = SparseInvertedIndex::new();
    idx.insert("doc1", &make_sv(&[(10, 0.5)]));
    idx.insert("doc2", &make_sv(&[(10, 0.9)]));
    let query = make_sv(&[(10, 1.0)]);

    assert!(dot_product_topk(&idx, &query, 0).is_empty());

    let all = dot_product_topk(&idx, &query, usize::MAX);
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].doc_id.as_deref(), Some("doc2"));
    assert_eq!(all[1].doc_id.as_deref(), Some("doc1"));
}
