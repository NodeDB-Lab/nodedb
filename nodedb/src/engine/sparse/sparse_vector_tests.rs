use super::*;

fn open_test_index() -> (SparseVectorIndex, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::create(dir.path().join("sparse.redb")).unwrap());
    let idx = SparseVectorIndex::open(db).unwrap();
    (idx, dir)
}

#[test]
fn multi_term_query() {
    let (idx, _dir) = open_test_index();

    idx.index_document("docs", "d1", &vec![(1, 0.5), (2, 0.3)])
        .unwrap();
    idx.index_document("docs", "d2", &vec![(1, 0.2), (2, 0.9)])
        .unwrap();

    // Query both tokens: d2 should win (0.2*1.0 + 0.9*1.0 = 1.1 > 0.5 + 0.3 = 0.8).
    let results = idx.search("docs", &vec![(1, 1.0), (2, 1.0)], 10).unwrap();
    assert_eq!(results[0].doc_id, "d2");
}

#[test]
fn collection_isolation() {
    let (idx, _dir) = open_test_index();

    idx.index_document("coll_a", "d1", &vec![(10, 0.5)])
        .unwrap();
    idx.index_document("coll_b", "d1", &vec![(10, 0.9)])
        .unwrap();

    let results_a = idx.search("coll_a", &vec![(10, 1.0)], 10).unwrap();
    let results_b = idx.search("coll_b", &vec![(10, 1.0)], 10).unwrap();
    assert_eq!(results_a.len(), 1);
    assert_eq!(results_b.len(), 1);
    assert!((results_a[0].score - 0.5).abs() < 0.01);
    assert!((results_b[0].score - 0.9).abs() < 0.01);
}

#[test]
fn a_nan_score_ranks_below_every_real_hit() {
    let (idx, _dir) = open_test_index();
    for i in 0..8 {
        let weight = if i % 2 == 0 { f32::NAN } else { i as f32 };
        idx.index_document("docs", &format!("d{i}"), &vec![(1, weight)])
            .unwrap();
    }
    let results = idx.search("docs", &vec![(1, 1.0)], 4).unwrap();
    let ids: Vec<&str> = results.iter().map(|r| r.doc_id.as_str()).collect();
    assert_eq!(ids, ["d7", "d5", "d3", "d1"]);
}

/// A posting list that does not decode fails the write. Starting from an
/// empty list would drop every other document of the token.
#[test]
fn a_posting_list_that_does_not_decode_fails_the_write() {
    let (idx, _dir) = open_test_index();
    idx.index_document("docs", "d1", &vec![(1, 0.5)]).unwrap();
    let txn = idx.db.begin_write().unwrap();
    {
        let mut table = txn.open_table(SPARSE_POSTINGS).unwrap();
        assert!(
            table
                .insert("docs:1", [0xc1u8].as_slice())
                .unwrap()
                .is_some()
        );
    }
    txn.commit().unwrap();
    assert!(idx.index_document("docs", "d2", &vec![(1, 0.9)]).is_err());
}
