use super::*;

fn sv(entries: &[(u32, f32)]) -> SparseVector {
    SparseVector::from_entries(entries.to_vec()).expect("sparse vector")
}

#[test]
fn a_staged_vector_scores_its_shared_dimensions_only() {
    let query = sv(&[(1, 2.0), (3, 1.0)]);
    assert_eq!(staged_score(&sv(&[(1, 0.5), (2, 9.0)]), &query), Some(1.0));
    assert_eq!(staged_score(&sv(&[(2, 9.0)]), &query), None);
}
