use super::prefilter_admits;
use nodedb_types::{Surrogate, SurrogateBitmap};

fn doc_id(surrogate: u32) -> String {
    nodedb_types::StorageKey::for_surrogate(Surrogate::new(surrogate)).to_string()
}

#[test]
fn prefilter_skips_non_member_doc_ids() {
    // Direct unit on the production prefilter check (`prefilter_admits`),
    // not a re-implementation of it.
    let mut bitmap = SurrogateBitmap::new();
    bitmap.insert(Surrogate(2));

    let candidate_doc_ids = [doc_id(1), doc_id(2), doc_id(3)];

    let kept: Vec<_> = candidate_doc_ids
        .iter()
        .filter(|doc_id| prefilter_admits(&bitmap, doc_id))
        .cloned()
        .collect();

    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0], doc_id(2));
}
