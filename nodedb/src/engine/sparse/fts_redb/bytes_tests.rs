use super::*;

#[test]
fn a_tuple_key_counts_each_component() {
    assert_eq!(
        posting_key_len(&(1, 2, "docs", "", "term", 7)),
        16 + 4 + 4 + 4
    );
    assert_eq!(doc_key_len(&(1, 2, "docs", "title", 7)), 16 + 4 + 5 + 4);
    assert_eq!(doc_fields_key_len(&(1, 2, "docs", 7)), 16 + 4 + 4);
    assert_eq!(segment_key_len(&(1, 2, "docs", "", "L0:1")), 16 + 4 + 4);
    assert_eq!(live_from_row_len("docs", ""), 16 + 4 + 4 + 8);
    assert_eq!(live_by_from_row_len("docs", ""), 16 + 4 + 8 + 4 + 1);
    assert_eq!(ended_key_len("docs", ""), 16 + 4 + 16 + 4);
    assert_eq!(synced_key_len("docs"), 16 + 4 + 4 + 8);
}
