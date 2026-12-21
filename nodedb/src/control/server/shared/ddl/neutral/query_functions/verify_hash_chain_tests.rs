use super::*;
use crate::types::hash_chain::ChainBreak;

#[test]
fn an_intact_verdict_is_valid_with_no_break_fields() {
    let json = verdict_json(&ChainVerdict {
        entries: 3,
        last_hash: "ab".into(),
        broken: None,
    });
    assert_eq!(json["valid"], true);
    assert_eq!(json["entries"], 3);
    assert!(json["broken_at"].is_null());
}

#[test]
fn a_break_names_its_position_row_and_links() {
    let json = verdict_json(&ChainVerdict {
        entries: 1,
        last_hash: "h1".into(),
        broken: Some(ChainBreak {
            index: 1,
            document_id: Some("00000002".into()),
            expected: Some("e".into()),
            found: Some("f".into()),
        }),
    });
    assert_eq!(json["valid"], false);
    assert_eq!(json["broken_at"], 1);
    assert_eq!(json["document_id"], "00000002");
    assert_eq!(json["expected"], "e");
    assert_eq!(json["found"], "f");
}
