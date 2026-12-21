use super::*;

#[test]
fn genesis_chain() {
    let h1 = compute_chain_hash(GENESIS_HASH, 1, b"hello");
    assert_eq!(h1.len(), 64); // SHA-256 hex = 64 chars
    assert_ne!(h1, GENESIS_HASH);
}

#[test]
fn chain_is_deterministic() {
    let h1 = compute_chain_hash(GENESIS_HASH, 1, b"hello");
    let h2 = compute_chain_hash(GENESIS_HASH, 1, b"hello");
    assert_eq!(h1, h2);
}

#[test]
fn different_content_different_hash() {
    let h1 = compute_chain_hash(GENESIS_HASH, 1, b"hello");
    let h2 = compute_chain_hash(GENESIS_HASH, 1, b"world");
    assert_ne!(h1, h2);
}

#[test]
fn different_position_different_hash() {
    let h1 = compute_chain_hash(GENESIS_HASH, 1, b"hello");
    let h2 = compute_chain_hash(GENESIS_HASH, 2, b"hello");
    assert_ne!(h1, h2);
}

#[test]
fn length_prefix_prevents_collision() {
    let h1 = compute_chain_hash("ab", 1, b"cd");
    let h2 = compute_chain_hash("abc", 1, b"d");
    assert_ne!(h1, h2);
}

/// The contents a link covers are the same with and without the chain
/// fields, so the insert and the verifier hash identical bytes.
#[test]
fn canonical_contents_ignore_the_chain_fields() {
    let doc = serde_json::json!({"amount": 10, "memo": "a"});
    let link = ChainHead {
        seq: 3,
        hash: "ab".repeat(32),
    };
    let linked =
        doc_format::decode_document(&link_body(&doc, &link).expect("link")).expect("decode");
    assert_eq!(canonical_contents(&linked), canonical_contents(&doc));
    assert_eq!(stored_link(&linked), Some(link));
}

#[test]
fn a_supplied_chain_field_is_refused_and_a_null_one_is_not() {
    let supplied = serde_json::json!({"amount": 1, "_chain_seq": 9});
    assert!(matches!(
        refuse_supplied_link("ledger", &supplied),
        Err(crate::Error::RejectedConstraint { .. })
    ));
    let unset = serde_json::json!({"amount": 1, "_chain_hash": null});
    assert!(refuse_supplied_link("ledger", &unset).is_ok());
}
