use super::*;

#[test]
fn parse_count_edgestore_8_bytes() {
    let payload = 42u64.to_le_bytes().to_vec();
    assert_eq!(
        parse_count_from_payload(BitemporalEngineKind::EdgeStore, &payload),
        42
    );
}

#[test]
fn parse_count_columnar_8_bytes() {
    let payload = 7u64.to_le_bytes().to_vec();
    assert_eq!(
        parse_count_from_payload(BitemporalEngineKind::Columnar, &payload),
        7
    );
}

#[test]
fn parse_count_document_strict_sums_docs_and_idx() {
    let mut payload = Vec::with_capacity(16);
    payload.extend_from_slice(&5u64.to_le_bytes());
    payload.extend_from_slice(&11u64.to_le_bytes());
    assert_eq!(
        parse_count_from_payload(BitemporalEngineKind::DocumentStrict, &payload),
        16
    );
}

#[test]
fn parse_count_array_8_bytes() {
    let payload = 17u64.to_le_bytes().to_vec();
    assert_eq!(
        parse_count_from_payload(BitemporalEngineKind::Array, &payload),
        17
    );
}

#[test]
fn parse_count_truncated_returns_zero() {
    assert_eq!(
        parse_count_from_payload(BitemporalEngineKind::EdgeStore, &[1, 2, 3]),
        0
    );
    assert_eq!(
        parse_count_from_payload(BitemporalEngineKind::DocumentStrict, &[1; 8]),
        0
    );
}
