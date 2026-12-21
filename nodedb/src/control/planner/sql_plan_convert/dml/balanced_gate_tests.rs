use super::WriteGates;

#[test]
fn refuse_balanced_crdt_returns_feature_not_supported() {
    let gates = WriteGates {
        crdt: true,
        balanced: true,
        generated: Vec::new(),
    };
    let err = gates
        .refuse_balanced_crdt("UPSERT", "ledger")
        .expect_err("BALANCED + crdt=true must be refused");
    assert!(matches!(err, crate::Error::FeatureNotSupported { .. }));

    let ok_gates = WriteGates {
        crdt: true,
        balanced: false,
        generated: Vec::new(),
    };
    ok_gates
        .refuse_balanced_crdt("UPSERT", "plain_crdt")
        .expect("CRDT without BALANCED must pass");
}
