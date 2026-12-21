use super::*;

#[test]
fn every_accessor_is_refused_naming_the_sequence() {
    for err in [
        NoSequenceAccess.nextval("s"),
        NoSequenceAccess.currval("s"),
        NoSequenceAccess.setval("s", 1),
    ] {
        match err {
            Err(crate::Error::FeatureNotSupported { detail }) => {
                assert!(detail.contains("('s')"), "{detail}");
            }
            other => panic!("expected FeatureNotSupported, got {other:?}"),
        }
    }
}
