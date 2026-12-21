use super::*;

fn bind(pk: &str, surrogate: u32) -> CarriedBind {
    CarriedBind {
        collection: "docs".into(),
        pk: pk.as_bytes().to_vec(),
        surrogate,
    }
}

#[test]
fn a_conflict_names_the_collection_key_and_surrogate() {
    let err = conflict(&bind("a", 7), b"b");
    let Error::RejectedConstraint {
        collection,
        constraint,
        detail,
    } = err
    else {
        panic!("a surrogate conflict is a constraint error");
    };
    assert_eq!(collection, "docs");
    assert_eq!(constraint, SURROGATE_IDENTITY);
    assert!(detail.contains("'a'") && detail.contains("7") && detail.contains("'b'"));
    assert!(
        detail.contains("'docs'"),
        "the client-visible detail names the collection: {detail}"
    );
}

#[test]
fn holders_round_trip_the_wire() {
    let holders = vec![("docs".to_string(), 7u32, b"a".to_vec())];
    let bytes = encode_holders(holders.clone()).expect("encode");
    assert_eq!(decode_holders(&bytes, 2).expect("decode"), holders);
}
