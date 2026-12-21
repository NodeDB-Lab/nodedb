use super::*;

/// Carried keys take the assigned surrogates in order, and keyless rows
/// the minted ones under their decimal identity.
#[test]
fn rows_pair_with_their_surrogates_in_order() {
    let keys = [
        RowKey::Carried(b"a".to_vec()),
        RowKey::Keyless,
        RowKey::Carried(b"b".to_vec()),
    ];
    let paired = pair_keys(
        &keys,
        vec![Surrogate::new(10), Surrogate::new(11)],
        vec![Surrogate::new(42)],
    );
    assert_eq!(
        paired,
        vec![
            (Surrogate::new(10), b"a".to_vec()),
            (Surrogate::new(42), b"42".to_vec()),
            (Surrogate::new(11), b"b".to_vec()),
        ]
    );
}
