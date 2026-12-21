use super::*;

#[test]
fn self_keyed_binding_resolves_to_decimal() {
    let surrogate = Surrogate::new(7);
    assert_eq!(
        pk_identity(&7u32.to_be_bytes(), surrogate).as_deref(),
        Some("7")
    );
}

#[test]
fn a_text_key_resolves_to_itself() {
    assert_eq!(
        pk_identity(b"lonely", Surrogate::new(7)).as_deref(),
        Some("lonely")
    );
}

#[test]
fn a_non_utf8_key_resolves_to_nothing() {
    assert_eq!(pk_identity(&[0xff, 0xfe], Surrogate::new(7)), None);
}
