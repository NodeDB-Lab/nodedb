use super::*;

#[test]
fn a_row_at_the_limit_passes_and_one_byte_more_refuses() {
    let key = b"k";
    let value = vec![0u8; MAX_ROW_IMAGE_BYTES - key.len()];
    KvRowTooLarge::check("cache", key, &value).expect("a row at the limit");
    let over = vec![0u8; MAX_ROW_IMAGE_BYTES];
    let refusal = KvRowTooLarge::check("cache", key, &over).expect_err("refused");
    assert_eq!(refusal.bytes, MAX_ROW_IMAGE_BYTES + 1);
    assert_eq!(refusal.key, "k");
}

#[test]
fn a_long_key_is_cut_in_the_refusal() {
    let key = vec![b'k'; MAX_ROW_IMAGE_BYTES + 1];
    let refusal = KvRowTooLarge::check("cache", &key, b"").expect_err("refused");
    assert_eq!(refusal.key.len(), KEY_SHOWN_BYTES);
}

#[test]
fn an_unbound_write_refuses_before_its_size_is_read() {
    let over = vec![0u8; MAX_ROW_IMAGE_BYTES + 1];
    let refusal =
        KvWriteRefusal::check("cache", b"k", &over, Surrogate::ZERO).expect_err("refused");
    assert!(matches!(refusal, KvWriteRefusal::Unbound(_)), "{refusal:?}");
}

/// A KV value is opaque bytes: one that parses as a map with an integer
/// key stores like any other.
#[test]
fn an_opaque_value_that_looks_like_a_map_is_stored() {
    // {1: "a"}
    let value = [0x81, 0x01, 0xa1, b'a'];
    KvWriteRefusal::check("cache", b"k", &value, Surrogate::new(1)).expect("stored");
}
