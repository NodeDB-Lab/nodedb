use super::*;

#[test]
fn inserted_keys_are_found_and_most_others_are_not() {
    let hashes: Vec<KeyHash> = (0..1_000u32).map(|i| key_hash(&i.to_le_bytes())).collect();
    let bloom = KeyBloom::from_hashes(&hashes);
    let bytes: Vec<u8> = bloom.words().iter().flat_map(|w| w.to_le_bytes()).collect();
    let view = BloomView::new(&bytes).unwrap();
    for i in 0..1_000u32 {
        assert!(view.may_contain(&i.to_le_bytes()));
    }
    let false_hits = (1_000..11_000u32)
        .filter(|i| view.may_contain(&i.to_le_bytes()))
        .count();
    assert!(false_hits < 500, "false hits {false_hits}");
}

#[test]
fn a_view_refuses_partial_words() {
    assert!(BloomView::new(&[]).is_none());
    assert!(BloomView::new(&[0; 7]).is_none());
    assert!(BloomView::new(&[0; 8]).is_some());
}
