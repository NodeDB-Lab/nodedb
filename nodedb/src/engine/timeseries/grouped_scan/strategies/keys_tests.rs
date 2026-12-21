use super::*;

#[test]
fn fx_hash_key_deterministic() {
    let key = vec![1u64, 2, 3, 4];
    assert_eq!(fx_hash_key(&key), fx_hash_key(&key));
    assert_ne!(fx_hash_key(&[1, 2]), fx_hash_key(&[2, 1]));
}
