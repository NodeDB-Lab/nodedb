use super::restore_id_of;

#[test]
fn one_envelope_has_one_nonzero_restore_id() {
    let a = restore_id_of(b"envelope a");
    assert_eq!(a, restore_id_of(b"envelope a"));
    assert_ne!(a, restore_id_of(b"envelope b"));
    assert_ne!(restore_id_of(b""), 0);
}
