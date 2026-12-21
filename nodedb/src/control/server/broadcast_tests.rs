use super::broadcast_call_count;

#[test]
fn call_count_readable() {
    let before = broadcast_call_count();
    assert!(before < u64::MAX);
}
