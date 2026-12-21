use super::*;
use nodedb_array::sync::replica_id::ReplicaId;

fn hlc(ms: u64) -> Hlc {
    Hlc::new(ms, 0, ReplicaId::new(1)).unwrap()
}

#[tokio::test]
async fn no_trigger_when_cursor_at_boundary() {
    let reg = ArrayDeliveryRegistry::new();
    let mut rx = reg.register("s1".into());
    let fired = check_and_trigger("s1", "arr", hlc(100), hlc(100), &reg);
    assert!(!fired);
    // Channel should be empty.
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn triggers_when_cursor_below_boundary() {
    let reg = ArrayDeliveryRegistry::new();
    let mut rx = reg.register("s1".into());
    let fired = check_and_trigger("s1", "arr", hlc(50), hlc(100), &reg);
    assert!(fired);
    // A frame should be enqueued.
    let frame = rx.try_recv().expect("frame should be enqueued");
    assert!(!frame.bytes.is_empty());
    assert_eq!(frame.array, "arr");
}
