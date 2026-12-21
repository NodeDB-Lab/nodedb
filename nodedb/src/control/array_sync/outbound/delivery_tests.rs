use super::*;

fn frame(bytes: Vec<u8>) -> ArrayFrame {
    ArrayFrame::new("arr", bytes)
}

#[tokio::test]
async fn register_and_receive() {
    let reg = ArrayDeliveryRegistry::new();
    let mut rx = reg.register("s1".into());
    assert!(reg.enqueue("s1", frame(vec![1, 2, 3])));
    let received = rx.recv().await.expect("should receive frame");
    assert_eq!(received, frame(vec![1, 2, 3]));
}

#[tokio::test]
async fn unregister_drops_sender() {
    let reg = ArrayDeliveryRegistry::new();
    let mut rx = reg.register("s1".into());
    reg.unregister("s1");
    // After unregister, the sender is dropped; channel is closed.
    assert!(!reg.enqueue("s1", frame(vec![9]))); // Session is gone.
    // rx.recv() returns None because sender was dropped on unregister.
    assert_eq!(rx.recv().await, None);
}

#[test]
fn enqueue_unknown_session_fails() {
    let reg = ArrayDeliveryRegistry::new();
    assert!(!reg.enqueue("ghost", frame(vec![0])));
    assert_eq!(reg.frames_dropped.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn a_released_session_accepts_frames_again() {
    let reg = ArrayDeliveryRegistry::with_test_capacity(1);
    let mut rx = reg.register("s1".into());

    assert!(reg.enqueue("s1", frame(vec![1])));
    assert!(!reg.enqueue("s1", frame(vec![2])));
    assert!(reg.is_lagged("s1"));
    let LaggedArrays::Arrays(lagged) = reg.lagged_arrays("s1") else {
        panic!("the refused array is recorded");
    };
    assert_eq!(lagged, vec!["arr".to_string()]);
    assert_eq!(rx.recv().await, Some(frame(vec![1])));

    reg.release_lagged("s1", &lagged);
    assert!(!reg.is_lagged("s1"));
    assert!(reg.enqueue("s1", frame(vec![3])));
    assert_eq!(rx.recv().await, Some(frame(vec![3])));
}

#[test]
fn a_frame_refused_while_lagged_records_its_array() {
    let reg = ArrayDeliveryRegistry::with_test_capacity(1);
    let _rx = reg.register("s1".into());
    assert!(reg.enqueue("s1", frame(vec![1])));
    assert!(!reg.enqueue("s1", frame(vec![2])));
    assert!(!reg.enqueue("s1", ArrayFrame::new("other", vec![3])));
    let LaggedArrays::Arrays(mut lagged) = reg.lagged_arrays("s1") else {
        panic!("the refused arrays are recorded");
    };
    lagged.sort();
    assert_eq!(lagged, vec!["arr".to_string(), "other".to_string()]);
}

#[tokio::test]
async fn full_channel_lags_session_and_rejects_later_frames() {
    let reg = ArrayDeliveryRegistry::with_test_capacity(1);
    let mut rx = reg.register("s1".into());

    assert!(reg.enqueue("s1", frame(vec![1])));
    assert!(!reg.enqueue("s1", frame(vec![2])));
    assert_eq!(rx.recv().await, Some(frame(vec![1])));
    assert!(!reg.enqueue("s1", frame(vec![3])));
    assert!(rx.try_recv().is_err());

    reg.unregister("s1");
    let mut rx = reg.register("s1".into());
    assert!(reg.enqueue("s1", frame(vec![4])));
    assert_eq!(rx.recv().await, Some(frame(vec![4])));
}
