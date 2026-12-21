use super::*;

#[tokio::test]
async fn waiting_holds_the_item_for_the_next_take() {
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    let mut queue = OutboundQueue::default();
    queue.attach(rx);
    tx.send(1).await.expect("send");
    tx.send(2).await.expect("send");

    assert_eq!(queue.wait().await, QueueWake::Ready);
    assert_eq!(queue.next(), Some(1));
    assert_eq!(queue.next(), Some(2));
    assert_eq!(queue.next(), None);
}

#[tokio::test]
async fn items_queued_before_the_end_have_lower_positions() {
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let mut queue = OutboundQueue::default();
    queue.attach(rx);
    for item in [10, 11, 12] {
        tx.send(item).await.expect("send");
    }
    assert_eq!(queue.wait().await, QueueWake::Ready);

    let end = queue.end();
    assert_eq!(end, 3);
    tx.send(13).await.expect("send");

    let positioned: Vec<(u64, i32)> = std::iter::from_fn(|| queue.next_positioned()).collect();
    assert_eq!(positioned, vec![(0, 10), (1, 11), (2, 12), (3, 13)]);
    assert!(
        positioned
            .iter()
            .all(|(at, item)| (*at < end) == (*item < 13)),
        "an item sent after the end lands at or past it"
    );
}

#[tokio::test]
async fn closed_producer_detaches_the_queue() {
    let (tx, rx) = tokio::sync::mpsc::channel::<u8>(1);
    let mut queue = OutboundQueue::default();
    queue.attach(rx);
    drop(tx);

    assert_eq!(queue.wait().await, QueueWake::Closed);
    assert!(!queue.is_attached());
}

#[tokio::test]
async fn detached_queue_never_wakes() {
    let mut queue = OutboundQueue::<u8>::default();
    let waited = tokio::time::timeout(std::time::Duration::from_millis(20), queue.wait()).await;
    assert!(waited.is_err());
}
