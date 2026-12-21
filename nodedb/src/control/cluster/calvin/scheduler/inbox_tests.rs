use std::time::Duration;

use super::*;

fn refused(text: &str) -> CalvinApplyEvent {
    CalvinApplyEvent::RedoRefused {
        error: text.to_owned(),
    }
}

/// Events leave the inbox in `(epoch, position)` order, whatever order
/// they arrived in.
#[tokio::test]
async fn events_drain_in_position_order() {
    let inbox = CalvinVShardInbox::new(8);
    inbox.push(4, 1, refused("b")).await;
    inbox.push(3, 7, refused("a")).await;
    inbox.push(4, 0, refused("c")).await;
    let keys: Vec<(u64, u32)> = inbox.take_all().into_iter().map(|(k, _)| k).collect();
    assert_eq!(keys, vec![(3, 7), (4, 0), (4, 1)]);
    assert_eq!(inbox.waiting(), 0);
}

/// A push into a full inbox waits until the scheduler takes events.
#[tokio::test]
async fn a_full_inbox_holds_the_push_until_events_leave() {
    let inbox = Arc::new(CalvinVShardInbox::new(1));
    inbox.push(1, 0, refused("first")).await;
    let pushing = {
        let inbox = Arc::clone(&inbox);
        tokio::spawn(async move { inbox.push(1, 1, refused("second")).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!pushing.is_finished(), "the push waits for room");
    assert_eq!(inbox.take_all().len(), 1);
    tokio::time::timeout(Duration::from_secs(5), pushing)
        .await
        .expect("the push finishes once room frees")
        .expect("push task");
    assert_eq!(inbox.waiting(), 1);
}

/// A stopped scheduler's inbox takes nothing, and a waiting push
/// returns.
#[tokio::test]
async fn a_dropped_handle_releases_a_waiting_push() {
    let inboxes = CalvinInboxes::default();
    let handle = inboxes.register(5, 1);
    let inbox = Arc::clone(handle.inbox());
    inbox.push(1, 0, refused("first")).await;
    let pushing = {
        let inbox = Arc::clone(&inbox);
        tokio::spawn(async move { inbox.push(1, 1, refused("second")).await })
    };
    drop(handle);
    tokio::time::timeout(Duration::from_secs(5), pushing)
        .await
        .expect("a closed inbox releases the push")
        .expect("push task");
    assert!(inboxes.get(5).is_none());
}

/// A successor's registration replaces the inbox, and the predecessor's
/// drop leaves it in place.
#[test]
fn a_successor_keeps_its_inbox_when_the_predecessor_drops() {
    let inboxes = CalvinInboxes::default();
    let first = inboxes.register(2, 4);
    let second = inboxes.register(2, 4);
    drop(first);
    let current = inboxes.get(2).expect("the successor's inbox");
    assert!(Arc::ptr_eq(&current, second.inbox()));
}
