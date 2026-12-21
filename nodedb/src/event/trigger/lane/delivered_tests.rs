use super::*;

#[test]
fn a_consumer_owes_every_event_until_its_boot_catch_up() {
    let delivered = DeliveredEvents::new(1);
    delivered.note_taken(0, 4);
    assert!(!delivered.delivered_through(&[0]));
    delivered.note_caught_up(0);
    assert!(delivered.delivered_through(&[4]));
    assert!(!delivered.delivered_through(&[5]));
}

#[test]
fn a_drop_owes_its_events_until_the_catch_up() {
    let delivered = DeliveredEvents::new(1);
    delivered.note_caught_up(0);
    delivered.note_taken(0, 3);
    delivered.note_dropped(0, 4);
    delivered.note_taken(0, 9);
    assert!(delivered.delivered_through(&[3]));
    assert!(!delivered.delivered_through(&[4]));
    delivered.note_caught_up(0);
    assert!(delivered.delivered_through(&[9]));
}

#[tokio::test]
async fn a_wait_ends_once_every_core_passed_its_counter() {
    let delivered = DeliveredEvents::new(2);
    delivered.note_caught_up(0);
    delivered.note_caught_up(1);
    delivered.note_taken(0, 9);
    assert!(
        !delivered
            .wait_through(&[5, 5], Duration::from_millis(10))
            .await
    );
    delivered.note_taken(1, 5);
    assert!(
        delivered
            .wait_through(&[5, 5], Duration::from_millis(10))
            .await
    );
}
