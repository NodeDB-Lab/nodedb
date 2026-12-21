use std::sync::Arc;

use crate::types::DatabaseId;

use super::*;

#[test]
fn an_unqualified_event_counts_as_unrouted() {
    let mut event = crate::event::test_utils::write_event_in(DatabaseId::new(7), "orders");
    let before = unrouted_events();
    assert_eq!(
        event.routed_collection(UnroutedConsumer::Pipeline),
        Some("orders")
    );

    event.collection = Arc::from("orders");
    assert_eq!(event.routed_collection(UnroutedConsumer::Pipeline), None);
    assert!(unrouted_events() > before);
}
