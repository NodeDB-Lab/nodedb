use super::*;
use crate::control::server::shared::session::{ConnectionId, ConnectionMetadata};

fn id(value: u64) -> ConnectionId {
    ConnectionId::new(value).unwrap_or_else(|_| unreachable!())
}

#[test]
fn disconnect_cleanup_is_exact_id_and_uses_stored_tenant() {
    let sessions = SessionStore::new();
    let bus = NotifyBus::new(8);
    let peer = "127.0.0.1:6000".parse().unwrap_or_else(|_| unreachable!());
    let local_one = "127.0.0.1:5432".parse().unwrap_or_else(|_| unreachable!());
    let local_two = "127.0.0.2:5432".parse().unwrap_or_else(|_| unreachable!());
    let first = id(1);
    let second = id(2);
    assert!(
        sessions
            .register_connection(
                first,
                ConnectionMetadata {
                    peer_addr: peer,
                    local_addr: local_one
                }
            )
            .is_ok()
    );
    assert!(
        sessions
            .register_connection(
                second,
                ConnectionMetadata {
                    peer_addr: peer,
                    local_addr: local_two
                }
            )
            .is_ok()
    );
    let database = DatabaseId::new(1);
    sessions.listen_channel(first, database, TenantId::new(10), "orders", &bus);
    sessions.listen_channel(second, database, TenantId::new(20), "orders", &bus);
    assert_eq!(bus.subscription_count(), 2);
    sessions.cleanup_listen_on_disconnect(first.into(), &bus);
    assert_eq!(bus.subscription_count(), 1);
    assert!(sessions.has_listen_subscriptions(second));
    sessions.cleanup_listen_on_disconnect(second.into(), &bus);
    assert_eq!(bus.subscription_count(), 0);
}
