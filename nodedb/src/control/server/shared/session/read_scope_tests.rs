use super::super::conn_scope::scoped;
use super::*;

#[tokio::test]
async fn outside_a_scope_reads_are_strong() {
    assert_eq!(current(), ReadConsistency::Strong);
}

#[tokio::test]
async fn a_request_field_applies_for_its_future() {
    let level = with_request_consistency(ReadConsistency::Eventual, async {
        tokio::task::yield_now().await;
        current()
    })
    .await;
    assert_eq!(level, ReadConsistency::Eventual);
    assert_eq!(current(), ReadConsistency::Strong);
}

#[tokio::test]
async fn the_session_value_applies_inside_the_scope() {
    let addr: std::net::SocketAddr = ([127, 0, 0, 1], 5000).into();
    let sessions = Arc::new(SessionStore::new());
    sessions.ensure_session(addr);
    sessions.set_parameter(
        addr,
        super::super::read_consistency::PARAM_KEY.to_string(),
        "eventual".to_string(),
    );
    scoped(async {
        assert_eq!(current(), ReadConsistency::Strong);
        {
            let _scope = enter(&sessions, addr.into());
            assert_eq!(current(), ReadConsistency::Eventual);
        }
        assert_eq!(current(), ReadConsistency::Strong);
    })
    .await;
}
