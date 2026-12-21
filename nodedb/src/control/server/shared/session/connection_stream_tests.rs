use futures::StreamExt;

use super::*;
use crate::control::server::shared::session::ConnectionId;

fn client(origin_node: u64, raw: u64) -> RequestStream {
    RequestStream::client(origin_node, ConnectionId::new(raw).expect("non-zero id"))
}

#[tokio::test]
async fn a_connection_scope_names_its_stream() {
    let stream = scoped(client(1, 7), async { current() }).await;
    assert_eq!(stream, client(1, 7));
}

#[tokio::test]
async fn work_outside_a_connection_is_internal() {
    assert_eq!(current(), RequestStream::Internal);
}

#[tokio::test]
async fn an_inner_scope_names_the_inner_connection() {
    let stream = scoped(client(1, 1), scoped(client(1, 2), async { current() })).await;
    assert_eq!(stream, client(1, 2));
}

#[tokio::test]
async fn an_internal_scope_hides_the_outer_connection() {
    let stream = scoped(
        client(1, 1),
        scoped(RequestStream::Internal, async { current() }),
    )
    .await;
    assert_eq!(stream, RequestStream::Internal);
}

/// A body built inside a scope and polled outside it keeps the stream.
#[tokio::test]
async fn a_carried_body_polls_on_the_stream_it_was_built_in() {
    let body = scoped(client(2, 9), async {
        carry_current(futures::stream::poll_fn(|_| {
            std::task::Poll::Ready(Some(current()))
        }))
    })
    .await;
    let mut body = Box::pin(body);
    assert_eq!(current(), RequestStream::Internal);
    assert_eq!(body.next().await, Some(client(2, 9)));
}
