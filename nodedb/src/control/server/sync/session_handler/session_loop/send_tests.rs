use std::pin::Pin;
use std::task::{Context, Poll};

use super::*;

/// A sink whose client never takes a byte.
struct StalledSink;

impl Sink<Message> for StalledSink {
    type Error = std::io::Error;

    fn poll_ready(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Pending
    }

    fn start_send(self: Pin<&mut Self>, _item: Message) -> Result<(), Self::Error> {
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Pending
    }

    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Pending
    }
}

fn message() -> Message {
    Message::Binary(vec![1, 2, 3].into())
}

#[tokio::test(start_paused = true)]
async fn stalled_send_ends_on_kill() {
    let (kill_tx, kill_rx) = tokio::sync::oneshot::channel::<()>();
    let started = tokio::time::Instant::now();
    let mut sink = StalledSink;
    let send = tokio::spawn(async move { send_racing(&mut sink, kill_rx, message()).await });
    tokio::task::yield_now().await;
    assert!(
        !send.is_finished(),
        "a stalled send waits while the session lives"
    );

    kill_tx.send(()).expect("kill");
    let sent = send.await.expect("send task");
    assert!(!sent, "a killed session's send fails");
    assert!(
        started.elapsed() < SEND_TIMEOUT,
        "the kill ends the send, not the timeout"
    );
}

#[tokio::test(start_paused = true)]
async fn stalled_send_ends_at_the_timeout() {
    let mut sink = StalledSink;
    let started = tokio::time::Instant::now();
    let sent = send_racing(&mut sink, std::future::pending::<()>(), message()).await;
    assert!(!sent, "a send the client never takes fails");
    assert!(started.elapsed() >= SEND_TIMEOUT);
}

#[tokio::test(start_paused = true)]
async fn ready_kill_wins_over_a_ready_send() {
    let (mut tx, _rx) = futures::channel::mpsc::channel::<Message>(4);
    let sent = send_racing(&mut tx, std::future::ready(()), message()).await;
    assert!(!sent, "a session already killed sends nothing");
}

#[tokio::test(start_paused = true)]
async fn ready_sink_sends() {
    let (mut tx, mut rx) = futures::channel::mpsc::channel::<Message>(4);
    let sent = send_racing(&mut tx, std::future::pending::<()>(), message()).await;
    assert!(sent);
    assert_eq!(futures::StreamExt::next(&mut rx).await, Some(message()));
}
