use std::future::pending;

use tokio::sync::oneshot;

use super::{AbortOnDropJoinHandle, ConnectionFutureOutcome, isolate_connection_future};

struct AbortSignal(Option<oneshot::Sender<()>>);

impl Drop for AbortSignal {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}

#[tokio::test]
async fn sender_is_aborted_when_guard_is_dropped() {
    let (started_tx, started_rx) = oneshot::channel();
    let (dropped_tx, dropped_rx) = oneshot::channel();
    let sender = AbortOnDropJoinHandle::new(tokio::spawn(async move {
        let _signal = AbortSignal(Some(dropped_tx));
        let _ = started_tx.send(());
        pending::<()>().await;
    }));

    assert!(started_rx.await.is_ok());
    drop(sender);

    assert!(dropped_rx.await.is_ok());
}

#[tokio::test]
async fn cancellation_while_finishing_aborts_sender() {
    let (started_tx, started_rx) = oneshot::channel();
    let (dropped_tx, dropped_rx) = oneshot::channel();
    let sender = AbortOnDropJoinHandle::new(tokio::spawn(async move {
        let _signal = AbortSignal(Some(dropped_tx));
        let _ = started_tx.send(());
        pending::<()>().await;
    }));
    assert!(started_rx.await.is_ok());

    let finishing = tokio::spawn(sender.finish());
    tokio::task::yield_now().await;
    finishing.abort();
    let _ = finishing.await;

    assert!(dropped_rx.await.is_ok());
}

#[tokio::test]
async fn sender_finishes_normally() {
    let (completed_tx, completed_rx) = oneshot::channel();
    let sender = AbortOnDropJoinHandle::new(tokio::spawn(async move {
        let _ = completed_tx.send(());
    }));

    sender.finish().await;

    assert!(completed_rx.await.is_ok());
}

#[tokio::test]
async fn isolation_catches_connection_panic_and_releases_sender() {
    let (started_tx, started_rx) = oneshot::channel();
    let (dropped_tx, dropped_rx) = oneshot::channel();
    let outcome = isolate_connection_future(async move {
        let _sender = AbortOnDropJoinHandle::new(tokio::spawn(async move {
            let _signal = AbortSignal(Some(dropped_tx));
            let _ = started_tx.send(());
            pending::<()>().await;
        }));
        let _ = started_rx.await;
        panic!("simulated websocket connection panic");
    })
    .await;

    assert!(matches!(outcome, ConnectionFutureOutcome::Panicked));
    assert!(dropped_rx.await.is_ok());
}
