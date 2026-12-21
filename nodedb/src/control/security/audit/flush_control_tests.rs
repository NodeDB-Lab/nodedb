use std::sync::Arc;
use std::time::Instant;

use super::*;

#[test]
fn request_is_taken_once() {
    let control = AuditFlushControl::default();
    assert!(!control.take_flush_request());
    control.request_flush();
    assert!(control.take_flush_request());
    assert!(!control.take_flush_request());
}

#[test]
fn request_before_wait_wakes_the_waiter() {
    let control = AuditFlushControl::default();
    control.request_flush();
    let start = Instant::now();
    // A request made before the wait is not lost.
    control.wait_for_flush_request(Duration::from_secs(30));
    assert!(start.elapsed() < Duration::from_secs(5));
    assert!(control.take_flush_request());
}

#[test]
fn a_request_wakes_the_executor() {
    let control = Arc::new(AuditFlushControl::default());
    let executor = {
        let control = Arc::clone(&control);
        std::thread::spawn(move || {
            let start = Instant::now();
            control.wait_for_flush_request(Duration::from_secs(30));
            start.elapsed()
        })
    };
    std::thread::sleep(Duration::from_millis(20));
    control.request_flush();
    let waited = executor.join().expect("executor thread");
    assert!(waited < Duration::from_secs(5), "waited {waited:?}");
}

#[test]
fn await_without_executor_returns_at_once() {
    let control = AuditFlushControl::default();
    control.set_backpressure_wait(Duration::from_secs(30));
    let start = Instant::now();
    assert!(!control.await_flush());
    assert!(start.elapsed() < Duration::from_secs(5));
}

#[test]
fn await_returns_when_the_executor_flushes() {
    let control = Arc::new(AuditFlushControl::default());
    control.attach_executor();
    control.set_backpressure_wait(Duration::from_secs(30));
    let executor = {
        let control = Arc::clone(&control);
        std::thread::spawn(move || {
            while !control.take_flush_request() {
                std::thread::yield_now();
            }
            control.note_flush_completed();
        })
    };
    assert!(
        control.await_flush(),
        "the waiter must see the flush finish"
    );
    executor.join().expect("executor thread");
}

#[test]
fn await_times_out_when_the_executor_is_stuck() {
    let control = AuditFlushControl::default();
    control.attach_executor();
    control.set_backpressure_wait(Duration::from_millis(50));
    let start = Instant::now();
    assert!(
        !control.await_flush(),
        "a stuck executor must not hold the recorder"
    );
    assert!(start.elapsed() >= Duration::from_millis(50));
    assert!(
        control.take_flush_request(),
        "the wait must still request a flush"
    );
}
