use super::*;
use std::time::Instant;

fn wait_until_finished(handle: Option<&std::thread::JoinHandle<()>>) {
    let h = handle.expect("expected live slot");
    let deadline = Instant::now() + Duration::from_secs(2);
    while !h.is_finished() {
        assert!(Instant::now() < deadline, "thread did not finish within 2s");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn reap_finished_cores_returns_empty_while_threads_are_alive() {
    let (tx0, rx0) = std::sync::mpsc::channel::<()>();
    let (tx1, rx1) = std::sync::mpsc::channel::<()>();
    let mut handles = vec![
        Some(std::thread::spawn(move || {
            let _ = rx0.recv();
        })),
        Some(std::thread::spawn(move || {
            let _ = rx1.recv();
        })),
    ];

    let reports = reap_finished_cores(&mut handles);
    assert!(reports.is_empty());
    assert!(handles[0].is_some());
    assert!(handles[1].is_some());

    drop(tx0);
    drop(tx1);
    for slot in &mut handles {
        if let Some(h) = slot.take() {
            h.join().expect("clean thread exit");
        }
    }
}

#[test]
fn reap_finished_cores_reaps_panicking_thread_once_and_is_idempotent() {
    let mut handles = vec![Some(std::thread::spawn(|| {
        panic!("boom on core 0");
    }))];

    wait_until_finished(handles[0].as_ref());

    let reports = reap_finished_cores(&mut handles);
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].core_id, 0);
    assert_eq!(reports[0].cause, "thread_panicked");
    assert!(
        reports[0].detail.contains("boom on core 0"),
        "unexpected detail: {}",
        reports[0].detail
    );
    assert!(handles[0].is_none());

    let second = reap_finished_cores(&mut handles);
    assert!(second.is_empty());
}

#[test]
fn reap_finished_cores_reaps_cleanly_exiting_thread_once() {
    let (tx0, rx0) = std::sync::mpsc::channel::<()>();
    let mut handles = vec![
        Some(std::thread::spawn(move || {
            let _ = rx0.recv();
        })),
        Some(std::thread::spawn(|| {})),
    ];

    wait_until_finished(handles[1].as_ref());

    let reports = reap_finished_cores(&mut handles);
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].core_id, 1);
    assert_eq!(reports[0].cause, "thread_exited");
    assert_eq!(
        reports[0].detail,
        "data plane core thread exited unexpectedly"
    );
    assert!(handles[0].is_some());
    assert!(handles[1].is_none());

    let second = reap_finished_cores(&mut handles);
    assert!(second.is_empty());

    drop(tx0);
    if let Some(h) = handles[0].take() {
        h.join().expect("clean thread exit");
    }
}
