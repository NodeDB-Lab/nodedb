use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;

use super::*;

#[test]
fn concurrent_callers_share_syncs() {
    let commit = Arc::new(GroupCommit::new("test_wal", 0));
    let appended = Arc::new(AtomicU64::new(0));
    let syncs = Arc::new(AtomicUsize::new(0));
    let start = Arc::new(Barrier::new(32));

    let threads: Vec<_> = (0..32)
        .map(|_| {
            let (commit, appended, syncs, start) = (
                Arc::clone(&commit),
                Arc::clone(&appended),
                Arc::clone(&syncs),
                Arc::clone(&start),
            );
            std::thread::spawn(move || {
                start.wait();
                let lsn = appended.fetch_add(1, Ordering::SeqCst) + 1;
                commit.sync_through(lsn, || {
                    let through = appended.load(Ordering::SeqCst);
                    // A slow disk: every other caller appends while this sync runs.
                    std::thread::sleep(Duration::from_millis(30));
                    syncs.fetch_add(1, Ordering::SeqCst);
                    (through, Ok(()))
                })
            })
        })
        .collect();
    for thread in threads {
        thread.join().expect("caller thread").expect("durable");
    }
    let syncs = syncs.load(Ordering::SeqCst);
    assert!(syncs <= 3, "32 callers must share syncs, saw {syncs}");
    assert_eq!(commit.synced(), 32);
}

#[test]
fn a_failed_sync_reaches_every_covered_waiter() {
    let commit = Arc::new(GroupCommit::new("test_wal", 0));
    let appended = Arc::new(AtomicU64::new(0));
    let start = Arc::new(Barrier::new(8));

    let threads: Vec<_> = (0..8)
        .map(|_| {
            let (commit, appended, start) = (
                Arc::clone(&commit),
                Arc::clone(&appended),
                Arc::clone(&start),
            );
            std::thread::spawn(move || {
                start.wait();
                let lsn = appended.fetch_add(1, Ordering::SeqCst) + 1;
                let outcome = commit.sync_through(lsn, || {
                    let through = appended.load(Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(30));
                    (
                        through,
                        Err(crate::Error::Internal {
                            detail: "injected fsync error".into(),
                        }),
                    )
                });
                (lsn, outcome)
            })
        })
        .collect();
    for thread in threads {
        let (lsn, outcome) = thread.join().expect("caller thread");
        assert!(outcome.is_err(), "LSN {lsn} must see the sync error");
    }
    assert_eq!(commit.synced(), 0, "a failed sync makes nothing durable");
}

#[test]
fn a_later_success_does_not_clear_an_earlier_failure() {
    let commit = GroupCommit::new("test_wal", 0);
    commit.note_appended(1);
    commit.note_appended(2);
    let failed = commit.sync_through(2, || {
        (
            2,
            Err(crate::Error::Internal {
                detail: "injected fsync error".into(),
            }),
        )
    });
    assert!(failed.is_err());
    commit.note_appended(3);
    assert!(commit.sync_through(3, || (3, Ok(()))).is_ok());
    assert!(
        commit.sync_through(1, || (3, Ok(()))).is_err(),
        "the caller of LSN 1 must see the sync that covered it"
    );
}

#[test]
fn failures_are_pruned_once_no_caller_can_ask_about_them() {
    let commit = GroupCommit::new("test_wal", 0);
    let failing = || {
        (
            1,
            Err(crate::Error::Internal {
                detail: "injected fsync error".into(),
            }),
        )
    };
    commit.note_appended(1);
    assert!(commit.sync_through(1, failing).is_err());
    assert_eq!(commit.failures_on_record(), 0, "no caller is left to tell");

    // Thousands of failures and successes in turn leave nothing behind.
    for lsn in 2..2_000u64 {
        commit.note_appended(lsn);
        let outcome = if lsn % 2 == 0 {
            commit.sync_through(lsn, || {
                (
                    lsn,
                    Err(crate::Error::Internal {
                        detail: "injected fsync error".into(),
                    }),
                )
            })
        } else {
            commit.sync_through(lsn, || (lsn, Ok(())))
        };
        assert_eq!(outcome.is_err(), lsn % 2 == 0);
        assert_eq!(commit.failures_on_record(), 0);
    }
}

#[test]
fn a_failure_stays_for_an_appender_that_has_not_called_sync_yet() {
    let commit = GroupCommit::new("test_wal", 0);
    commit.note_appended(1);
    commit.note_appended(2);
    let leader = commit.sync_through(2, || {
        (
            2,
            Err(crate::Error::Internal {
                detail: "injected fsync error".into(),
            }),
        )
    });
    assert!(leader.is_err());
    assert_eq!(commit.failures_on_record(), 1);
    assert!(commit.sync_through(1, || (2, Ok(()))).is_err());
    assert_eq!(commit.failures_on_record(), 0);
}

#[test]
fn repeated_failures_of_one_range_keep_one_entry() {
    let commit = GroupCommit::new("test_wal", 0);
    commit.note_appended(1);
    for lsn in 2..50u64 {
        commit.note_appended(lsn);
        assert!(
            commit
                .sync_through(lsn, || {
                    (
                        lsn,
                        Err(crate::Error::Internal {
                            detail: "injected fsync error".into(),
                        }),
                    )
                })
                .is_err()
        );
        assert_eq!(commit.failures_on_record(), 1);
    }
}

#[test]
fn the_error_names_the_engine_it_was_built_with() {
    let commit = GroupCommit::new("other_wal", 0);
    let error = commit
        .sync_through(1, || {
            (
                1,
                Err(crate::Error::Internal {
                    detail: "injected fsync error".into(),
                }),
            )
        })
        .expect_err("the sync failed");
    match error {
        crate::Error::Storage { engine, detail } => {
            assert_eq!(engine, "other_wal");
            assert!(detail.contains("other_wal sync failed"), "{detail}");
        }
        other => panic!("expected a storage error: {other:?}"),
    }
}

#[test]
fn a_leader_panic_releases_the_followers() {
    let commit = GroupCommit::new("test_wal", 0);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        commit.sync_through(1, || panic!("injected sync panic"))
    }));
    assert!(outcome.is_err());
    assert!(
        commit.sync_through(1, || (1, Ok(()))).is_ok(),
        "the next caller must become leader"
    );
}
