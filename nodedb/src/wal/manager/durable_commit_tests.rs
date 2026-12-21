use super::*;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::NO_APPLY_KEY;

fn open_wal(dir: &std::path::Path) -> WalManager {
    WalManager::open_for_testing(&dir.join("test.wal")).expect("open wal")
}

#[tokio::test]
async fn wait_durable_makes_appended_record_durable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let lsn = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            b"payload",
        )
        .expect("append");
    wal.wait_durable(lsn).await.expect("wait_durable");
    assert!(wal.durable_lsn.load(Acquire) >= lsn.as_u64());
}

#[tokio::test]
async fn leader_fsync_is_recorded_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let metrics = std::sync::Arc::new(crate::control::metrics::SystemMetrics::new());
    wal.set_fsync_metrics(std::sync::Arc::clone(&metrics));
    let lsn = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            b"payload",
        )
        .expect("append");
    wal.wait_durable(lsn).await.expect("wait_durable");
    wal.wait_durable(lsn).await.expect("fast path");
    assert_eq!(
        metrics
            .wal_fsync_count
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
}

#[tokio::test]
async fn wait_durable_fast_path_when_already_durable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let lsn = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            b"payload",
        )
        .expect("append");
    wal.wait_durable(lsn).await.expect("first");
    // Second call is the fast path — no further fsync required.
    wal.wait_durable(lsn).await.expect("second");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_waiters_coalesce() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(open_wal(dir.path()));
    let mut lsns = Vec::new();
    for _ in 0..16 {
        lsns.push(
            wal.appender(NO_APPLY_KEY)
                .with_event_source(crate::event::EventSource::User)
                .append_put(
                    TenantId::new(1),
                    VShardId::new(0),
                    DatabaseId::DEFAULT,
                    b"payload",
                )
                .expect("append"),
        );
    }
    let max = *lsns.iter().max().expect("nonempty");
    let mut handles = Vec::new();
    for lsn in lsns {
        let wal = std::sync::Arc::clone(&wal);
        handles.push(tokio::spawn(async move {
            wal.wait_durable(lsn).await.expect("wait_durable");
        }));
    }
    for h in handles {
        h.await.expect("join");
    }
    assert!(wal.durable_lsn.load(Acquire) >= max.as_u64());
}

#[cfg(feature = "failpoints")]
#[tokio::test]
async fn wait_durable_out_of_space_flips_wal_read_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let lsn = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            b"payload",
        )
        .expect("append");

    let _fail = crate::fail_point::FailGuard::fail("wal::flush_out_of_space", "device full");
    let err = wal
        .wait_durable(lsn)
        .await
        .expect_err("wait_durable must surface OutOfSpace");
    assert!(matches!(
        err,
        crate::Error::Wal(nodedb_wal::WalError::OutOfSpace { .. })
    ));
    assert!(wal.is_read_only());
    assert!(wal.read_only_detail().is_some());
}
