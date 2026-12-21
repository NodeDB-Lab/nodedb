use nodedb_cluster::DescriptorKind;

use super::*;

#[test]
fn a_full_queue_drops_the_request_without_blocking() {
    let releaser = LeaseReleaser::default();
    for token in 0..QUEUE_CAPACITY as u64 {
        releaser.submit(ReleaseRequest::DdlPrepare { token });
    }
    releaser.submit(ReleaseRequest::DdlPrepare { token: u64::MAX });
    let mut rx = releaser.take_receiver().expect("receiver");
    let mut queued = 0;
    while let Ok(request) = rx.try_recv() {
        assert_ne!(request, ReleaseRequest::DdlPrepare { token: u64::MAX });
        queued += 1;
    }
    assert_eq!(queued, QUEUE_CAPACITY);
    assert!(releaser.take_receiver().is_none());
}

fn drain_end(name: &str) -> ReleaseRequest {
    ReleaseRequest::DrainEnd {
        descriptor_id: DescriptorId::new(0, 7, DescriptorKind::Collection, name),
        owner: DrainOwner::Ddl,
    }
}

/// A drain has no expiry, so a full queue must not lose its end.
#[test]
fn a_full_queue_keeps_a_drain_end_in_the_backlog() {
    let releaser = LeaseReleaser::default();
    for token in 0..QUEUE_CAPACITY as u64 {
        releaser.submit(ReleaseRequest::DdlPrepare { token });
    }

    releaser.submit(drain_end("orders"));
    releaser.submit(drain_end("orders"));

    let held = releaser.backlog.take();
    assert_eq!(held.len(), 1, "one drain holds one entry");
    assert!(held.iter().any(|(id, _)| id.name == "orders"));
}

/// A stopped task leaves no end waiting for a sweep that never comes.
#[test]
fn a_closed_queue_holds_no_drain_end() {
    let releaser = LeaseReleaser::default();
    drop(releaser.take_receiver());

    releaser.submit(drain_end("orders"));

    assert!(releaser.backlog.take().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_failed_round_keeps_its_first_timer() {
    let mut failed = FailedDrainEnds::default();
    let id = |name: &str| DescriptorId::new(0, 7, DescriptorKind::Collection, name);
    failed.add((id("a"), DrainOwner::Ddl));
    let first = failed.next_retry;

    tokio::time::advance(Duration::from_secs(1)).await;
    failed.add((id("b"), DrainOwner::Ddl));

    assert_eq!(failed.next_retry, first);
    assert_eq!(failed.ends.len(), 2);
}

/// The task ends a drain held in the backlog, with no queue slot involved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_task_ends_a_drain_from_the_backlog() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = &cluster.state;
    let id = DescriptorId::new(0, 7, DescriptorKind::Collection, "backlogged");
    super::super::drain_for_ddl_async(
        state,
        id.clone(),
        3,
        crate::control::metadata_proposer::DEFAULT_DRAIN_TIMEOUT,
        0,
    )
    .await
    .expect("an unleased descriptor drains at once");
    assert!(state.lease_drain.is_draining(&id, 3));

    state
        .lease_runtime
        .releaser
        .backlog
        .hold((id.clone(), DrainOwner::Ddl))
        .expect("the task runs");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while state.lease_drain.is_draining(&id, 3) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a held drain end left its drain in force"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cluster.shutdown().await;
}
