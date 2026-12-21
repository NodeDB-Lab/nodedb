use super::*;

fn halt(vshard_id: u32) -> CalvinApplyHalt {
    CalvinApplyHalt {
        vshard_id,
        epoch: 9,
        position: 1,
        reason: "redo_apply_failed",
        step: "redo_apply",
        error: "redo install did not become durable".to_string(),
    }
}

#[test]
fn no_lagging_scheduler_passes() {
    assert_eq!(catch_up_wait(Vec::new(), None), None);
    assert_eq!(catch_up_wait(Vec::new(), Some(&halt(3))), None);
}

#[test]
fn a_lagging_scheduler_waits() {
    assert_eq!(
        catch_up_wait(vec![2, 5], None),
        Some(CatchUpWait::Lagging(vec![2, 5]))
    );
}

#[test]
fn a_halt_on_another_vshard_keeps_waiting() {
    assert_eq!(
        catch_up_wait(vec![2, 5], Some(&halt(3))),
        Some(CatchUpWait::Lagging(vec![2, 5]))
    );
}

#[test]
fn a_halted_lagging_scheduler_fails_at_once() {
    assert_eq!(
        catch_up_wait(vec![2, 5], Some(&halt(5))),
        Some(CatchUpWait::Halted(halt(5)))
    );
}

#[test]
fn a_long_lagging_list_names_the_first_vshards_and_counts_the_rest() {
    let lagging: Vec<u32> = (0..20).collect();
    let text = describe_lagging(&lagging);
    assert!(text.starts_with("vShards 0, 1, 2"), "{text}");
    assert!(text.ends_with("15 and 4 more"), "{text}");
    assert_eq!(describe_lagging(&[7]), "vShards 7");
}

/// A node that runs no scheduler, as a fresh single node does before its
/// first sequenced write, passes at once.
#[tokio::test]
async fn a_node_with_no_scheduler_passes_at_once() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let wal = Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("catch-up.wal"))
            .expect("open wal"),
    );
    let (dispatcher, _data_sides) = crate::bridge::Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).expect("build shared state");
    await_calvin_catch_up(&shared, DataGroupRecoveryTimeout(Duration::from_secs(1)))
        .await
        .expect("no scheduler holds the gate");
}
