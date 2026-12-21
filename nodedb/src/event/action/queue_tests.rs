use super::super::record::{ActionContext, ActionId, ActionPayload};
use super::*;
use nodedb_types::DatabaseId;

fn action(trigger: &str, lsn: u64) -> FailedAction {
    FailedAction {
        key: ActionKey {
            source_lsn: lsn,
            source_sequence: 1,
            source_vshard: 0,
            action: ActionId::TriggerRow {
                trigger_name: trigger.into(),
            },
        },
        payload: ActionPayload::TriggerRow {
            operation: "INSERT".into(),
            new_fields: None,
            old_fields: None,
        },
        context: ActionContext {
            database_id: DatabaseId::DEFAULT,
            tenant_id: 1,
            collection: "orders".into(),
            row_id: "order-1".into(),
            cascade_depth: 0,
        },
        attempts: 0,
        last_error: "timeout".into(),
    }
}

fn due_now(queue: &mut ActionRetryQueue) {
    for queued in queue.queue.iter_mut() {
        queued.next_retry_at = Instant::now();
    }
}

/// A DLQ requeue resolves its entry only on a durable hold.
#[test]
fn enqueue_reports_whether_the_store_holds_the_action() {
    assert!(!ActionRetryQueue::in_memory().enqueue(action("audit", 10)));
    let dir = tempfile::tempdir().expect("tempdir");
    let mut queue = ActionRetryQueue::open(dir.path(), 0).expect("open");
    assert!(queue.enqueue(action("audit", 10)));
}

#[test]
fn backoff_doubles_and_caps() {
    assert_eq!(compute_backoff(1), Duration::from_millis(100));
    assert_eq!(compute_backoff(2), Duration::from_millis(200));
    assert_eq!(compute_backoff(5), Duration::from_millis(1600));
    assert!(compute_backoff(30) <= MAX_BACKOFF);
}

#[test]
fn enqueue_counts_the_attempt_and_drains_when_due() {
    let mut queue = ActionRetryQueue::in_memory();
    queue.enqueue(action("audit", 10));
    due_now(&mut queue);
    let (ready, exhausted) = queue.drain_due();
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].attempts, 1);
    assert!(exhausted.is_empty());
}

#[test]
fn re_enqueueing_the_same_action_updates_it_rather_than_duplicating() {
    let mut queue = ActionRetryQueue::in_memory();
    queue.enqueue(action("audit", 10));
    let mut second = action("audit", 10);
    second.attempts = 1;
    queue.enqueue(second);
    assert_eq!(queue.len(), 1, "one action, one entry");
    due_now(&mut queue);
    let (ready, _) = queue.drain_due();
    assert_eq!(ready[0].attempts, 2);
}

#[test]
fn different_actions_of_one_write_queue_separately() {
    let mut queue = ActionRetryQueue::in_memory();
    queue.enqueue(action("audit", 10));
    queue.enqueue(action("notify", 10));
    assert_eq!(queue.len(), 2);
}

#[test]
fn the_same_action_from_a_later_write_queues_separately() {
    let mut queue = ActionRetryQueue::in_memory();
    queue.enqueue(action("audit", 10));
    queue.enqueue(action("audit", 11));
    assert_eq!(queue.len(), 2);
}

#[test]
fn an_action_out_of_attempts_is_reported_exhausted() {
    let mut queue = ActionRetryQueue::in_memory();
    let mut spent = action("audit", 10);
    spent.attempts = DEFAULT_MAX_RETRIES;
    queue.enqueue(spent);
    due_now(&mut queue);
    let (ready, exhausted) = queue.drain_due();
    assert!(ready.is_empty());
    assert_eq!(exhausted.len(), 1);
}

#[test]
fn an_action_behind_a_longer_backoff_still_drains_when_due() {
    let mut queue = ActionRetryQueue::in_memory();
    let mut spent = action("audit", 10);
    spent.attempts = DEFAULT_MAX_RETRIES;
    queue.hold_exhausted(spent);
    queue.enqueue(action("notify", 11));
    queue.queue[1].next_retry_at = Instant::now();
    let (ready, exhausted) = queue.drain_due();
    assert_eq!(ready.len(), 1, "a later entry is not blocked by the head");
    assert!(exhausted.is_empty());
    assert_eq!(queue.len(), 1);
}

#[test]
fn an_exhausted_action_stays_durable_until_the_dlq_takes_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let key = action("audit", 10).key.clone();
    {
        let mut queue = ActionRetryQueue::open(dir.path(), 0).expect("open");
        let mut spent = action("audit", 10);
        spent.attempts = DEFAULT_MAX_RETRIES - 1;
        queue.enqueue(spent);
        due_now(&mut queue);
        let (_, exhausted) = queue.drain_due();
        assert_eq!(exhausted.len(), 1);
        // The DLQ refused it: the queue keeps it.
        queue.hold_exhausted(exhausted.into_iter().next().expect("one"));
        assert_eq!(queue.len(), 1);
    }
    {
        let mut queue = ActionRetryQueue::open(dir.path(), 0).expect("reopen");
        assert_eq!(queue.len(), 1, "a restart re-offers it to the DLQ");
        queue.complete(&key);
    }
    let reopened = ActionRetryQueue::open(dir.path(), 0).expect("reopen");
    assert_eq!(reopened.len(), 0, "once the DLQ takes it, it is gone");
}

#[test]
fn a_core_with_no_pending_actions_creates_no_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let queue = ActionRetryQueue::for_core(dir.path(), 0);
    assert_eq!(queue.len(), 0);
    assert!(
        !ActionStore::path_for(dir.path(), 0).exists(),
        "startup must not pay for a store no action has needed yet"
    );
}

#[test]
fn the_first_queued_action_creates_the_store() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        // redb holds an exclusive lock on the file, so the writer must be
        // gone before another queue can open it. One queue per core in a
        // single process is the only arrangement production uses.
        let mut queue = ActionRetryQueue::for_core(dir.path(), 0);
        queue.enqueue(action("audit", 10));
        assert!(ActionStore::path_for(dir.path(), 0).exists());
    }

    let reopened = ActionRetryQueue::for_core(dir.path(), 0);
    assert_eq!(reopened.len(), 1);
}

#[test]
fn a_durable_queue_restores_pending_actions() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let mut queue = ActionRetryQueue::open(dir.path(), 0).expect("open");
        queue.enqueue(action("audit", 10));
        queue.enqueue(action("notify", 10));
    }
    let reopened = ActionRetryQueue::open(dir.path(), 0).expect("reopen");
    assert_eq!(reopened.len(), 2, "a restart must not lose pending actions");
}

/// A captured store image placed into another data directory brings the
/// pending actions back, as a snapshot restore does.
#[test]
fn pending_retries_survive_a_restore_of_the_store_image() {
    let source = tempfile::tempdir().expect("tempdir");
    let mut queue = ActionRetryQueue::for_core(source.path(), 0);
    assert_eq!(queue.store_image().expect("image"), None, "no store yet");
    queue.enqueue(action("audit", 10));
    queue.enqueue(action("notify", 11));
    let image = queue
        .store_image()
        .expect("image")
        .expect("a store holds the pending actions");

    let target = tempfile::tempdir().expect("tempdir");
    let path = ActionStore::path_for(target.path(), 0);
    std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
    std::fs::write(&path, image).expect("place image");
    let restored = ActionRetryQueue::for_core(target.path(), 0);
    assert_eq!(restored.len(), 2, "a restore must not lose pending retries");
}

#[test]
fn a_completed_action_does_not_come_back_after_a_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let key = action("audit", 10).key.clone();
    {
        let mut queue = ActionRetryQueue::open(dir.path(), 0).expect("open");
        queue.enqueue(action("audit", 10));
        queue.complete(&key);
    }
    let reopened = ActionRetryQueue::open(dir.path(), 0).expect("reopen");
    assert_eq!(reopened.len(), 0);
}
