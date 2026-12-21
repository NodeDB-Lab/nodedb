use super::*;
use crate::types::{DatabaseId, TenantId};

fn queue() -> VectorBuildQueue {
    VectorBuildQueue {
        tx: None,
        rx: None,
        backlog: VecDeque::new(),
        in_flight: HashMap::new(),
        delayed: Vec::new(),
        codec_attempts: HashMap::new(),
        reported_pending: 0,
    }
}

#[test]
fn a_codec_retry_backs_off_and_stops_after_the_last_attempt() {
    let mut q = queue();
    let key: VectorIndexKey = (DatabaseId::DEFAULT, TenantId::new(1), "docs:emb".into());
    let start = Instant::now();
    assert!(q.delay_codec_retry(&key, 0, start));
    assert_eq!(q.delayed[0].due, start + CODEC_RETRY_BASE);
    assert_eq!(q.pending_for(&key), 1, "a delayed retry is pending");

    q.release_due(start);
    assert!(q.backlog.is_empty(), "the retry waits out its backoff");
    q.release_due(start + CODEC_RETRY_BASE);
    assert_eq!(
        q.backlog.front().map(|j| j.kind),
        Some(BuildJobKind::Rebuild { base_id: 0 })
    );
    assert!(q.delayed.is_empty());

    q.backlog.clear();
    for _ in 1..MAX_CODEC_RETRIES {
        assert!(q.delay_codec_retry(&key, 0, start));
    }
    assert!(
        q.delayed[0].due <= start + CODEC_RETRY_MAX,
        "the backoff is bounded"
    );
    assert!(
        !q.delay_codec_retry(&key, 0, start),
        "the last attempt is spent"
    );
    q.codec_built(&key, 0);
    assert!(q.delay_codec_retry(&key, 0, start), "a built codec resets");
}
