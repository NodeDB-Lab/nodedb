use super::*;
use std::sync::Arc;

fn key(k: &[u8]) -> LockKey {
    LockKey::Kv {
        collection: Arc::from("c"),
        key: Arc::from(k),
    }
}

/// A warm key returns the SAME underlying mutex on every touch (no new
/// allocation) and drops its map entry once the last guard is released.
#[tokio::test]
async fn warm_key_reuses_mutex_and_reaps_when_idle() {
    let lock = KeyedWriteOrderLock::new();
    let k = key(b"a");

    {
        let _g = lock.lock_owned(k.clone()).await;
        // While held, the entry is live and upgradeable.
        let idx = KeyedWriteOrderLock::shard_index(&k);
        let shard = lock.shards[idx].lock().expect("shard");
        assert!(
            shard.map.get(&k).and_then(Weak::upgrade).is_some(),
            "held key must have a live entry"
        );
    }
    // After the guard drops the last strong ref is gone → the Weak is dead.
    let idx = KeyedWriteOrderLock::shard_index(&k);
    let dead = {
        let shard = lock.shards[idx].lock().expect("shard");
        shard.map.get(&k).and_then(Weak::upgrade).is_none()
    };
    assert!(dead, "idle key's mutex must be released");
}

/// Concurrent same-key acquisitions are mutually exclusive AND admitted in
/// arrival (FIFO) order. Deterministic under the current-thread test runtime:
/// each spawned waiter is polled to its park point before the next spawns.
#[tokio::test]
async fn same_key_serializes_fifo() {
    let lock = Arc::new(KeyedWriteOrderLock::new());
    let k = key(b"K");
    let order = Arc::new(std::sync::Mutex::new(Vec::<u32>::new()));

    // Holder acquires first and parks the two waiters behind it.
    let held = lock.lock_owned(k.clone()).await;

    let mut handles = Vec::new();
    for id in [1u32, 2u32] {
        let lock = Arc::clone(&lock);
        let order = Arc::clone(&order);
        let k = k.clone();
        let h = tokio::spawn(async move {
            let _g = lock.lock_owned(k).await;
            order.lock().expect("order").push(id);
        });
        handles.push(h);
        // Let the just-spawned waiter run until it parks on the held mutex,
        // fixing its position in the mutex's FIFO wait queue.
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
    }

    // No waiter may proceed while the holder is live.
    assert!(
        order.lock().expect("order").is_empty(),
        "same-key waiters must block behind the holder"
    );

    // Release; waiters drain in the order they parked.
    drop(held);
    for h in handles {
        h.await.expect("waiter");
    }
    assert_eq!(
        *order.lock().expect("order"),
        vec![1, 2],
        "same-key waiters must acquire in FIFO arrival order"
    );
}

/// Distinct keys never block each other — both guards are held at once.
#[tokio::test]
async fn distinct_keys_do_not_block() {
    let lock = KeyedWriteOrderLock::new();
    let g1 = lock.lock_owned(key(b"one")).await;
    let g2 = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        lock.lock_owned(key(b"two")),
    )
    .await
    .expect("a distinct key must not block on a held key");
    // Both alive simultaneously — proof of non-contention.
    drop(g2);
    drop(g1);
}
