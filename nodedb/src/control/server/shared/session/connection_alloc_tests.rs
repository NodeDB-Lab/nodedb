use super::*;

#[test]
fn allocation_is_nonzero_and_unique() {
    let allocator = ConnectionIdAllocator::new();
    assert_eq!(allocator.allocate().unwrap().get(), 1);
    assert_eq!(allocator.allocate().unwrap().get(), 2);
}

/// pgwire and native accepts both draw from the allocator on
/// `SharedState`. Interleaved accepts of the two protocols never share
/// an id.
#[tokio::test]
async fn pgwire_and_native_connections_draw_distinct_ids() {
    let directory = tempfile::tempdir().expect("temporary WAL directory");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&directory.path().join("ids.wal"))
            .expect("test WAL"),
    );
    let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 8);
    let state = crate::control::state::SharedState::new(dispatcher, wal).expect("state");
    let mut pgwire = Vec::new();
    let mut native = Vec::new();
    for _ in 0..4 {
        pgwire.push(state.connection_ids.allocate().expect("pgwire id"));
        native.push(state.connection_ids.allocate().expect("native id"));
    }
    assert!(
        pgwire.iter().all(|id| !native.contains(id)),
        "a pgwire id never names a native connection"
    );
    let mut all: Vec<_> = pgwire.iter().chain(&native).copied().collect();
    all.sort();
    all.dedup();
    assert_eq!(all.len(), 8, "every connection id is distinct");
}

#[test]
fn allocation_refuses_to_wrap() {
    let allocator = ConnectionIdAllocator {
        next: AtomicU64::new(u64::MAX),
    };
    assert_eq!(
        allocator.allocate(),
        Err(ConnectionAllocationError::Exhausted)
    );
}
