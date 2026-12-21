use super::*;

fn due(collection: &str, key: &[u8]) -> DueExpiry {
    DueExpiry {
        database_id: 0,
        tenant_id: 1,
        collection: collection.into(),
        key: key.to_vec(),
        expire_at_ms: 1_500,
    }
}

fn vshard_of(collection: &str) -> VShardId {
    CollectionKey::from_bare(DatabaseId::DEFAULT, collection).vshard()
}

/// One bad collection name stops only its own key.
#[test]
fn an_unusable_entry_is_recorded_and_the_rest_still_batch() {
    let ReapBatches { batches, unusable } = reap_batches(
        vec![due("a", b"k1"), due("a/b/c", b"bad"), due("a", b"k2")],
        |_| true,
    );
    assert_eq!(unusable.len(), 1);
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].1.len(), 2);

    let mut pass = ReapPass::default();
    for error in unusable {
        pass.record_failure(1, error);
    }
    assert_eq!(pass.failed, 1);
    assert!(pass.first_error.is_some());
}

/// Only the vShards this node leads get reaps, one batch per vShard, each
/// mutation naming the expiry the core handed out.
#[test]
fn a_pass_reaps_only_the_vshards_it_leads() {
    let led = vshard_of("a");
    let other = (0..512)
        .map(|i| format!("o{i}"))
        .find(|name| vshard_of(name) != led)
        .expect("a collection on another vShard");
    let ReapBatches { batches, unusable } = reap_batches(
        vec![due("a", b"k1"), due(&other, b"k2"), due("a", b"k3")],
        |vshard| vshard == led,
    );
    assert!(unusable.is_empty());
    assert_eq!(batches.len(), 1);
    let ((_, tenant, vshard), mutations) = &batches[0];
    assert_eq!((*tenant, *vshard), (TenantId::new(1), led));
    assert_eq!(mutations.len(), 2);
    assert!(mutations.iter().all(|m| matches!(
        m,
        KvResolvedMutation::Reap {
            expire_at_ms: 1_500,
            ..
        }
    )));
}

#[test]
fn a_large_due_set_splits_into_bounded_entries() {
    let keys: Vec<DueExpiry> = (0..(REAPS_PER_ENTRY + 1))
        .map(|i| due("a", format!("k{i}").as_bytes()))
        .collect();
    let sizes: Vec<usize> = reap_batches(keys, |_| true)
        .batches
        .iter()
        .map(|(_, m)| m.len())
        .collect();
    assert_eq!(sizes, vec![REAPS_PER_ENTRY, 1]);
}
