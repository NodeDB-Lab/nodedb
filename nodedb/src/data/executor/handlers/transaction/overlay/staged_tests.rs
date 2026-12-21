use super::*;

fn key(coll: &str) -> CollKey {
    (DatabaseId::new(1), TenantId::new(1), coll.to_string())
}

fn id(text: &str) -> RowIdentity {
    RowIdentity::from_user_key(text)
}

fn put(body: &[u8]) -> Option<Staged> {
    Some(Staged::Put(body.to_vec()))
}

fn get(overlay: &TxnOverlay, coll: &CollKey, surrogate: u32) -> Option<Staged> {
    overlay.get(coll, surrogate).unwrap().map(Cow::into_owned)
}

fn get_by_id(overlay: &TxnOverlay, coll: &CollKey, doc: &str) -> Option<Staged> {
    overlay
        .get_by_doc_id(coll, &id(doc))
        .unwrap()
        .map(Cow::into_owned)
}

#[test]
fn empty_overlay_has_no_entries() {
    let overlay = TxnOverlay::new();
    assert!(overlay.is_empty());
    assert_eq!(overlay.len().unwrap(), 0);
    assert_eq!(overlay.hot_bytes(), 0);
    assert!(get(&overlay, &key("users"), 1).is_none());
    assert!(get_by_id(&overlay, &key("users"), "abc").is_none());
    assert_eq!(overlay.iter_for_collection(&key("users")).count(), 0);
}

#[test]
fn insert_put_and_lookup() {
    let mut overlay = TxnOverlay::new();
    overlay
        .insert_put(key("users"), 7, &id("doc-1"), vec![1, 2, 3])
        .unwrap();

    assert!(!overlay.is_empty());
    assert_eq!(overlay.len().unwrap(), 1);
    assert!(overlay.hot_bytes() > 3);
    assert_eq!(get(&overlay, &key("users"), 7), put(&[1, 2, 3]));
    assert_eq!(get_by_id(&overlay, &key("users"), "doc-1"), put(&[1, 2, 3]));
    let collected: Vec<_> = overlay
        .iter_for_collection(&key("users"))
        .collect::<crate::Result<_>>()
        .unwrap();
    assert_eq!(collected.len(), 1);
}

/// A slot touched twice after the marker is reported once, with its value
/// at the marker and its value now. Other collections and earlier
/// mutations are left out.
#[test]
fn slots_touched_since_reports_each_slot_once_with_its_marker_value() {
    let mut overlay = TxnOverlay::new();
    overlay
        .insert_put(key("users"), 1, &id("a"), vec![1])
        .unwrap();
    let marker = overlay.journal_len();
    overlay
        .insert_put(key("users"), 1, &id("a"), vec![2])
        .unwrap();
    overlay
        .insert_put(key("users"), 2, &id("b"), vec![3])
        .unwrap();
    overlay.insert_tombstone(key("users"), 1, &id("a")).unwrap();
    overlay
        .insert_put(key("orders"), 1, &id("x"), vec![4])
        .unwrap();

    let slots = overlay.slots_touched_since(marker, &key("users")).unwrap();

    assert_eq!(slots.len(), 2);
    assert_eq!(slots[0].surrogate, 1);
    assert_eq!(slots[0].doc_id, id("a"));
    assert_eq!(slots[0].before, put(&[1]));
    assert_eq!(slots[0].after, Some(Staged::Tombstone));
    assert_eq!(slots[1].surrogate, 2);
    assert_eq!(slots[1].before, None);
    assert_eq!(slots[1].after, put(&[3]));
}

#[test]
fn insert_tombstone_and_lookup() {
    let mut overlay = TxnOverlay::new();
    overlay
        .insert_tombstone(key("users"), 9, &id("doc-2"))
        .unwrap();

    assert_eq!(get(&overlay, &key("users"), 9), Some(Staged::Tombstone));
}

#[test]
fn bulk_staged_row_is_found_by_the_point_get_identity() {
    // A bulk path keys the row by `RowIdentity::of_stored_row`. A point
    // get carries the plan's resolved identity: the `id` column value.
    // Both must land on the same overlay slot.
    let mut body_obj = HashMap::new();
    body_obj.insert(
        "id".to_string(),
        nodedb_types::Value::String("user-7".into()),
    );
    body_obj.insert(
        "name".to_string(),
        nodedb_types::Value::String("ann".into()),
    );
    let body = nodedb_types::value_to_msgpack(&nodedb_types::Value::Object(body_obj))
        .expect("encode msgpack");
    let storage_key = nodedb_types::StorageKey::for_surrogate(nodedb_types::Surrogate::new(7));
    let bulk_identity = RowIdentity::of_stored_row(&body, None, storage_key);

    let mut overlay = TxnOverlay::new();
    overlay
        .insert_put(key("users"), 7, &bulk_identity, body.clone())
        .unwrap();

    assert_eq!(
        get_by_id(&overlay, &key("users"), "user-7"),
        Some(Staged::Put(body))
    );
    assert_eq!(
        overlay
            .surrogate_for_doc_id(&key("users"), &RowIdentity::from_user_key("user-7"))
            .unwrap(),
        Some(7)
    );
    assert!(
        overlay
            .get_by_doc_id(&key("users"), &storage_key.to_identity())
            .unwrap()
            .is_none(),
        "a row carrying an `id` column is never keyed by its surrogate"
    );
}

// ── KV TTL delta (`StagedTtl`) ──────────────────────────────────────
//
// `KvOp::Expire` / `KvOp::Persist` / `GetTtl` have no SQL or native-DSL
// surface, so these unit tests cover the overlay data structure
// directly: staging, doc-id resolution, `Persist` overriding a prior
// `ExpireAt`, and a fresh `TxnOverlay` (what `MetaOp::DropTxnOverlay`
// leaves for later staging) carrying no TTL delta.

#[test]
fn set_ttl_and_get_ttl_round_trip() {
    let mut overlay = TxnOverlay::new();
    overlay
        .set_ttl(key("cache"), 3, &id("6b6579"), StagedTtl::ExpireAt(5_000))
        .unwrap();

    assert_eq!(
        overlay.get_ttl(&key("cache"), 3).unwrap(),
        Some(StagedTtl::ExpireAt(5_000))
    );
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&key("cache"), &id("6b6579"))
            .unwrap(),
        Some(StagedTtl::ExpireAt(5_000))
    );
}

#[test]
fn set_ttl_persist_overrides_prior_expire() {
    let mut overlay = TxnOverlay::new();
    overlay
        .set_ttl(key("cache"), 3, &id("6b6579"), StagedTtl::ExpireAt(5_000))
        .unwrap();
    overlay
        .set_ttl(key("cache"), 3, &id("6b6579"), StagedTtl::Persist)
        .unwrap();

    assert_eq!(
        overlay.get_ttl(&key("cache"), 3).unwrap(),
        Some(StagedTtl::Persist)
    );
}

#[test]
fn get_ttl_none_when_nothing_staged() {
    let overlay = TxnOverlay::new();
    assert_eq!(overlay.get_ttl(&key("cache"), 3).unwrap(), None);
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&key("cache"), &id("6b6579"))
            .unwrap(),
        None
    );
}

#[test]
fn set_ttl_binds_doc_id_without_a_staged_value() {
    // `Expire` on a key whose value was never staged in this transaction
    // (only a base row exists) must still resolve by doc_id -- `set_ttl`
    // binds `doc_id_to_surrogate` itself, independent of `insert_put`.
    let mut overlay = TxnOverlay::new();
    overlay
        .set_ttl(key("cache"), 42, &id("6b6579"), StagedTtl::ExpireAt(9_999))
        .unwrap();

    assert!(get_by_id(&overlay, &key("cache"), "6b6579").is_none());
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&key("cache"), &id("6b6579"))
            .unwrap(),
        Some(StagedTtl::ExpireAt(9_999))
    );
}

#[test]
fn ttl_delta_is_per_collection() {
    let mut overlay = TxnOverlay::new();
    overlay
        .set_ttl(key("a"), 1, &id("6b"), StagedTtl::ExpireAt(1_000))
        .unwrap();
    assert_eq!(overlay.get_ttl(&key("b"), 1).unwrap(), None);
}

#[test]
fn rollback_prunes_post_marker_collection_without_touching_prior_collection() {
    let mut overlay = TxnOverlay::new();
    let retained = key("retained");
    let post_marker = key("post_marker");
    overlay
        .insert_put(retained.clone(), 7, &id("stable"), vec![1, 2, 3])
        .unwrap();
    let marker = overlay.journal_len();

    overlay
        .insert_put(post_marker.clone(), 9, &id("temporary"), vec![4, 5])
        .unwrap();
    overlay.rollback_to(marker).unwrap();

    assert!(
        !overlay.collections.contains_key(&post_marker),
        "a collection created entirely after the savepoint must be removed"
    );
    assert_eq!(overlay.collections.len(), 1);
    assert_eq!(
        get(&overlay, &retained, 7),
        put(&[1, 2, 3]),
        "the pre-savepoint body must remain byte-exact"
    );
    assert_eq!(get_by_id(&overlay, &retained, "stable"), put(&[1, 2, 3]));
    assert_eq!(overlay.journal_len(), marker);
}

#[test]
fn mark_truncated_tombstones_staged_rows_and_hides_base() {
    let mut overlay = TxnOverlay::new();
    let users = key("users");
    overlay
        .insert_put(users.clone(), 7, &id("doc-7"), vec![1])
        .unwrap();
    assert!(overlay.base_visible(&users));

    overlay.mark_truncated(users.clone()).unwrap();

    assert!(overlay.is_truncated(&users));
    assert!(!overlay.base_visible(&users));
    assert_eq!(get(&overlay, &users, 7), Some(Staged::Tombstone));
    assert_eq!(
        get_by_id(&overlay, &users, "doc-7"),
        Some(Staged::Tombstone)
    );
    assert!(!overlay.is_truncated(&key("other")));
    assert!(!overlay.is_empty());
}

#[test]
fn rollback_to_before_marker_untruncates() {
    let mut overlay = TxnOverlay::new();
    let users = key("users");
    overlay
        .insert_put(users.clone(), 7, &id("doc-7"), vec![1])
        .unwrap();
    let marker = overlay.journal_len();

    overlay.mark_truncated(users.clone()).unwrap();
    overlay
        .insert_put(users.clone(), 9, &id("doc-9"), vec![2])
        .unwrap();
    overlay.rollback_to(marker).unwrap();

    assert!(!overlay.is_truncated(&users));
    assert_eq!(get(&overlay, &users, 7), put(&[1]));
    assert_eq!(get(&overlay, &users, 9), None);
    assert_eq!(overlay.journal_len(), marker);

    overlay.mark_truncated(users.clone()).unwrap();
    overlay.rollback_to(0).unwrap();
    assert!(!overlay.is_truncated(&users));
    assert!(overlay.is_empty());
}

#[test]
fn insert_put_after_truncate_is_visible() {
    let mut overlay = TxnOverlay::new();
    let users = key("users");
    overlay.mark_truncated(users.clone()).unwrap();
    overlay
        .insert_put(users.clone(), 11, &id("doc-11"), vec![3])
        .unwrap();

    assert!(overlay.is_truncated(&users));
    assert_eq!(get(&overlay, &users, 11), put(&[3]));
    assert_eq!(get_by_id(&overlay, &users, "doc-11"), put(&[3]));

    // A second truncate tombstones the newer put and keeps the marker.
    let marker = overlay.journal_len();
    overlay.mark_truncated(users.clone()).unwrap();
    assert_eq!(get(&overlay, &users, 11), Some(Staged::Tombstone));
    overlay.rollback_to(marker).unwrap();
    assert!(overlay.is_truncated(&users));
    assert_eq!(get(&overlay, &users, 11), put(&[3]));
}

#[test]
fn fresh_overlay_has_no_ttl_deltas() {
    // What `MetaOp::DropTxnOverlay` effectively produces (the map entry
    // for the transaction is removed, so any later staging starts from a
    // fresh overlay).
    let overlay = TxnOverlay::new();
    assert_eq!(overlay.get_ttl(&key("cache"), 3).unwrap(), None);
}

#[test]
fn mark_truncated_clears_staged_expire_and_rollback_restores_it() {
    let mut overlay = TxnOverlay::new();
    let cache = key("cache");
    overlay
        .set_ttl(cache.clone(), 5, &id("6b31"), StagedTtl::ExpireAt(9_000))
        .unwrap();
    overlay
        .insert_put(cache.clone(), 6, &id("6b32"), vec![1])
        .unwrap();
    overlay
        .set_ttl(cache.clone(), 6, &id("6b32"), StagedTtl::ExpireAt(8_000))
        .unwrap();

    let sp = overlay.journal_len();
    overlay.mark_truncated(cache.clone()).unwrap();
    assert_eq!(
        overlay.get_ttl(&cache, 5).unwrap(),
        Some(StagedTtl::Persist)
    );
    assert_eq!(
        overlay.get_ttl(&cache, 6).unwrap(),
        Some(StagedTtl::Persist)
    );
    assert_eq!(
        overlay.get(&cache, 6).unwrap().as_deref(),
        Some(&Staged::Tombstone)
    );

    overlay.rollback_to(sp).unwrap();
    assert_eq!(
        overlay.get_ttl(&cache, 5).unwrap(),
        Some(StagedTtl::ExpireAt(9_000))
    );
    assert_eq!(
        overlay.get_ttl(&cache, 6).unwrap(),
        Some(StagedTtl::ExpireAt(8_000))
    );
    assert_eq!(get(&overlay, &cache, 6), put(&[1]));
}
