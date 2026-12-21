use super::*;

#[test]
fn key_and_hash_indexes_remain_usable_after_panic_while_state_write_locked() {
    let store = AuthApiKeyStore::new();
    let token = store.create_key("panic-safe", 1, vec![], 0, 0, 0).unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _state = store.state.write();
        panic!("simulated interrupted auth-key cache update");
    }));
    assert!(result.is_err());

    let key = store
        .verify(&token)
        .expect("lookup after interrupted update");
    let hash_hex = hex::encode(&key.secret_hash);
    let state = store.state.read();
    assert_eq!(state.hash_index.get(&hash_hex), Some(&key.key_id));
    assert!(state.keys.contains_key(&key.key_id));
}

#[test]
fn concurrent_verify_and_create_complete_without_lock_order_deadlock() {
    use std::sync::{Arc, Barrier};

    let store = Arc::new(AuthApiKeyStore::new());
    let token = store.create_key("existing", 1, vec![], 0, 0, 0).unwrap();
    let start = Arc::new(Barrier::new(3));

    let verify_store = Arc::clone(&store);
    let verify_start = Arc::clone(&start);
    let verifier = std::thread::spawn(move || {
        verify_start.wait();
        for _ in 0..1_000 {
            assert!(verify_store.verify(&token).is_some());
        }
    });
    let create_store = Arc::clone(&store);
    let create_start = Arc::clone(&start);
    let creator = std::thread::spawn(move || {
        create_start.wait();
        for _ in 0..1_000 {
            create_store
                .create_key("created", 1, vec![], 0, 0, 0)
                .unwrap();
        }
    });

    start.wait();
    verifier.join().expect("verification thread must complete");
    creator.join().expect("creation thread must complete");
}

#[test]
fn create_and_verify() {
    let store = AuthApiKeyStore::new();
    let token = store.create_key("user_42", 1, vec![], 0, 0, 0).unwrap();

    assert!(token.starts_with("nda_"));
    let key = store.verify(&token).unwrap();
    assert_eq!(key.auth_user_id, "user_42");
    assert_eq!(key.tenant_id, 1);
}

#[test]
fn invalid_token_rejected() {
    let store = AuthApiKeyStore::new();
    assert!(store.verify("nda_bad_token").is_none());
    assert!(store.verify("ndb_wrong_prefix").is_none());
}

#[test]
fn revoked_key_rejected() {
    let store = AuthApiKeyStore::new();
    let token = store.create_key("u1", 1, vec![], 0, 0, 0).unwrap();
    let key = store.verify(&token).unwrap();
    store.revoke(&key.key_id);
    assert!(store.verify(&token).is_none());
}

#[test]
fn scoped_key() {
    let store = AuthApiKeyStore::new();
    let token = store
        .create_key(
            "u1",
            1,
            vec!["profile:read".into(), "orders:write".into()],
            100,
            200,
            30,
        )
        .unwrap();
    let key = store.verify(&token).unwrap();
    assert_eq!(key.scopes, vec!["profile:read", "orders:write"]);
    assert_eq!(key.rate_limit_qps, 100);
    assert!(key.expires_at > 0);
}

#[test]
fn last_used_tracking() {
    let store = AuthApiKeyStore::new();
    let token = store.create_key("u1", 1, vec![], 0, 0, 0).unwrap();
    let key = store.verify(&token).unwrap();
    assert_eq!(key.last_used_at, 0);

    store.touch(&key.key_id, "10.0.0.1");
    let key2 = store.verify(&token).unwrap();
    assert!(key2.last_used_at > 0);
    assert_eq!(key2.last_used_ip, "10.0.0.1");
}

#[test]
fn key_rotation() {
    let store = AuthApiKeyStore::new();
    let old_token = store
        .create_key("u1", 1, vec!["scope_a".into()], 0, 0, 0)
        .unwrap();
    let old_key = store.verify(&old_token).unwrap();

    let new_token = store.rotate(&old_key.key_id, 24).unwrap().unwrap();
    assert!(new_token.starts_with("nda_"));

    // Both old and new must be valid during overlap.
    assert!(store.verify(&old_token).is_some());
    assert!(store.verify(&new_token).is_some());

    // New key must inherit scopes.
    let new_key = store.verify(&new_token).unwrap();
    assert_eq!(new_key.scopes, vec!["scope_a"]);
    assert!(new_key.replaces_key_id.is_some());
}

#[test]
fn rotated_old_key_invalid_after_overlap_window() {
    // Spec: once the overlap window configured on rotate() has elapsed,
    // the old token must be rejected by verify(). Operators rotate
    // precisely so that the old (possibly-leaked) key stops working.
    let store = AuthApiKeyStore::new();
    let old_token = store.create_key("u1", 1, vec![], 0, 0, 0).unwrap();
    let old_key_id = store.verify(&old_token).unwrap().key_id;

    // Zero-hour overlap: cutover as soon as wall clock advances past now.
    let _new_token = store.rotate(&old_key_id, 0).unwrap().unwrap();
    std::thread::sleep(std::time::Duration::from_secs(2));

    assert!(
        store.verify(&old_token).is_none(),
        "rotate(old, 0) must invalidate the old token after the overlap window; \
         a leaked key that triggered the rotation must not remain valid indefinitely"
    );
}

#[test]
fn rotate_chain_invalidates_intermediate_key() {
    // Spec: rotation chains invalidate every superseded key, not only the
    // first. After A→B→C with zero overlap, both A and B must be rejected.
    let store = AuthApiKeyStore::new();
    let token_a = store.create_key("u1", 1, vec![], 0, 0, 0).unwrap();
    let id_a = store.verify(&token_a).unwrap().key_id;

    let token_b = store.rotate(&id_a, 0).unwrap().unwrap();
    let id_b = store.verify(&token_b).unwrap().key_id;

    let _token_c = store.rotate(&id_b, 0).unwrap().unwrap();
    std::thread::sleep(std::time::Duration::from_secs(2));

    assert!(
        store.verify(&token_a).is_none(),
        "rotation chain must invalidate the oldest key past its overlap window"
    );
    assert!(
        store.verify(&token_b).is_none(),
        "rotation chain must invalidate the intermediate key past its overlap window"
    );
}

#[test]
fn list_for_user_excludes_superseded_keys_past_overlap() {
    // Spec: listing active keys must reflect supersession, not only the
    // is_revoked bit. An operator auditing active credentials never
    // sees a rotated-out key as still active after its overlap elapsed.
    let store = AuthApiKeyStore::new();
    let token_old = store.create_key("u1", 1, vec![], 0, 0, 0).unwrap();
    let old_id = store.verify(&token_old).unwrap().key_id;

    let _token_new = store.rotate(&old_id, 0).unwrap().unwrap();
    std::thread::sleep(std::time::Duration::from_secs(2));

    let active = store.list_for_user("u1");
    assert_eq!(
        active.len(),
        1,
        "after rotation + overlap elapsed, only the replacement key should be listed as active; \
         got {} active keys",
        active.len()
    );
    assert!(
        active.iter().all(|k| k.key_id != old_id),
        "superseded key_id {old_id} must not appear in list_for_user after overlap elapses"
    );
}

#[test]
fn rotate_persists_invalidation_marker_on_old_key() {
    // rotate() must leave an invalidation marker on the OLD record
    // itself, not only decorate the NEW key. verify() then rejects by
    // inspecting the old record alone, with no cross-record lookup.
    let store = AuthApiKeyStore::new();
    let old_token = store.create_key("u1", 1, vec![], 0, 0, 0).unwrap();
    let old_id = store.verify(&old_token).unwrap().key_id;

    let _new_token = store.rotate(&old_id, 24).unwrap().unwrap();

    let state = store.state.read();
    let old = state
        .keys
        .get(&old_id)
        .expect("old key record still present");
    assert!(
        old.is_revoked || old.expires_at > 0 || old.superseded_at > 0,
        "rotate() must leave an invalidation marker on the old key record itself; \
         verify() cannot enforce supersession from the new-key side alone"
    );
    assert!(
        old.superseded_by.is_some(),
        "rotate() must set superseded_by reverse pointer on the old key"
    );
}

#[test]
fn rotate_zero_overlap_revokes_old_key_immediately() {
    // Spec: overlap_hours == 0 means "immediate cutover, no race window".
    // Implementation must set is_revoked=true on the old key rather than
    // superseded_at=now, because now > now is false for the first ~1s —
    // a real auth window during which a leaked key still verifies.
    // No sleep in this test: the cutover must be synchronous.
    let store = AuthApiKeyStore::new();
    let old_token = store.create_key("u1", 1, vec![], 0, 0, 0).unwrap();
    let old_id = store.verify(&old_token).unwrap().key_id;

    let _new_token = store.rotate(&old_id, 0).unwrap().unwrap();

    assert!(
        store.verify(&old_token).is_none(),
        "rotate(old, 0 /* zero overlap */) must invalidate the old key in the same \
         instant, without depending on the wall clock advancing past now_secs()"
    );
}

#[test]
fn touch_is_noop_on_superseded_key() {
    // Spec: touch() must not update last_used_at / last_used_ip on a key
    // that is no longer valid. Otherwise audit trails silently record
    // post-rotation use of a dead key as if it were live.
    let store = AuthApiKeyStore::new();
    let old_token = store.create_key("u1", 1, vec![], 0, 0, 0).unwrap();
    let old_id = store.verify(&old_token).unwrap().key_id;

    let _new_token = store.rotate(&old_id, 0).unwrap().unwrap();
    // Old key is now invalid (zero-overlap → immediate revoke).
    store.touch(&old_id, "10.0.0.99");

    let state = store.state.read();
    let old = state.keys.get(&old_id).expect("record still present");
    assert_eq!(
        old.last_used_ip, "",
        "touch() must be a no-op on an invalidated key; got last_used_ip={:?}",
        old.last_used_ip
    );
    assert_eq!(
        old.last_used_at, 0,
        "touch() must not update last_used_at on an invalidated key"
    );
}

#[test]
fn list_all_excludes_superseded_keys_past_overlap() {
    // Spec: list_all() is the admin view. Like list_for_user(), it must
    // reflect supersession, not only the is_revoked bit.
    let store = AuthApiKeyStore::new();
    let token_old = store.create_key("u1", 1, vec![], 0, 0, 0).unwrap();
    let old_id = store.verify(&token_old).unwrap().key_id;

    let _token_new = store.rotate(&old_id, 0).unwrap().unwrap();

    let all = store.list_all();
    assert_eq!(
        all.len(),
        1,
        "list_all must exclude superseded keys; got {} entries",
        all.len()
    );
    assert!(
        all.iter().all(|k| k.key_id != old_id),
        "superseded key {old_id} must not appear in list_all"
    );
}

#[test]
fn rotating_revoked_key_fails() {
    // Spec: rotating a key that is already revoked is nonsensical — there
    // is nothing to overlap with. rotate() must return None rather than
    // silently minting a replacement for a dead key.
    let store = AuthApiKeyStore::new();
    let token = store.create_key("u1", 1, vec![], 0, 0, 0).unwrap();
    let key_id = store.verify(&token).unwrap().key_id;
    assert!(store.revoke(&key_id));

    assert!(
        store.rotate(&key_id, 24).unwrap().is_none(),
        "rotate() on a revoked key must fail, not silently create a replacement"
    );
    let state = store.state.read();
    assert_eq!(state.keys.len(), 1);
    assert_eq!(state.hash_index.len(), 1);
}

#[test]
fn rotating_superseded_key_fails() {
    // Spec: rotating a key that is itself already superseded (A→B, then
    // attempting A→C) is the same nonsense as rotating a revoked key —
    // the source key is no longer authoritative. rotate() must fail.
    let store = AuthApiKeyStore::new();
    let token_a = store.create_key("u1", 1, vec![], 0, 0, 0).unwrap();
    let id_a = store.verify(&token_a).unwrap().key_id;

    let token_b = store.rotate(&id_a, 24).unwrap().unwrap();
    // A remains credential-valid during the overlap, but is no longer an
    // authoritative rotation source. A second rotation must not mint C.
    assert!(store.verify(&token_a).is_some());
    assert!(store.verify(&token_b).is_some());
    assert!(
        store.rotate(&id_a, 24).unwrap().is_none(),
        "rotate() on an already-superseded key must fail; chain rotations \
         must go through the current-active key, not an overlapping source"
    );
    let state = store.state.read();
    assert_eq!(state.keys.len(), 2);
    assert_eq!(state.hash_index.len(), 2);
}

#[test]
fn list_for_user() {
    let store = AuthApiKeyStore::new();
    store.create_key("u1", 1, vec![], 0, 0, 0).unwrap();
    store.create_key("u1", 1, vec![], 0, 0, 0).unwrap();
    store.create_key("u2", 1, vec![], 0, 0, 0).unwrap();

    assert_eq!(store.list_for_user("u1").len(), 2);
    assert_eq!(store.list_for_user("u2").len(), 1);
}

#[test]
fn create_key_rejects_overflowing_expires_days() {
    let store = AuthApiKeyStore::new();
    for days in [u64::MAX, u64::MAX / 86_400 + 1, u64::MAX / 86_400] {
        let err = store
            .create_key("u1", 1, vec![], 0, 0, days)
            .expect_err("overflowing expires_days must fail");
        assert!(
            matches!(err, crate::Error::BadRequest { .. }),
            "expected BadRequest for expires_days={days}, got {err:?}"
        );
    }
    assert!(store.list_all().is_empty());
}

#[test]
fn rotate_rejects_overflowing_overlap_hours() {
    let store = AuthApiKeyStore::new();
    let token = store.create_key("u1", 1, vec![], 0, 0, 0).unwrap();
    let key_id = store.verify(&token).unwrap().key_id;

    for hours in [u64::MAX, u64::MAX / 3_600 + 1, u64::MAX / 3_600] {
        let err = store
            .rotate(&key_id, hours)
            .expect_err("overflowing overlap_hours must fail");
        assert!(
            matches!(err, crate::Error::BadRequest { .. }),
            "expected BadRequest for overlap_hours={hours}, got {err:?}"
        );
    }

    assert!(
        store.verify(&token).is_some(),
        "original key must stay valid after rejected rotate"
    );
    assert_eq!(store.list_all().len(), 1);
}
