// SPDX-License-Identifier: BUSL-1.1

//! Replay of `ON CONFLICT DO UPDATE` rows that carry an expiry.

use super::*;

#[test]
fn insert_on_conflict_update_with_ttl_survives_replay_with_recorded_expiry() {
    use crate::control::server::wal_dispatch_kv::encode::{
        KvInsertOnConflictRecord, encode_kv_insert_on_conflict_update,
    };

    let seed = obj_bytes(&[("hp", 10)]);
    let put_p1 = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sessions"),
        key: b"s1".to_vec(),
        value: seed.clone(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });

    let excluded = obj_bytes(&[("hp", 1)]);
    let updates = vec![(
        "mana".to_string(),
        UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::Integer(5)).expect("encode literal"),
        ),
    )];
    // Encode a record with an explicit absolute instant directly, so the
    // test pins "replay installs the recorded instant verbatim" rather
    // than "replay recomputes now_ms + ttl_ms" (which would drift).
    let entry = encode_kv_insert_on_conflict_update(KvInsertOnConflictRecord {
        collection: "sessions",
        key: b"s1",
        value: &excluded,
        ttl_ms: 5_000,
        updates: &updates,
        expire_at_ms: Some(6_000),
        surrogate: 1,
        declared: &[],
    })
    .expect("encode kv_insert_on_conflict_update with absolute expiry");

    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    wal_append_if_write(
        &wal,
        TenantId::new(TID),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &put_p1,
    )
    .expect("wal append seed put");
    wal.appender(crate::wal::manager::NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(TID),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &entry,
        )
        .expect("append raw kv_insert_on_conflict_update record");
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    // Value::Object is HashMap-backed → compare decoded logical value, not
    // raw bytes (per-instance key ordering differs between live and replay).
    let existing_val = nodedb_types::value_from_msgpack(&seed).expect("decode seed");
    let excluded_val = nodedb_types::value_from_msgpack(&excluded).expect("decode excluded");
    let expected = crate::data::executor::handlers::upsert::apply_on_conflict_updates(
        existing_val,
        &excluded_val,
        &updates,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();
    // Read at now_ms=0: this record installs an absolute expiry of 6_000,
    // which is already in the past on the wall clock `get_value` uses, so
    // read before expiry to assert the merged value landed.
    let stored = h
        .core
        .kv_engine
        .get(DatabaseId::DEFAULT.as_u64(), TID, "sessions", b"s1", 0)
        .expect("value present after replay");
    let stored_val = nodedb_types::value_from_msgpack(&stored).expect("decode stored value");
    assert_eq!(stored_val, expected);
    let ttl = h
        .core
        .kv_engine
        .get_ttl_ms(DatabaseId::DEFAULT.as_u64(), TID, "sessions", b"s1", 0);
    assert_eq!(
        ttl,
        Some(6_000),
        "replay must install the recorded absolute expiry verbatim (expire_at_ms - \
         now_ms(0) == 6000), not recompute now_ms + ttl_ms at replay time"
    );
}

#[test]
fn insert_on_conflict_update_replay_preserves_or_clears_ttl_by_zero_ttl_mode() {
    // Mutation that turns this test red: passing `KvWriteExpiry::Clear` on
    // `expire_at_ms == None` in `wal_replay_kv_insert_conflict.rs` drops
    // `keep_k`'s TTL, or ignoring `Some(0)` keeps `clear_k`'s TTL.
    let updates = vec![(
        "mana".to_string(),
        UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::Integer(9)).expect("encode literal"),
        ),
    )];
    let seed = |key: &[u8], surrogate: u32| {
        PhysicalPlan::Kv(KvOp::Put {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "players"),
            key: key.to_vec(),
            value: obj_bytes(&[("hp", 10)]),
            ttl_ms: 600_000,
            surrogate: Surrogate::new(surrogate),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        })
    };
    let merge =
        |key: &[u8], surrogate: u32, zero_ttl: nodedb_physical::physical_plan::KvZeroTtl| {
            PhysicalPlan::Kv(KvOp::InsertOnConflictUpdate {
                declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "players"),
                key: key.to_vec(),
                value: obj_bytes(&[("hp", 1)]),
                ttl_ms: 0,
                zero_ttl,
                updates: updates.clone(),
                surrogate: Surrogate::new(surrogate),
                rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
                returning: None,
                rls_filters: Vec::new(),
            })
        };

    let records = append_via_autocommit(&[
        seed(b"keep_k", 1),
        seed(b"clear_k", 2),
        merge(
            b"keep_k",
            1,
            nodedb_physical::physical_plan::KvZeroTtl::Preserve,
        ),
        merge(
            b"clear_k",
            2,
            nodedb_physical::physical_plan::KvZeroTtl::Clear,
        ),
    ]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    let did = DatabaseId::DEFAULT.as_u64();
    let keep_meta = h
        .core
        .kv_engine
        .get_ttl_meta(did, TID, "players", b"keep_k")
        .expect("keep_k meta");
    assert!(
        keep_meta.has_ttl,
        "Preserve zero_ttl must keep live TTL across WAL replay"
    );
    let clear_meta = h
        .core
        .kv_engine
        .get_ttl_meta(did, TID, "players", b"clear_k")
        .expect("clear_k meta");
    assert!(
        !clear_meta.has_ttl,
        "Clear zero_ttl (explicit ttl: 0) must clear TTL across WAL replay"
    );
}

/// The merge reads the stored row at the live write's instant,
/// `expire_at_ms - ttl_ms`, not at the replay clock.
#[test]
fn replay_merges_onto_a_row_live_at_the_write_instant() {
    use crate::control::server::wal_dispatch_kv::encode::{
        KvInsertOnConflictRecord, encode_kv_insert_on_conflict_update,
    };

    let did = DatabaseId::DEFAULT.as_u64();
    let updates = vec![(
        "mana".to_string(),
        UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::Integer(5)).expect("encode literal"),
        ),
    )];
    let excluded = obj_bytes(&[("hp", 1)]);
    let record = encode_kv_insert_on_conflict_update(KvInsertOnConflictRecord {
        collection: "players",
        key: b"p1",
        value: &excluded,
        ttl_ms: 5_000,
        updates: &updates,
        expire_at_ms: Some(1_999 + 5_000),
        surrogate: 1,
        declared: &[],
    })
    .expect("encode record");
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    wal.appender(crate::wal::manager::NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(TID),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &record,
        )
        .expect("append record");
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    h.core
        .kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: did,
            tenant_id: TID,
            collection: "players",
            key: b"p1",
            value: &obj_bytes(&[("hp", 10)]),
            ttl_ms: 1_000,
            now_ms: 1_000,
            surrogate: Surrogate::new(1),
        })
        .expect("seed row");
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    let stored = h
        .core
        .kv_engine
        .get(did, TID, "players", b"p1", 1_999)
        .expect("row stored");
    let row = nodedb_types::json_from_msgpack(&stored).expect("decode row");
    assert_eq!(row["hp"], 10);
    assert_eq!(row["mana"], 5);
}

/// A record with no TTL and the permanent expiry `0` merges at its own
/// instant. Wrong value: `hp = 10, mana = 5`, the merge onto a row that had
/// expired. Mutation that turns it red: derive the instant as `0 - 0`.
#[test]
fn replay_of_a_zero_ttl_record_does_not_merge_onto_an_expired_row() {
    use crate::control::server::wal_dispatch_kv::encode::{
        KvInsertOnConflictRecord, encode_kv_insert_on_conflict_update,
    };

    let did = DatabaseId::DEFAULT.as_u64();
    let updates = vec![(
        "mana".to_string(),
        UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::Integer(5)).expect("encode literal"),
        ),
    )];
    let excluded = obj_bytes(&[("hp", 1)]);
    let record = encode_kv_insert_on_conflict_update(KvInsertOnConflictRecord {
        collection: "players",
        key: b"p1",
        value: &excluded,
        ttl_ms: 0,
        updates: &updates,
        expire_at_ms: Some(0),
        surrogate: 1,
        declared: &[],
    })
    .expect("encode record");
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    wal.appender(crate::wal::manager::NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(TID),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &record,
        )
        .expect("append record");
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    h.core
        .kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: did,
            tenant_id: TID,
            collection: "players",
            key: b"p1",
            value: &obj_bytes(&[("hp", 10)]),
            ttl_ms: 1_000,
            now_ms: 1_000,
            surrogate: Surrogate::new(1),
        })
        .expect("seed row");
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    let stored = h
        .core
        .kv_engine
        .get(did, TID, "players", b"p1", 1_999)
        .expect("row stored");
    let row = nodedb_types::json_from_msgpack(&stored).expect("decode row");
    assert_eq!(row["hp"], 1);
    assert!(row.get("mana").is_none());
}
