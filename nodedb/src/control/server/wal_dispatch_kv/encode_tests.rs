use nodedb_physical::physical_plan::{
    DeclaredColumn, KvCounterShape, KvTtlMode, TransferAmount, UpdateValue,
};

use super::{
    KvIncrRecord, KvInsertOnConflictRecord, KvTransferFields, encode_kv_batch_put, encode_kv_cas,
    encode_kv_expire, encode_kv_field_set, encode_kv_getset, encode_kv_incr, encode_kv_incr_float,
    encode_kv_insert_on_conflict_update, encode_kv_put, encode_kv_register_index,
    encode_kv_transfer, encode_kv_transfer_item,
};

#[test]
fn kv_put_carries_the_row_surrogate() {
    let entry = encode_kv_put("users", b"k1", b"v1", 5_000, None, 77, &[]).unwrap();

    let (disc, collection, key, value, ttl_ms, expire_at_ms, surrogate, declared) =
        zerompk::from_msgpack::<(
            &str,
            String,
            Vec<u8>,
            Vec<u8>,
            u64,
            Option<u64>,
            u32,
            Vec<DeclaredColumn>,
        )>(&entry)
        .unwrap();
    assert!(declared.is_empty());
    assert_eq!(disc, "kv_put");
    assert_eq!(collection, "users");
    assert_eq!(key, b"k1");
    assert_eq!(value, b"v1");
    assert_eq!(ttl_ms, 5_000);
    assert_eq!(expire_at_ms, None);
    assert_eq!(
        surrogate, 77,
        "the row's cross-engine identity must survive a crash, not be \
         re-derived as zero on replay"
    );

    // Neither pre-surrogate shape can alias the current one — replay tries
    // all three and must never mistake one for another.
    assert!(zerompk::from_msgpack::<(&str, String, Vec<u8>, Vec<u8>, u64)>(&entry).is_err());
    assert!(zerompk::from_msgpack::<(&str, String, Vec<u8>, Vec<u8>, u64, u64)>(&entry).is_err());
}

#[test]
fn kv_put_with_expire_at_carries_absolute_instant() {
    let entry = encode_kv_put(
        "users",
        b"k1",
        b"v1",
        5_000,
        Some(1_700_000_000_000),
        9,
        &[],
    )
    .unwrap();

    let (disc, collection, key, value, ttl_ms, expire_at_ms, surrogate, _declared) =
        zerompk::from_msgpack::<(
            &str,
            String,
            Vec<u8>,
            Vec<u8>,
            u64,
            Option<u64>,
            u32,
            Vec<DeclaredColumn>,
        )>(&entry)
        .unwrap();
    assert_eq!(disc, "kv_put");
    assert_eq!(collection, "users");
    assert_eq!(key, b"k1");
    assert_eq!(value, b"v1");
    assert_eq!(ttl_ms, 5_000);
    assert_eq!(expire_at_ms, Some(1_700_000_000_000));
    assert_eq!(surrogate, 9);
}

#[test]
fn kv_batch_put_carries_one_surrogate_per_entry() {
    let entries = vec![
        (b"k1".to_vec(), b"v1".to_vec()),
        (b"k2".to_vec(), b"v2".to_vec()),
    ];
    let declared = vec![DeclaredColumn::from_declared("v", "INT").expect("int")];
    let entry = encode_kv_batch_put(
        "users",
        &entries,
        &[5_000, 0],
        &[None, None],
        &[3, 4],
        &declared,
    )
    .unwrap();

    let (disc, collection, decoded_entries, entry_ttls_ms, entry_expire_at_ms, surrogates, decoded) =
        zerompk::from_msgpack::<(
            &str,
            String,
            Vec<(Vec<u8>, Vec<u8>)>,
            Vec<u64>,
            Vec<Option<u64>>,
            Vec<u32>,
            Vec<DeclaredColumn>,
        )>(&entry)
        .unwrap();
    assert_eq!(disc, "kv_batch_put");
    assert_eq!(collection, "users");
    assert_eq!(decoded_entries, entries);
    assert_eq!(entry_ttls_ms, vec![5_000, 0]);
    assert_eq!(entry_expire_at_ms, vec![None, None]);
    assert_eq!(
        surrogates,
        vec![3, 4],
        "surrogates are positional against entries"
    );
    assert_eq!(decoded, declared, "the record carries the write's columns");

    assert!(zerompk::from_msgpack::<(&str, String, Vec<(Vec<u8>, Vec<u8>)>, u64)>(&entry).is_err());
    assert!(
        zerompk::from_msgpack::<(&str, String, Vec<(Vec<u8>, Vec<u8>)>, u64, u64)>(&entry).is_err()
    );
}

#[test]
fn kv_batch_put_with_expire_at_carries_absolute_instant() {
    let entries = vec![
        (b"k1".to_vec(), b"v1".to_vec()),
        (b"k2".to_vec(), b"v2".to_vec()),
    ];
    let entry = encode_kv_batch_put(
        "users",
        &entries,
        &[5_000, 0],
        &[Some(1_700_000_000_000), None],
        &[3, 4],
        &[],
    )
    .unwrap();

    let (
        disc,
        collection,
        decoded_entries,
        entry_ttls_ms,
        entry_expire_at_ms,
        surrogates,
        _declared,
    ) = zerompk::from_msgpack::<(
        &str,
        String,
        Vec<(Vec<u8>, Vec<u8>)>,
        Vec<u64>,
        Vec<Option<u64>>,
        Vec<u32>,
        Vec<DeclaredColumn>,
    )>(&entry)
    .unwrap();
    assert_eq!(disc, "kv_batch_put");
    assert_eq!(collection, "users");
    assert_eq!(decoded_entries, entries);
    assert_eq!(entry_ttls_ms, vec![5_000, 0]);
    assert_eq!(entry_expire_at_ms, vec![Some(1_700_000_000_000), None]);
    assert_eq!(surrogates, vec![3, 4]);
}

#[test]
fn kv_transfer_encodes_delta_shape_with_both_surrogates() {
    let entry = encode_kv_transfer(KvTransferFields {
        collection: "accounts",
        source_key: b"alice",
        dest_key: b"bob",
        field: "balance",
        amount: TransferAmount::Float(30.0),
        debit_surrogate: 7,
        credit_surrogate: 8,
        declared: &[],
    })
    .unwrap();

    let (
        disc,
        collection,
        source_key,
        dest_key,
        field,
        amount,
        debit_surrogate,
        credit_surrogate,
        _declared,
    ) = zerompk::from_msgpack::<(
        &str,
        String,
        Vec<u8>,
        Vec<u8>,
        String,
        TransferAmount,
        u32,
        u32,
        Vec<DeclaredColumn>,
    )>(&entry)
    .unwrap();
    assert_eq!(disc, "kv_transfer");
    assert_eq!(collection, "accounts");
    assert_eq!(source_key, b"alice");
    assert_eq!(dest_key, b"bob");
    assert_eq!(field, "balance");
    assert_eq!(amount, TransferAmount::Float(30.0));
    assert_eq!(debit_surrogate, 7);
    assert_eq!(credit_surrogate, 8);
}

#[test]
fn kv_transfer_item_encodes_delta_shape_with_surrogate() {
    let entry = encode_kv_transfer_item("inventory", "trades", b"sword_1", b"sword_moved", 42, &[])
        .unwrap();

    let (disc, source_collection, dest_collection, item_key, dest_key, surrogate, _declared) =
        zerompk::from_msgpack::<(
            &str,
            String,
            String,
            Vec<u8>,
            Vec<u8>,
            u32,
            Vec<DeclaredColumn>,
        )>(&entry)
        .unwrap();
    assert_eq!(disc, "kv_transfer_item");
    assert_eq!(source_collection, "inventory");
    assert_eq!(dest_collection, "trades");
    assert_eq!(item_key, b"sword_1");
    assert_eq!(dest_key, b"sword_moved");
    assert_eq!(surrogate, 42);
}

#[test]
fn kv_cas_encodes_expected_and_new_value_with_surrogate() {
    let entry = encode_kv_cas("state", b"p1", b"idle", b"in_match", 9, &[]).unwrap();

    let (disc, collection, key, expected, new_value, surrogate, _declared) =
        zerompk::from_msgpack::<(
            &str,
            String,
            Vec<u8>,
            Vec<u8>,
            Vec<u8>,
            u32,
            Vec<DeclaredColumn>,
        )>(&entry)
        .unwrap();
    assert_eq!(disc, "kv_cas");
    assert_eq!(collection, "state");
    assert_eq!(key, b"p1");
    assert_eq!(expected, b"idle");
    assert_eq!(new_value, b"in_match");
    assert_eq!(surrogate, 9);
}

#[test]
fn kv_incr_float_encodes_decimal_delta_with_surrogate_and_shape() {
    let entry =
        encode_kv_incr_float("scores", b"dmg", "3.125", 5, &KvCounterShape::Raw, &[]).unwrap();

    let (disc, collection, key, delta, surrogate, shape, _declared) = zerompk::from_msgpack::<(
        &str,
        String,
        Vec<u8>,
        String,
        u32,
        KvCounterShape,
        Vec<DeclaredColumn>,
    )>(&entry)
    .unwrap();
    assert_eq!(disc, "kv_incr_float");
    assert_eq!(collection, "scores");
    assert_eq!(key, b"dmg");
    assert_eq!(delta, "3.125");
    assert_eq!(surrogate, 5);
    assert_eq!(shape, KvCounterShape::Raw);
}

#[test]
fn kv_field_set_encodes_updates_with_surrogate() {
    let updates = vec![
        ("score".to_string(), UpdateValue::Literal(b"42".to_vec())),
        ("name".to_string(), UpdateValue::Literal(b"alice".to_vec())),
    ];
    let entry = encode_kv_field_set("players", b"p1", &updates, 11, true, &[]).unwrap();

    let (disc, collection, key, decoded_updates, surrogate, if_present, _declared) =
        zerompk::from_msgpack::<(
            &str,
            String,
            Vec<u8>,
            Vec<(String, UpdateValue)>,
            u32,
            bool,
            Vec<DeclaredColumn>,
        )>(&entry)
        .unwrap();
    assert_eq!(disc, "kv_field_set");
    assert_eq!(collection, "players");
    assert_eq!(key, b"p1");
    assert_eq!(decoded_updates, updates);
    assert_eq!(surrogate, 11);
    assert!(if_present);
}

#[test]
fn kv_insert_on_conflict_update_carries_updates_expiry_and_surrogate() {
    let updates = vec![("score".to_string(), UpdateValue::Literal(b"42".to_vec()))];
    for expire_at in [None, Some(1_700_000_000_000)] {
        let entry = encode_kv_insert_on_conflict_update(KvInsertOnConflictRecord {
            collection: "players",
            key: b"p1",
            value: b"excluded",
            ttl_ms: 5_000,
            updates: &updates,
            expire_at_ms: expire_at,
            surrogate: 17,
            declared: &[],
        })
        .unwrap();

        let (
            disc,
            collection,
            key,
            value,
            ttl_ms,
            decoded_updates,
            expire_at_ms,
            surrogate,
            _declared,
        ) = zerompk::from_msgpack::<(
            &str,
            String,
            Vec<u8>,
            Vec<u8>,
            u64,
            Vec<(String, UpdateValue)>,
            Option<u64>,
            u32,
            Vec<DeclaredColumn>,
        )>(&entry)
        .unwrap();
        assert_eq!(disc, "kv_insert_on_conflict_update");
        assert_eq!(collection, "players");
        assert_eq!(key, b"p1");
        assert_eq!(value, b"excluded");
        assert_eq!(ttl_ms, 5_000);
        assert_eq!(decoded_updates, updates);
        assert_eq!(expire_at_ms, expire_at);
        assert_eq!(surrogate, 17);
    }
}

#[test]
fn kv_register_index_round_trips_backfill_flag() {
    let entry_backfill_true = encode_kv_register_index("players", "name", 2, true).unwrap();
    let (disc, collection, field, field_position, backfill) =
        zerompk::from_msgpack::<(&str, String, String, usize, bool)>(&entry_backfill_true).unwrap();
    assert_eq!(disc, "kv_register_index");
    assert_eq!(collection, "players");
    assert_eq!(field, "name");
    assert_eq!(field_position, 2);
    assert!(backfill);

    let entry_backfill_false = encode_kv_register_index("players", "name", 2, false).unwrap();
    let (_, _, _, _, backfill_false) =
        zerompk::from_msgpack::<(&str, String, String, usize, bool)>(&entry_backfill_false)
            .unwrap();
    assert!(!backfill_false);

    // The two payloads must not be byte-identical: the backfill flag is
    // the only difference and it must actually change the encoded bytes.
    assert_ne!(entry_backfill_true, entry_backfill_false);
}

#[test]
fn kv_expire_always_carries_the_resolved_absolute_instant() {
    let entry = encode_kv_expire("sessions", b"tok1", 5_000, 6_000).unwrap();

    let (disc, collection, key, ttl_ms, expire_at_ms) =
        zerompk::from_msgpack::<(&str, String, Vec<u8>, u64, u64)>(&entry).unwrap();
    assert_eq!(disc, "kv_expire");
    assert_eq!(collection, "sessions");
    assert_eq!(key, b"tok1");
    assert_eq!(ttl_ms, 5_000);
    assert_eq!(expire_at_ms, 6_000);
}

#[test]
fn kv_expire_with_zero_ttl_still_carries_an_absolute_instant() {
    // ttl_ms == 0 means "expire right now" for EXPIRE, not "no TTL" as for PUT.
    let entry = encode_kv_expire("sessions", b"tok2", 0, 1_234).unwrap();

    let (disc, collection, key, ttl_ms, expire_at_ms) =
        zerompk::from_msgpack::<(&str, String, Vec<u8>, u64, u64)>(&entry).unwrap();
    assert_eq!(disc, "kv_expire");
    assert_eq!(collection, "sessions");
    assert_eq!(key, b"tok2");
    assert_eq!(ttl_ms, 0);
    assert_eq!(expire_at_ms, 1_234);
}

/// The decoded `kv_incr` tuple.
type IncrTuple = (
    String,
    String,
    Vec<u8>,
    i64,
    u64,
    u32,
    KvCounterShape,
    Option<u64>,
    Vec<DeclaredColumn>,
    KvTtlMode,
);

#[test]
fn kv_incr_carries_shape_and_no_expiry_when_ttl_is_preserved() {
    let shape = KvCounterShape::Typed {
        column: Some("n".into()),
        template: vec![0x80],
    };
    let entry = encode_kv_incr(KvIncrRecord {
        collection: "counters",
        key: b"hits",
        delta: 3,
        ttl_ms: 0,
        surrogate: 7,
        shape: &shape,
        expire_at_ms: None,
        declared: &[],
        ttl_mode: KvTtlMode::Preserve,
    })
    .unwrap();

    let (disc, collection, key, delta, ttl_ms, surrogate, decoded_shape, expire_at_ms, _, ttl_mode) =
        zerompk::from_msgpack::<IncrTuple>(&entry).unwrap();
    assert_eq!(disc, "kv_incr");
    assert_eq!(collection, "counters");
    assert_eq!(key, b"hits");
    assert_eq!(delta, 3);
    assert_eq!(ttl_ms, 0);
    assert_eq!(surrogate, 7);
    assert_eq!(decoded_shape, shape);
    assert_eq!(expire_at_ms, None);
    assert_eq!(ttl_mode, KvTtlMode::Preserve);
}

#[test]
fn kv_incr_with_expire_at_carries_absolute_instant() {
    let entry = encode_kv_incr(KvIncrRecord {
        collection: "counters",
        key: b"daily",
        delta: 1,
        ttl_ms: 86_400_000,
        surrogate: 9,
        shape: &KvCounterShape::Raw,
        expire_at_ms: Some(1_700_000_000_000),
        declared: &[],
        ttl_mode: KvTtlMode::OnCreate,
    })
    .unwrap();

    let (disc, _, _, delta, ttl_ms, surrogate, _, expire_at_ms, _, ttl_mode) =
        zerompk::from_msgpack::<IncrTuple>(&entry).unwrap();
    assert_eq!(disc, "kv_incr");
    assert_eq!(delta, 1);
    assert_eq!(ttl_ms, 86_400_000);
    assert_eq!(surrogate, 9);
    assert_eq!(expire_at_ms, Some(1_700_000_000_000));
    assert_eq!(
        ttl_mode,
        KvTtlMode::OnCreate,
        "the mode survives the round trip"
    );
}

#[test]
fn kv_getset_encodes_new_value_with_surrogate() {
    let entry = encode_kv_getset("session", b"tok", b"new-token", 3, &[]).unwrap();

    let (disc, collection, key, new_value, surrogate, _declared) =
        zerompk::from_msgpack::<(&str, String, Vec<u8>, Vec<u8>, u32, Vec<DeclaredColumn>)>(&entry)
            .unwrap();
    assert_eq!(disc, "kv_getset");
    assert_eq!(collection, "session");
    assert_eq!(key, b"tok");
    assert_eq!(new_value, b"new-token");
    assert_eq!(surrogate, 3);
}
