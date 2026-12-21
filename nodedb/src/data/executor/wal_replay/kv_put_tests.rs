use super::*;
use crate::control::server::wal_dispatch_kv::encode::{
    encode_kv_batch_put, encode_kv_put, encode_kv_rewrite,
};

#[test]
fn current_kv_put_shape_round_trips_the_real_surrogate() {
    let payload = encode_kv_put("users", b"k1", b"v1", 0, None, 4242, &[]).expect("encode");
    let KvPutFields {
        collection,
        key,
        value,
        ttl_ms,
        expire_at_ms,
        surrogate,
        declared,
    } = decode_kv_put(&payload).expect("current shape decodes");
    assert!(declared.is_empty());
    assert_eq!(collection, "users");
    assert_eq!(key, b"k1");
    assert_eq!(value, b"v1");
    assert_eq!(ttl_ms, 0);
    assert_eq!(expire_at_ms, None);
    assert_eq!(
        surrogate,
        Surrogate::new(4242),
        "a replayed row must keep the identity the live write bound, \
         not fall back to the always-visible zero"
    );
}

#[test]
fn current_kv_put_shape_round_trips_the_absolute_expiry() {
    let payload = encode_kv_put(
        "users",
        b"k1",
        b"v1",
        5_000,
        Some(1_700_000_000_000),
        7,
        &[],
    )
    .expect("encode");
    let KvPutFields {
        ttl_ms,
        expire_at_ms,
        surrogate,
        ..
    } = decode_kv_put(&payload).expect("current shape decodes");
    assert_eq!(ttl_ms, 5_000);
    assert_eq!(expire_at_ms, Some(1_700_000_000_000));
    assert_eq!(surrogate, Surrogate::new(7));
}

/// The retired identity-less shapes decode as no KV record, and open
/// with a KV put discriminator, so replay refuses them.
#[test]
fn retired_kv_put_shapes_are_refused_not_replayed_unbound() {
    let entries = vec![(b"k1".to_vec(), b"v1".to_vec())];
    let retired = [
        zerompk::to_msgpack_vec(&("kv_put", "users", b"k1", b"v1", 0u64)).expect("enc"),
        zerompk::to_msgpack_vec(&("kv_put", "users", b"k1", b"v1", 0u64, 99u64)).expect("enc"),
        zerompk::to_msgpack_vec(&("kv_batch_put", "users", &entries, 0u64)).expect("enc"),
    ];
    for payload in retired {
        assert!(decode_kv_put(&payload).is_none());
        assert!(decode_kv_batch_put(&payload).is_none());
        assert!(kv_put_family_discriminator(&payload).is_some());
    }
}

/// A put-family record whose surrogate is `0` matches no shape, and its
/// discriminator makes replay refuse it as unapplied.
#[test]
fn unbound_kv_put_records_are_refused_not_replayed() {
    let entries = vec![
        (b"k1".to_vec(), b"v1".to_vec()),
        (b"k2".to_vec(), b"v2".to_vec()),
    ];
    let put = encode_kv_put("users", b"k1", b"v1", 0, None, 0, &[]).expect("encode");
    let batch = encode_kv_batch_put("users", &entries, &[0, 0], &[None, None], &[3, 0], &[])
        .expect("encode");
    assert!(decode_kv_put(&put).is_none());
    assert!(decode_kv_batch_put(&batch).is_none());
    assert_eq!(kv_put_family_discriminator(&put), Some("kv_put"));
    assert_eq!(kv_put_family_discriminator(&batch), Some("kv_batch_put"));
}

#[test]
fn current_kv_batch_put_shape_round_trips_one_surrogate_per_entry() {
    let entries = vec![
        (b"k1".to_vec(), b"v1".to_vec()),
        (b"k2".to_vec(), b"v2".to_vec()),
    ];
    let payload = encode_kv_batch_put(
        "users",
        &entries,
        &[60_000, 0],
        &[Some(1_000_000), None],
        &[11, 12],
        &[],
    )
    .expect("encode");
    let KvBatchPutFields {
        collection,
        entries: decoded,
        entry_ttls_ms,
        entry_expire_at_ms,
        surrogates,
        ..
    } = decode_kv_batch_put(&payload).expect("current shape decodes");
    assert_eq!(collection, "users");
    assert_eq!(decoded, entries);
    assert_eq!(entry_ttls_ms, vec![60_000, 0]);
    assert_eq!(entry_expire_at_ms, vec![Some(1_000_000), None]);
    assert_eq!(surrogates, vec![Surrogate::new(11), Surrogate::new(12)]);
}

#[test]
fn legacy_scalar_kv_batch_put_shape_decodes_to_per_entry_vectors() {
    let entries = vec![
        (b"k1".to_vec(), b"v1".to_vec()),
        (b"k2".to_vec(), b"v2".to_vec()),
    ];
    let legacy = zerompk::to_msgpack_vec(&(
        "kv_batch_put",
        "users",
        &entries,
        5_000u64,
        Some(9_000u64),
        vec![11u32, 12u32],
        Vec::<DeclaredColumn>::new(),
    ))
    .expect("encode legacy");
    let KvBatchPutFields {
        collection,
        entries: decoded,
        entry_ttls_ms,
        entry_expire_at_ms,
        surrogates,
        ..
    } = decode_kv_batch_put(&legacy).expect("legacy scalar shape decodes");
    assert_eq!(collection, "users");
    assert_eq!(decoded, entries);
    assert_eq!(entry_ttls_ms, vec![5_000, 5_000]);
    assert_eq!(entry_expire_at_ms, vec![Some(9_000), Some(9_000)]);
    assert_eq!(surrogates, vec![Surrogate::new(11), Surrogate::new(12)]);
}

/// A non-KV `Put` payload must fall through both arms so the document and
/// graph decoders still get a chance at it.
#[test]
fn non_kv_payload_is_not_claimed() {
    let doc = zerompk::to_msgpack_vec(&("notes", "doc1", b"body".to_vec())).expect("enc");
    assert!(decode_kv_put(&doc).is_none());
    assert!(decode_kv_batch_put(&doc).is_none());
    assert!(kv_put_family_discriminator(&doc).is_none());
}

mod replay {
    use super::*;
    use crate::types::{DatabaseId, TenantId, VShardId};
    use crate::wal::manager::WalManager;
    use nodedb_wal::TombstoneSet;
    use std::sync::Arc;

    const TID: u64 = 1;

    struct CoreHarness {
        core: CoreLoop,
        _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
        _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
        _dir: tempfile::TempDir,
    }

    fn make_core() -> CoreHarness {
        use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
        use nodedb_bridge::buffer::RingBuffer;

        let dir = tempfile::tempdir().expect("tempdir");
        let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
        let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
        let core = CoreLoop::open(
            crate::data::executor::core_loop::CoreOpenParams::unencrypted(
                0,
                req_rx,
                resp_tx,
                dir.path(),
                Arc::new(nodedb_types::OrdinalClock::new()),
                crate::data::executor::core_loop::test_governor(),
            ),
        )
        .expect("open core");
        CoreHarness {
            core,
            _req_tx: req_tx,
            _resp_rx: resp_rx,
            _dir: dir,
        }
    }

    /// Append `payloads` as `Put` records and read them back the way boot
    /// does.
    fn wal_records(payloads: &[Vec<u8>]) -> (tempfile::TempDir, Vec<nodedb_wal::WalRecord>) {
        let dir = tempfile::tempdir().expect("wal tempdir");
        let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
        for payload in payloads {
            wal.appender(crate::wal::manager::NO_APPLY_KEY)
                .with_event_source(crate::event::EventSource::User)
                .append_put(
                    TenantId::new(TID),
                    VShardId::new(0),
                    DatabaseId::DEFAULT,
                    payload,
                )
                .expect("append");
        }
        wal.sync().expect("sync");
        let records = wal.replay().expect("replay read");
        (dir, records)
    }

    /// The defect: a replayed row bound to `Surrogate::ZERO` cannot be
    /// resolved by `key_for_surrogate`, and the clone-snapshot rule treats
    /// zero as unconditionally visible.
    #[test]
    fn replayed_row_carries_the_recorded_surrogate() {
        let payload =
            encode_kv_put("users", b"alice", b"body", 0, None, 4242, &[]).expect("encode");
        let (_dir, records) = wal_records(&[payload]);

        let mut h = make_core();
        h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

        assert_eq!(
            h.core.kv_engine.key_for_surrogate(
                DatabaseId::DEFAULT.as_u64(),
                TID,
                "users",
                Surrogate::new(4242)
            ),
            Some(b"alice".to_vec()),
            "the replayed row must resolve through its real surrogate"
        );
    }

    #[test]
    fn replayed_batch_rows_carry_their_recorded_surrogates() {
        let entries = vec![
            (b"k1".to_vec(), b"v1".to_vec()),
            (b"k2".to_vec(), b"v2".to_vec()),
        ];
        let payload = encode_kv_batch_put("carts", &entries, &[0, 0], &[None, None], &[7, 8], &[])
            .expect("encode");
        let (_dir, records) = wal_records(&[payload]);

        let mut h = make_core();
        h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

        let did = DatabaseId::DEFAULT.as_u64();
        assert_eq!(
            h.core
                .kv_engine
                .key_for_surrogate(did, TID, "carts", Surrogate::new(7)),
            Some(b"k1".to_vec())
        );
        assert_eq!(
            h.core
                .kv_engine
                .key_for_surrogate(did, TID, "carts", Surrogate::new(8)),
            Some(b"k2".to_vec())
        );
    }

    /// A replayed `kv_rewrite` replaces the value and keeps the identity
    /// the row was bound under. A rewrite of an absent row writes nothing.
    #[test]
    fn replayed_rewrite_keeps_the_rows_identity() {
        let put = encode_kv_put("users", b"alice", b"old", 0, None, 77, &[]).expect("encode");
        let rewrite = encode_kv_rewrite("users", b"alice", b"new", 0, 0).expect("encode");
        let orphan = encode_kv_rewrite("users", b"bob", b"new", 0, 0).expect("encode");
        let (_dir, records) = wal_records(&[put, rewrite, orphan]);

        let mut h = make_core();
        h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

        let did = DatabaseId::DEFAULT.as_u64();
        assert_eq!(
            h.core
                .kv_engine
                .get_with_surrogate(did, TID, "users", b"alice", 0),
            Some((b"new".to_vec(), Surrogate::new(77))),
            "the rewrite replaces the value under the row's bound surrogate"
        );
        assert!(
            h.core
                .kv_engine
                .get_with_surrogate(did, TID, "users", b"bob", 0)
                .is_none(),
            "a rewrite never creates a row without identity"
        );
    }

    /// Replaying the same retained tail a second time must land on
    /// identical state — the whole point of a crash-safe recovery pass.
    #[test]
    fn replaying_the_same_records_twice_is_a_no_op() {
        let payload = encode_kv_put("users", b"alice", b"body", 0, None, 9, &[]).expect("encode");
        let (_dir, records) = wal_records(&[payload]);

        let mut h = make_core();
        h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());
        let after_first = h.core.kv_engine.stats().total_entries;
        h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

        assert_eq!(
            h.core.kv_engine.stats().total_entries,
            after_first,
            "a second pass over the same records must not add rows"
        );
        assert_eq!(
            h.core.kv_engine.key_for_surrogate(
                DatabaseId::DEFAULT.as_u64(),
                TID,
                "users",
                Surrogate::new(9)
            ),
            Some(b"alice".to_vec()),
            "and must not disturb the identity the first pass bound"
        );
    }
}
