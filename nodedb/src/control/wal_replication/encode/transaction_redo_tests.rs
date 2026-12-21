use super::*;
use crate::event::EventSource;
use crate::wal::{RedoRecord, RedoSubRecord};
use nodedb_physical::physical_plan::RedoOrigin;

fn payload(op_bytes: usize) -> TransactionRedoPayload {
    TransactionRedoPayload {
        redo: RedoRecord {
            version: 1,
            ops: vec![RedoSubRecord {
                record_type: nodedb_wal::record::RecordType::Put as u32,
                payload: vec![7; op_bytes],
            }],
            calvin_stamp: None,
            cross_shard_applied: None,
            row_sources: Vec::new(),
            publishes: Vec::new(),
            row_changes: Vec::new(),
            user_roles: Vec::new(),
            sum_targets: Vec::new(),
            pins: Default::default(),
        },
        collections: vec!["orders".into()],
        incarnation_names: vec![(
            "orders".into(),
            nodedb_cluster::calvin::types::IncarnationKind::Collection,
        )],
        sum_targets: Vec::new(),
        identities: Vec::new(),
        event_source: EventSource::User,
        origin: RedoOrigin::Commit,
        calvin: None,
        reads: Vec::new(),
        snapshot_ordinal: None,
        adds_storage: false,
        pins: Default::default(),
    }
}

/// Pins of one collection whose wire form holds `wire_bytes` bytes.
fn pins(wire_bytes: usize) -> nodedb_physical::physical_plan::RedoPins {
    use std::sync::Arc;

    use nodedb_physical::physical_plan::{ConfigPin, ConfigPinKey, CrsPin, RedoPins};
    RedoPins {
        configs: vec![Arc::new(ConfigPin {
            key: ConfigPinKey {
                database_id: DatabaseId::DEFAULT,
                tenant_id: TenantId::new(1),
                collection: "orders".into(),
            },
            digest: 21,
            wire: vec![0x5a; wire_bytes].into(),
        })],
        crs: Some(Arc::new(CrsPin {
            digest: 22,
            bytes: vec![0x90].into(),
        })),
    }
}

/// The pins travel in the inline entry and in a chunk stream's content,
/// and decode unchanged from both.
#[test]
fn pins_travel_inline_and_chunked() {
    let mut small = payload(100);
    small.pins = pins(64);
    let RedoProposal::Inline(entry) =
        session_redo_proposal(target(), &small, 64 * 1024).expect("build")
    else {
        panic!("a small redo travels inline");
    };
    let ReplicatedWrite::TransactionRedo {
        body: RedoBody::Inline(content),
        ..
    } = entry.write
    else {
        panic!("an inline body");
    };
    assert_eq!(content.pins, small.pins);

    let mut large = payload(300_000);
    large.pins = pins(64);
    let RedoProposal::Chunked { chunks, .. } =
        session_redo_proposal(target(), &large, 64 * 1024).expect("build")
    else {
        panic!("a 300 KB redo travels chunked");
    };
    let joined: Vec<u8> = chunks
        .iter()
        .flat_map(|chunk| match &chunk.write {
            ReplicatedWrite::RedoChunk { bytes, .. } => bytes.clone(),
            other => panic!("expected a chunk, got {other:?}"),
        })
        .collect();
    let content = RedoContent::from_framed(&joined).expect("content");
    assert_eq!(content.pins, large.pins);
}

/// Pin bytes count in the entry budget: a redo that fits alone
/// travels chunked once its pins pass the limit.
#[test]
fn pin_bytes_count_in_the_entry_budget() {
    let limit = 64 * 1024;
    let mut redo = payload(100);
    assert!(matches!(
        session_redo_proposal(target(), &redo, limit).expect("build"),
        RedoProposal::Inline(_)
    ));
    redo.pins = pins(limit);
    assert!(matches!(
        session_redo_proposal(target(), &redo, limit).expect("build"),
        RedoProposal::Chunked { .. }
    ));
}

fn target() -> RedoEntryTarget {
    RedoEntryTarget {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(3),
    }
}

/// The payload of a committed Calvin slice.
fn calvin_payload(op_bytes: usize) -> TransactionRedoPayload {
    let mut payload = payload(op_bytes);
    payload.calvin = Some(super::super::super::types::CalvinRedoMeta {
        epoch_system_ms: 7,
        reply: nodedb_physical::physical_plan::CalvinReplySpec::Count(Vec::new()),
        primary_write: true,
        user_write: true,
        returning: false,
    });
    payload
}

fn calvin_stamps() -> CalvinEntryStamps {
    CalvinEntryStamps {
        write_hlc: 41,
        restore_id: 0,
        metadata_floor: 9,
        incarnations: vec![CollectionIncarnation {
            collection: "orders".into(),
            incarnation: nodedb_types::Hlc::ZERO,
            kind: nodedb_cluster::calvin::types::IncarnationKind::Collection,
        }],
    }
}

fn calvin_stream() -> RedoStreamId {
    RedoStreamId::Calvin {
        vshard: 3,
        epoch: 5,
        position: 1,
        attempt: 2,
    }
}

/// The final entry of a Calvin slice's redo carries the leader's stamps
/// and the slice's meta, inline or chunked. Chunks carry no stamp.
#[test]
fn a_calvin_proposal_stamps_its_final_entry() {
    let inline = calvin_redo_proposal(
        target(),
        &calvin_payload(100),
        &calvin_stamps(),
        calvin_stream(),
        64 * 1024,
    )
    .expect("build");
    let RedoProposal::Inline(last) = inline else {
        panic!("a small redo travels inline");
    };
    assert_eq!(last.write_hlc, 41);
    assert_eq!(last.metadata_floor, 9);
    assert_eq!(last.incarnations, calvin_stamps().incarnations);
    assert!(matches!(
        last.write,
        ReplicatedWrite::TransactionRedo {
            calvin: Some(_),
            ..
        }
    ));

    let chunked = calvin_redo_proposal(
        target(),
        &calvin_payload(300_000),
        &calvin_stamps(),
        calvin_stream(),
        64 * 1024,
    )
    .expect("build");
    let RedoProposal::Chunked {
        stream,
        chunks,
        last,
    } = chunked
    else {
        panic!("a 300 KB redo travels chunked");
    };
    assert_eq!(stream, calvin_stream(), "the attempt names its stream");
    assert_eq!(last.write_hlc, 41);
    assert!(chunks.iter().all(|chunk| chunk.write_hlc == 0));
    assert!(matches!(
        last.write,
        ReplicatedWrite::TransactionRedo {
            body: RedoBody::Chunked { stream: named, .. },
            calvin: Some(_),
            ..
        } if named == calvin_stream()
    ));
}

#[test]
fn the_entry_carries_the_payloads_storage_flag_inline_and_chunked() {
    for adds_storage in [true, false] {
        let mut redo = payload(300_000);
        redo.adds_storage = adds_storage;
        let RedoProposal::Chunked { last, .. } =
            session_redo_proposal(target(), &redo, 64 * 1024).expect("chunked proposal")
        else {
            panic!("a 300 KB redo over a 64 KiB limit chunks");
        };
        assert!(matches!(
            last.write,
            ReplicatedWrite::TransactionRedo { adds_storage: flag, .. } if flag == adds_storage
        ));
        redo.redo.ops[0].payload = vec![7; 8];
        let inline = transaction_redo_entry(
            target().tenant_id,
            target().database_id,
            target().vshard_id,
            &redo,
        );
        assert!(matches!(
            inline.write,
            ReplicatedWrite::TransactionRedo { adds_storage: flag, .. } if flag == adds_storage
        ));
    }
}

/// The final entry of a chunked redo declares the keys its content
/// walks to, and the keys survive the entry's encode and decode.
#[test]
fn a_chunked_final_entry_carries_the_keys_of_its_content() {
    let mut redo = payload(300_000);
    redo.sum_targets = vec![nodedb_physical::physical_plan::RedoSumTargets {
        collection: "orders".into(),
        resolved: vec![nodedb_physical::physical_plan::ResolvedSumTarget::new(
            "totals",
            "k",
            nodedb_types::Surrogate::new(5),
        )],
    }];
    redo.reads = vec![nodedb_types::calvin::VersionedReadEntry {
        engine: nodedb_types::calvin::EngineTag::Document,
        collection: "ledger".into(),
        key: nodedb_types::calvin::ReadKeyIdent::Predicate,
        home_vshard: None,
    }];
    let RedoProposal::Chunked { chunks, last, .. } =
        session_redo_proposal(target(), &redo, 64 * 1024).expect("build")
    else {
        panic!("a 300 KB redo travels chunked");
    };
    let joined: Vec<u8> = chunks
        .iter()
        .flat_map(|chunk| match &chunk.write {
            ReplicatedWrite::RedoChunk { bytes, .. } => bytes.clone(),
            other => panic!("expected a chunk, got {other:?}"),
        })
        .collect();
    let walked = StreamKeysWalk::of_frames(&joined).expect("walk");
    let declared = walked.declared().expect("the keys fit the entry");
    assert_eq!(declared.reads, vec!["ledger".to_string()]);
    assert_eq!(
        declared.sum_collections,
        vec!["orders".to_string(), "totals".to_string()]
    );
    let decoded =
        ReplicatedEntry::from_bytes(&last.encode().expect("encode")).expect("decode entry");
    let ReplicatedWrite::TransactionRedo {
        body: RedoBody::Chunked { keys, .. },
        ..
    } = decoded.write
    else {
        panic!("the final entry names its stream");
    };
    assert_eq!(keys, walked);
}

/// The keys `last`'s chunked body declares.
fn final_keys(last: &ReplicatedEntry) -> &RedoStreamKeys {
    match &last.write {
        ReplicatedWrite::TransactionRedo {
            body: RedoBody::Chunked { keys, .. },
            ..
        } => keys,
        other => panic!("a chunked final entry, got {other:?}"),
    }
}

/// Declared keys that read `reads` collections of 32-byte names.
fn reading(reads: usize) -> RedoStreamKeys {
    RedoStreamKeys::Declared(crate::wal::DeclaredStreamKeys {
        reads: (0..reads).map(|index| format!("{index:032}")).collect(),
        ..crate::wal::DeclaredStreamKeys::default()
    })
}

/// The keys a streamed proposal walks replace the ones its final entry
/// opened with. An inline entry has none to replace.
#[test]
fn declared_keys_land_on_a_chunked_final_entry_alone() {
    let limit = 64 * 1024;
    let mut last = chunked_final_entry(target(), &payload(10), 1, 10, |_| calvin_stream());
    assert_eq!(*final_keys(&last), RedoStreamKeys::default());
    let walked = reading(1);
    declare_final_keys(&mut last, walked.clone(), limit).expect("declare");
    assert_eq!(*final_keys(&last), walked);
    let mut inline = transaction_redo_entry(
        target().tenant_id,
        target().database_id,
        target().vshard_id,
        &payload(10),
    );
    assert!(declare_final_keys(&mut inline, walked, limit).is_err());
}

/// Keys that fit the room the final entry leaves them are declared, and
/// the entry with its stamps stays within the limit. Past that room the
/// entry declares the keys unbounded, and still fits.
#[test]
fn keys_past_the_entry_room_are_declared_unbounded() {
    let limit = 64 * 1024;
    let fresh = || chunked_final_entry(target(), &payload(10), 1, 10, |_| calvin_stream());
    // Each read name takes 32 bytes and its framing: 1500 fit 64 KiB,
    // and 3000 do not.
    let mut fitting = fresh();
    declare_final_keys(&mut fitting, reading(1500), limit).expect("declare");
    assert_eq!(*final_keys(&fitting), reading(1500));
    assert!(fitting.encode().expect("encode").len() + ENTRY_STAMP_BYTES <= limit);

    let mut past = fresh();
    declare_final_keys(&mut past, reading(3000), limit).expect("declare");
    assert_eq!(*final_keys(&past), RedoStreamKeys::Unbounded);
    assert!(past.encode().expect("encode").len() + ENTRY_STAMP_BYTES <= limit);
}

/// A whole content whose keys pass the room declares them unbounded on
/// its chunked final entry.
#[test]
fn a_proposal_with_keys_past_the_room_declares_them_unbounded() {
    let mut redo = payload(300_000);
    redo.reads = (0..3000)
        .map(|index| nodedb_types::calvin::VersionedReadEntry {
            engine: nodedb_types::calvin::EngineTag::Document,
            collection: format!("{index:032}"),
            key: nodedb_types::calvin::ReadKeyIdent::Predicate,
            home_vshard: None,
        })
        .collect();
    let RedoProposal::Chunked { last, .. } =
        session_redo_proposal(target(), &redo, 64 * 1024).expect("build")
    else {
        panic!("a 300 KB redo travels chunked");
    };
    assert_eq!(*final_keys(&last), RedoStreamKeys::Unbounded);
}

#[test]
fn a_redo_within_the_limit_travels_inline() {
    let proposal = session_redo_proposal(target(), &payload(100), 64 * 1024).expect("build");
    assert!(matches!(proposal, RedoProposal::Inline(_)));
}

#[test]
fn a_redo_past_the_limit_travels_in_chunks_that_fit_the_limit() {
    let limit = 64 * 1024;
    let proposal = session_redo_proposal(target(), &payload(300_000), limit).expect("build");
    let RedoProposal::Chunked {
        stream,
        chunks,
        last,
    } = proposal
    else {
        panic!("a 300 KB redo must travel chunked");
    };
    assert_eq!(
        stream,
        RedoStreamId::Session {
            vshard: 3,
            idempotency_key: last.idempotency_key
        }
    );
    assert!(chunks.len() >= 5);
    for chunk in &chunks {
        assert!(chunk.encode().expect("encode").len() + ENTRY_STAMP_BYTES <= limit);
    }
    let ReplicatedWrite::TransactionRedo {
        body: RedoBody::Chunked { count, len, .. },
        ..
    } = last.write
    else {
        panic!("the final entry names its stream");
    };
    assert_eq!(count as usize, chunks.len());
    let joined: Vec<u8> = chunks
        .iter()
        .flat_map(|chunk| match &chunk.write {
            ReplicatedWrite::RedoChunk { bytes, .. } => bytes.clone(),
            other => panic!("expected a chunk, got {other:?}"),
        })
        .collect();
    assert_eq!(joined.len() as u64, len);
    assert_eq!(
        RedoContent::from_framed(&joined).expect("content").redo,
        payload(300_000).redo
    );
}
