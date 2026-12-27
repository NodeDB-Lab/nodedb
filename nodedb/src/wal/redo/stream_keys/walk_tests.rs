use nodedb_physical::physical_plan::ResolvedSumTarget;
use nodedb_types::Surrogate;
use nodedb_types::calvin::{EngineTag, ReadKeyIdent};
use nodedb_types::sync::wire::SyncProvenance;
use nodedb_wal::record::RecordType;

use super::*;
use crate::wal::redo::frame::push_frame;

fn header(sum_targets: Vec<RedoSumTargets>) -> RedoContentHeader {
    RedoContentHeader {
        version: 1,
        calvin_stamp: None,
        cross_shard_applied: None,
        user_roles: Vec::new(),
        sum_targets,
        pins: Default::default(),
    }
}

fn read(collection: &str) -> VersionedReadEntry {
    VersionedReadEntry {
        engine: EngineTag::Document,
        collection: collection.into(),
        key: ReadKeyIdent::Predicate,
        home_vshard: None,
    }
}

fn sync_frame(producer_id: u64) -> RedoSubRecord {
    let provenance = SyncProvenance {
        producer_id,
        epoch: 1,
        stream_id: 42,
        seq: 1,
    };
    RedoSubRecord {
        record_type: RecordType::VectorPut as u32,
        payload: crate::control::server::wal_dispatch::encode_vector_put_payload(
            "v",
            &[1.0, 2.0],
            2,
            "",
            Surrogate::new(9),
            Some(&provenance),
        )
        .expect("encode vector put"),
    }
}

fn label_set() -> RedoSubRecord {
    RedoSubRecord {
        record_type: RecordType::GraphNodeLabelSet as u32,
        payload: crate::wal::NodeLabelRedo::live("n1", &["Person".to_owned()])
            .encode()
            .expect("encode label delta"),
    }
}

/// A content split into runs at every record walks to the keys of the
/// whole content at once.
#[test]
fn a_split_walk_names_the_keys_of_the_whole_content() {
    let targets = vec![RedoSumTargets {
        collection: "entries".into(),
        resolved: vec![ResolvedSumTarget::new("totals", "k", Surrogate::new(5))],
    }];
    let mut runs: Vec<Vec<u8>> = Vec::new();
    let mut run = Vec::new();
    push_frame(&mut run, RedoFrameTag::Header, &header(targets)).expect("header");
    runs.push(std::mem::take(&mut run));
    for collection in ["ledger", "", "ledger"] {
        push_frame(&mut run, RedoFrameTag::Read, &read(collection)).expect("read");
    }
    runs.push(std::mem::take(&mut run));
    for sub in [sync_frame(7), sync_frame(0), label_set(), sync_frame(7)] {
        push_frame(&mut run, RedoFrameTag::Op, &sub).expect("op");
        runs.push(std::mem::take(&mut run));
    }
    let mut walk = StreamKeysWalk::new();
    for run in &runs {
        walk.walk(run).expect("walk");
    }
    let expected = RedoStreamKeys::Declared(DeclaredStreamKeys {
        reads: vec!["".into(), "ledger".into()],
        sum_collections: vec!["entries".into(), "totals".into()],
        sync_streams: vec![RedoSyncStream {
            producer_id: 7,
            stream_id: 42,
        }],
        graph: true,
        crdt: false,
    });
    assert_eq!(walk.keys(), expected);
    assert_eq!(
        StreamKeysWalk::of_frames(&runs.concat()).expect("walk"),
        expected
    );
}

#[test]
fn crdt_ops_mark_crdt_stream_key() {
    let sub = RedoSubRecord {
        record_type: RecordType::CrdtDocOp as u32,
        payload: vec![1, 2, 3],
    };
    let mut frames = Vec::new();
    push_frame(&mut frames, RedoFrameTag::Op, &sub).expect("op");
    let keys = StreamKeysWalk::of_frames(&frames).expect("walk");
    assert_eq!(
        keys,
        RedoStreamKeys::Declared(DeclaredStreamKeys {
            crdt: true,
            ..DeclaredStreamKeys::default()
        })
    );
}

#[test]
fn a_record_that_does_not_decode_is_refused() {
    let mut frames = Vec::new();
    push_frame(&mut frames, RedoFrameTag::Read, &7u32).expect("frame");
    assert!(StreamKeysWalk::of_frames(&frames).is_err());
}
