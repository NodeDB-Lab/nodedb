use super::*;
use crate::control::wal_replication::types::ReplicatedIdentity;
use crate::wal::CalvinStamp;
use crate::wal::redo::frame::frame_resolved_lists;
use crate::wal::{RedoPublish, RedoRowChange, RedoRowKind, RedoRowSource, RedoSubRecord};

fn content() -> RedoContent {
    RedoContent {
        redo: RedoRecord {
            version: 1,
            ops: (0..50u8)
                .map(|b| RedoSubRecord {
                    record_type: 3,
                    payload: vec![b; 64],
                })
                .collect(),
            calvin_stamp: Some(CalvinStamp {
                epoch: 4,
                position: 2,
                vshard_id: 9,
                mirror_database: None,
            }),
            cross_shard_applied: None,
            row_sources: vec![RedoRowSource {
                collection: "orders".into(),
                event_source: 2,
                rows: vec!["o1".into()],
            }],
            publishes: vec![RedoPublish {
                owner: "t".into(),
                database_id: 0,
                tenant_id: 1,
                topic: "events".into(),
                payload: "{}".into(),
                metadata_floor: 3,
                position: None,
            }],
            row_changes: vec![RedoRowChange {
                collection: "orders".into(),
                row: "o1".into(),
                kind: RedoRowKind::Insert,
            }],
            user_roles: vec!["writer".into()],
            sum_targets: Vec::new(),
            pins: RedoPins::default(),
        },
        sum_targets: Vec::new(),
        identities: vec![ReplicatedIdentity {
            collection: "orders".into(),
            pk_bytes: b"o1".to_vec(),
            surrogate: 5,
        }],
        reads: Vec::new(),
        pins: RedoPins {
            configs: vec![std::sync::Arc::new(
                nodedb_physical::physical_plan::ConfigPin {
                    key: nodedb_physical::physical_plan::ConfigPinKey {
                        database_id: nodedb_types::DatabaseId::DEFAULT,
                        tenant_id: nodedb_types::TenantId::new(1),
                        collection: "orders".into(),
                    },
                    digest: 3,
                    wire: vec![7; 40].into(),
                },
            )],
            crs: Some(std::sync::Arc::new(
                nodedb_physical::physical_plan::CrsPin {
                    digest: 4,
                    bytes: vec![0x90].into(),
                },
            )),
        },
    }
}

#[test]
fn framed_content_round_trips() {
    let content = content();
    let framed = content.to_framed().expect("frame");
    assert_eq!(RedoContent::from_framed(&framed).expect("decode"), content);
}

/// The header frames a proposer writes, joined to the parts a resolving
/// core frames, decode as the whole content framed at once.
#[test]
fn header_frames_and_resolved_parts_join_to_one_decode() {
    let content = content();
    let mut joined = Vec::new();
    let mut header = content.clone();
    header.redo.ops.clear();
    header.redo.row_changes.clear();
    header.redo.row_sources.clear();
    header.push_header_frames(&mut joined).expect("header");
    let parts = frame_resolved_lists(
        content.redo.row_sources.clone(),
        content.redo.ops.clone(),
        content.redo.row_changes.clone(),
        256,
    )
    .expect("parts");
    assert!(parts.parts.len() > 4);
    for part in &parts.parts {
        joined.extend_from_slice(part);
    }
    assert_eq!(joined, content.to_framed().expect("frame"));
    assert_eq!(RedoContent::from_framed(&joined).expect("decode"), content);
}

#[test]
fn content_without_its_header_first_is_refused() {
    let content = content();
    let mut framed = Vec::new();
    push_frame(&mut framed, RedoFrameTag::Op, &content.redo.ops[0]).expect("op");
    framed.extend(content.to_framed().expect("frame"));
    assert!(RedoContent::from_framed(&framed).is_err());
    assert!(RedoContent::from_framed(&[]).is_err());
}

#[test]
fn content_with_two_headers_is_refused() {
    let framed = content().to_framed().expect("frame");
    let mut twice = framed.clone();
    twice.extend(framed);
    assert!(RedoContent::from_framed(&twice).is_err());
}
