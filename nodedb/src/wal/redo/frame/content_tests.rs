use super::*;
use crate::wal::redo::frame::push_frame;
use crate::wal::{PublishPosition, RedoStreamId};

fn header() -> RedoContentHeader {
    RedoContentHeader {
        version: 1,
        calvin_stamp: None,
        cross_shard_applied: None,
        user_roles: vec!["writer".into()],
        sum_targets: Vec::new(),
        pins: pins(),
    }
}

fn pins() -> nodedb_physical::physical_plan::RedoPins {
    use std::sync::Arc;

    use nodedb_physical::physical_plan::{ConfigPin, ConfigPinKey, CrsPin, RedoPins};
    RedoPins {
        configs: vec![Arc::new(ConfigPin {
            key: ConfigPinKey {
                database_id: nodedb_types::DatabaseId::DEFAULT,
                tenant_id: nodedb_types::TenantId::new(1),
                collection: "orders".into(),
            },
            digest: 11,
            wire: vec![0x90, 0x01].into(),
        })],
        crs: Some(Arc::new(CrsPin {
            digest: 12,
            bytes: vec![0x90].into(),
        })),
    }
}

fn publish() -> RedoPublish {
    RedoPublish {
        owner: "t".into(),
        database_id: 0,
        tenant_id: 1,
        topic: "events".into(),
        payload: "{}".into(),
        metadata_floor: 0,
        position: None,
    }
}

fn content() -> Vec<u8> {
    let mut out = Vec::new();
    push_frame(&mut out, RedoFrameTag::Header, &header()).expect("header");
    push_frame(&mut out, RedoFrameTag::Publish, &publish()).expect("publish");
    for byte in 0..3u8 {
        let op = RedoSubRecord {
            record_type: 7,
            payload: vec![byte; 8],
        };
        push_frame(&mut out, RedoFrameTag::Op, &op).expect("op");
    }
    out
}

fn reference() -> RedoStreamRef {
    RedoStreamRef {
        stream: RedoStreamId::Session {
            vshard: 1,
            idempotency_key: 2,
        },
        len: 0,
        chunks: Vec::new(),
        publish_position: Some(PublishPosition {
            partition: 1,
            epoch: 3,
            index: 9,
        }),
        entry: None,
        stamp_floor: None,
        keys: Default::default(),
    }
}

#[test]
fn content_decodes_in_runs_as_it_decodes_whole() {
    let bytes = content();
    let whole = FramedRedo::decode(&bytes).expect("decode");
    let mut builder = FramedRedoBuilder::default();
    let frames: Vec<_> = RedoFrames::new(&bytes).collect();
    let mut offset = 0;
    for frame in frames {
        let (_, body) = frame.expect("frame");
        let end = offset + super::super::codec::FRAME_HEAD_BYTES + body.len();
        builder.push(&bytes[offset..end]).expect("run");
        offset = end;
    }
    assert_eq!(builder.finish().expect("finish"), whole);
    assert_eq!(whole.ops.len(), 3);
    assert_eq!(whole.publishes.len(), 1);
}

#[test]
fn the_installed_record_takes_the_markers_stamp_and_the_publish_position() {
    let reference = reference();
    let marker = reference.marker(None, None, Vec::new()).expect("marker");
    let framed = FramedRedo::decode(&content()).expect("decode");
    let installed = framed
        .into_installed(&marker, &reference)
        .expect("installed");
    assert_eq!(installed.ops.len(), 3);
    assert_eq!(installed.user_roles, vec!["writer".to_string()]);
    // The stream header carries the pins to the installed record.
    assert_eq!(installed.pins, pins());
    assert_eq!(installed.publishes[0].position, reference.publish_position);
    assert_eq!(RedoStreamRef::of(&installed).expect("ref"), None);
}

#[test]
fn content_without_a_leading_header_is_refused() {
    let mut out = Vec::new();
    let op = RedoSubRecord {
        record_type: 7,
        payload: vec![1],
    };
    push_frame(&mut out, RedoFrameTag::Op, &op).expect("op");
    assert!(FramedRedo::decode(&out).is_err());
    assert!(FramedRedo::decode(&[]).is_err());
}
