use super::*;
use crate::wal::{VectorRestoreLive, VectorRestoreNode};

fn redo() -> VectorRestoreRedo {
    VectorRestoreRedo {
        collection: "docs".into(),
        field_name: String::new(),
        surrogate: 3,
        dim: 2,
        multi: false,
        ended: vec![VectorRestoreNode {
            vector: vec![1.0, 0.0],
            sys_from: 10,
            sys_to: 20,
        }],
        live: Some(VectorRestoreLive {
            vectors: vec![vec![0.0, 1.0]],
            sys_from: 20,
        }),
        end_live_at: None,
        vector_primary: false,
        sidecar: Vec::new(),
        primary_index: None,
        clone_copy_at: None,
    }
}

fn version(sys_from: i64, body: Option<&[u8]>) -> VectorSidecarVersion {
    VectorSidecarVersion {
        sys_from,
        valid_from_ms: i64::MIN,
        valid_until_ms: i64::MAX,
        body: body.map(<[u8]>::to_vec),
    }
}

/// A live sidecar version spans to the next version, a tombstone's
/// included. A tombstone spans nothing.
#[test]
fn sidecar_versions_span_to_their_successor() {
    let versions = [
        version(10, Some(b"a")),
        version(20, None),
        version(30, Some(b"b")),
    ];
    assert_eq!(
        sidecar_spans(&versions),
        vec![
            BackedUpSpan {
                sys_from: 10,
                sys_to: Some(20),
            },
            BackedUpSpan {
                sys_from: 30,
                sys_to: None,
            },
        ]
    );
}

/// Every sidecar version above the destination's newest installs at its
/// own system time. One set again installs the backup's newest version
/// at the stamp. A write after the cut keeps the destination's sidecar.
#[test]
fn sidecar_versions_install_as_their_plan_chooses() {
    let versions = vec![
        version(10, Some(b"a")),
        version(20, None),
        version(30, Some(b"b")),
    ];
    let spans = sidecar_spans(&versions);

    let plan = plan_key(&spans, None, false, 5_000, 3_000);
    assert_eq!(plan_sidecar(versions.clone(), plan, None), versions);

    let plan = plan_key(&spans, Some(15), true, 5_000, 3_000);
    let kept = plan_sidecar(versions.clone(), plan, Some(15));
    let kept: Vec<i64> = kept.iter().map(|v| v.sys_from).collect();
    assert_eq!(kept, vec![20, 30]);

    let plan = plan_key(&spans, Some(2_500), true, 5_000, 3_000);
    let again = plan_sidecar(versions.clone(), plan, Some(2_500));
    assert_eq!(again, vec![version(5_000, Some(b"b"))]);

    let plan = plan_key(&spans, Some(3_001), true, 5_000, 3_000);
    assert!(plan_sidecar(versions, plan, Some(3_001)).is_empty());
}

/// A client write after the cut survives: nothing installs.
#[test]
fn a_write_after_the_cut_survives() {
    let plan = plan_key(&spans(&redo()), Some(3_001), true, 5_000, 3_000);
    assert_eq!(apply_plan(redo(), plan), None);
}

/// Nodes above the destination's newest ordinal install, and the
/// destination's live node ends at the first one's start.
#[test]
fn nodes_above_the_destination_install_at_their_spans() {
    let plan = plan_key(&spans(&redo()), Some(15), true, 5_000, 3_000);
    let kept = apply_plan(redo(), plan).expect("kept");
    assert!(kept.ended.is_empty());
    assert_eq!(kept.live.as_ref().map(|l| l.sys_from), Some(20));
    assert_eq!(kept.end_live_at, Some(20));
}

/// A destination at or below the cut and above every backed-up node gets
/// the backup's live vector again at the stamp.
#[test]
fn a_newer_destination_below_the_cut_is_set_again() {
    let plan = plan_key(&spans(&redo()), Some(2_500), true, 5_000, 3_000);
    let again = apply_plan(redo(), plan).expect("again");
    assert!(again.ended.is_empty());
    assert_eq!(again.live.as_ref().map(|l| l.sys_from), Some(5_000));
    assert_eq!(again.end_live_at, Some(5_000));
}

/// A row the backup holds deleted ends the destination's live node.
#[test]
fn a_deleted_row_ends_the_destinations_node() {
    let mut deleted = redo();
    deleted.live = None;
    let plan = plan_key(&spans(&deleted), Some(2_500), true, 5_000, 3_000);
    let again = apply_plan(deleted, plan).expect("again");
    assert!(again.live.is_none());
    assert_eq!(again.end_live_at, Some(5_000));
}

/// Against a real index: a client write after the cut keeps the row,
/// and a destination node at or below it gets the backup's vector again.
#[test]
fn a_vector_row_against_the_destination_index() {
    use nodedb_vector::collection::VectorCollection;
    use nodedb_vector::hnsw::HnswParams;

    let s = Surrogate::new(3);
    let backup = spans(&redo());

    let mut after = VectorCollection::new(2, HnswParams::default());
    after.insert_at(vec![0.7, 0.7], s, 3_500).expect("write");
    let (newest, live) = after.row_newest_ordinal(s);
    assert_eq!(
        plan_key(&backup, newest, live, 5_000, 3_000),
        KeyRestore::Keep
    );

    let mut before = VectorCollection::new(2, HnswParams::default());
    before.insert_at(vec![0.7, 0.7], s, 2_500).expect("write");
    let (newest, live) = before.row_newest_ordinal(s);
    let plan = plan_key(&backup, newest, live, 5_000, 3_000);
    let again = apply_plan(redo(), plan).expect("set again");
    let at = again.end_live_at.expect("ends the destination's node");
    before.end_surrogate_at(s, at);
    let live_again = again.live.expect("the backup's vector");
    for vector in live_again.vectors {
        before
            .insert_at(vector, s, live_again.sys_from)
            .expect("install");
    }
    assert_eq!(
        before.vector_for_surrogate_at(s, 6_000),
        Some(vec![0.0, 1.0])
    );
    assert_eq!(
        before.vector_for_surrogate_at(s, 4_000),
        Some(vec![0.7, 0.7])
    );
}
