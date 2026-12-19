// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::schema::array_schema::ArraySchema;
use crate::schema::attr_spec::{AttrSpec, AttrType};
use crate::schema::cell_order::{CellOrder, TileOrder};
use crate::schema::dim_spec::{DimSpec, DimType};
use crate::sync::hlc::HlcGenerator;
use crate::sync::replica_id::ReplicaId;
use crate::types::domain::{Domain, DomainBound};

fn replica(id: u64) -> ReplicaId {
    ReplicaId::new(id)
}

fn generator(id: u64) -> HlcGenerator {
    HlcGenerator::new(replica(id))
}

fn simple_schema(name: &str) -> ArraySchema {
    ArraySchema {
        name: name.into(),
        dims: vec![DimSpec::new(
            "x",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(99)),
        )],
        attrs: vec![AttrSpec::new("v", AttrType::Float64, true)],
        tile_extents: vec![10],
        cell_order: CellOrder::RowMajor,
        tile_order: TileOrder::RowMajor,
        georef: None,
    }
}

#[test]
fn from_schema_then_to_schema_roundtrips() {
    let g = generator(1);
    let schema = simple_schema("arr");
    let doc = SchemaDoc::from_schema(replica(1), &schema, &g).unwrap();
    let back = doc.to_schema().unwrap();
    assert_eq!(schema, back);
    assert!(doc.schema_hlc() > Hlc::ZERO);
}

#[test]
fn replace_schema_bumps_hlc() {
    let g = generator(1);
    let schema = simple_schema("arr");
    let mut doc = SchemaDoc::from_schema(replica(1), &schema, &g).unwrap();
    let hlc_before = doc.schema_hlc();

    let schema2 = simple_schema("arr2");
    doc.replace_schema(&schema2, &g).unwrap();
    assert!(doc.schema_hlc() > hlc_before);
    assert_eq!(doc.to_schema().unwrap(), schema2);
}

#[test]
fn export_then_import_converges() {
    let g_a = generator(1);
    let schema = simple_schema("shared");
    let doc_a = SchemaDoc::from_schema(replica(1), &schema, &g_a).unwrap();
    let snapshot = doc_a.export_snapshot().unwrap();

    let g_b = generator(2);
    let mut doc_b = SchemaDoc::new(replica(2));
    doc_b
        .import_snapshot(&snapshot, doc_a.schema_hlc(), &g_b)
        .unwrap();

    assert_eq!(doc_a.to_schema().unwrap(), doc_b.to_schema().unwrap());
}

#[test]
fn import_observes_remote_hlc() {
    let g_a = generator(1);
    let schema = simple_schema("x");
    let doc_a = SchemaDoc::from_schema(replica(1), &schema, &g_a).unwrap();
    let remote_hlc = doc_a.schema_hlc();
    let snapshot = doc_a.export_snapshot().unwrap();

    let g_b = generator(2);
    let mut doc_b = SchemaDoc::new(replica(2));
    doc_b.import_snapshot(&snapshot, remote_hlc, &g_b).unwrap();

    // After import, any new local write must produce hlc > remote_hlc.
    doc_b.replace_schema(&simple_schema("x2"), &g_b).unwrap();
    assert!(doc_b.schema_hlc() > remote_hlc);
}

#[test]
fn import_garbage_errors() {
    let g = generator(1);
    let mut doc = SchemaDoc::new(replica(1));
    // Prefix with a valid version byte so we get past the envelope check
    // and into Loro's own parser — which should reject the payload.
    let mut bad = vec![LORO_FORMAT_VERSION];
    bad.extend_from_slice(b"not valid loro data");
    let result = doc.import_snapshot(&bad, Hlc::ZERO, &g);
    assert!(result.is_err());
}

#[test]
fn export_snapshot_has_version_prefix() {
    let g = generator(1);
    let schema = simple_schema("arr");
    let doc = SchemaDoc::from_schema(replica(1), &schema, &g).unwrap();
    let snapshot = doc.export_snapshot().unwrap();
    assert!(!snapshot.is_empty());
    assert_eq!(snapshot[0], LORO_FORMAT_VERSION);
}

#[test]
fn pre_import_admission_rejections_preserve_schema_and_hlc() {
    let generator = generator(1);
    let baseline = simple_schema("baseline");
    let mut doc = SchemaDoc::from_schema(replica(1), &baseline, &generator).unwrap();
    let before_hlc = doc.schema_hlc();
    let limits = SchemaSnapshotLimits {
        max_bytes: 1,
        max_operations: 1,
    };
    let result =
        doc.import_snapshot_with_limits(&[LORO_FORMAT_VERSION, 0], Hlc::ZERO, &generator, limits);
    assert!(matches!(
        result,
        Err(ArrayError::LoroSnapshotTooLarge { .. })
    ));
    assert_eq!(doc.to_schema().unwrap(), baseline);
    assert_eq!(doc.schema_hlc(), before_hlc);

    let result = doc.import_snapshot_with_limits(
        &[LORO_FORMAT_VERSION, 0xff],
        Hlc::ZERO,
        &generator,
        SchemaSnapshotLimits::default(),
    );
    assert!(matches!(
        result,
        Err(ArrayError::LoroSnapshotMalformed { .. })
    ));
    assert_eq!(doc.to_schema().unwrap(), baseline);
    assert_eq!(doc.schema_hlc(), before_hlc);
}

#[test]
fn operation_admission_rejects_before_mutating_replicated_schema() {
    let source_generator = generator(2);
    let source =
        SchemaDoc::from_schema(replica(2), &simple_schema("source"), &source_generator).unwrap();
    let snapshot = source.export_snapshot().unwrap();

    let target_generator = generator(1);
    let baseline = simple_schema("baseline");
    let mut target = SchemaDoc::from_schema(replica(1), &baseline, &target_generator).unwrap();
    let before_hlc = target.schema_hlc();
    let result = target.import_snapshot_replicated_with_limits(
        &snapshot,
        source.schema_hlc(),
        SchemaSnapshotLimits {
            max_bytes: snapshot.len(),
            max_operations: 0,
        },
    );
    assert!(matches!(
        result,
        Err(ArrayError::LoroSnapshotOperationLimitExceeded { .. })
    ));
    assert_eq!(target.to_schema().unwrap(), baseline);
    assert_eq!(target.schema_hlc(), before_hlc);
}

#[test]
fn import_snapshot_rejects_wrong_version() {
    let g_a = generator(1);
    let schema = simple_schema("v");
    let doc_a = SchemaDoc::from_schema(replica(1), &schema, &g_a).unwrap();
    let mut snapshot = doc_a.export_snapshot().unwrap();

    // Corrupt the version byte.
    snapshot[0] = LORO_FORMAT_VERSION.wrapping_add(1);

    let g_b = generator(2);
    let mut doc_b = SchemaDoc::new(replica(2));
    let err = doc_b
        .import_snapshot(&snapshot, doc_a.schema_hlc(), &g_b)
        .unwrap_err();
    assert!(
        matches!(
            err,
            ArrayError::LoroSnapshotVersionMismatch { expected, got }
                if expected == LORO_FORMAT_VERSION && got == LORO_FORMAT_VERSION.wrapping_add(1)
        ),
        "unexpected error: {err}"
    );
}

#[test]
fn import_snapshot_replicated_rejects_wrong_version() {
    let g_a = generator(1);
    let schema = simple_schema("v2");
    let doc_a = SchemaDoc::from_schema(replica(1), &schema, &g_a).unwrap();
    let mut snapshot = doc_a.export_snapshot().unwrap();

    snapshot[0] = 0; // version 0 has never existed

    let mut doc_b = SchemaDoc::new(replica(2));
    let err = doc_b
        .import_snapshot_replicated(&snapshot, doc_a.schema_hlc())
        .unwrap_err();
    assert!(
        matches!(
            err,
            ArrayError::LoroSnapshotVersionMismatch { expected, got }
                if expected == LORO_FORMAT_VERSION && got == 0
        ),
        "unexpected error: {err}"
    );
}

#[test]
fn import_snapshot_rejects_remote_hlc_over_max_without_mutating_doc_or_generator() {
    let g_a = generator(1);
    let doc_a = SchemaDoc::from_schema(replica(1), &simple_schema("remote"), &g_a).unwrap();
    let snapshot = doc_a.export_snapshot().unwrap();

    let g_b = generator(2);
    let baseline = simple_schema("baseline");
    let mut doc_b = SchemaDoc::from_schema(replica(2), &baseline, &g_b).unwrap();
    let before_hlc = doc_b.schema_hlc();
    let bad_hlc = Hlc {
        physical_ms: crate::sync::hlc::MAX_PHYSICAL_MS + 1,
        logical: 0,
        replica_id: replica(1),
    };
    let err = doc_b.import_snapshot(&snapshot, bad_hlc, &g_b).unwrap_err();
    assert!(matches!(err, ArrayError::InvalidHlc { .. }));
    assert_eq!(doc_b.to_schema().unwrap(), baseline);
    assert_eq!(doc_b.schema_hlc(), before_hlc);
    assert!(g_b.next().is_ok());
}

#[test]
fn import_snapshot_preserves_doc_and_hlc_when_observe_overflows_logical() {
    let g_a = generator(1);
    let doc_a = SchemaDoc::from_schema(replica(1), &simple_schema("remote"), &g_a).unwrap();
    let snapshot = doc_a.export_snapshot().unwrap();

    let g_b = generator(2);
    let baseline = simple_schema("baseline");
    let mut doc_b = SchemaDoc::from_schema(replica(2), &baseline, &g_b).unwrap();
    let before_hlc = doc_b.schema_hlc();
    let overflow_hlc = Hlc {
        physical_ms: crate::sync::hlc::MAX_PHYSICAL_MS,
        logical: u16::MAX,
        replica_id: replica(1),
    };
    let err = doc_b
        .import_snapshot(&snapshot, overflow_hlc, &g_b)
        .unwrap_err();
    assert!(matches!(err, ArrayError::InvalidHlc { .. }));
    assert_eq!(doc_b.to_schema().unwrap(), baseline);
    assert_eq!(doc_b.schema_hlc(), before_hlc);
    assert!(g_b.next().is_ok());
}

#[test]
fn import_snapshot_preserves_doc_hlc_and_generator_when_next_overflows_logical() {
    let g_a = generator(1);
    let doc_a = SchemaDoc::from_schema(replica(1), &simple_schema("remote"), &g_a).unwrap();
    let snapshot = doc_a.export_snapshot().unwrap();

    let g_b = generator(2);
    let baseline = simple_schema("baseline");
    let mut doc_b = SchemaDoc::from_schema(replica(2), &baseline, &g_b).unwrap();
    let before_hlc = doc_b.schema_hlc();
    let near_overflow_hlc = Hlc {
        physical_ms: crate::sync::hlc::MAX_PHYSICAL_MS,
        logical: u16::MAX - 1,
        replica_id: replica(1),
    };
    let err = doc_b
        .import_snapshot(&snapshot, near_overflow_hlc, &g_b)
        .unwrap_err();
    assert!(matches!(err, ArrayError::InvalidHlc { .. }));
    assert_eq!(doc_b.to_schema().unwrap(), baseline);
    assert_eq!(doc_b.schema_hlc(), before_hlc);
    assert!(g_b.next().is_ok());
}

#[test]
fn import_snapshot_preserves_generator_when_loro_import_fails() {
    let g = generator(2);
    let baseline = simple_schema("baseline");
    let mut doc = SchemaDoc::from_schema(replica(2), &baseline, &g).unwrap();
    let before_hlc = doc.schema_hlc();

    let mut bad = vec![LORO_FORMAT_VERSION];
    bad.extend_from_slice(b"not valid loro data");
    let future_hlc = Hlc {
        physical_ms: before_hlc.physical_ms + 1_000_000,
        logical: 0,
        replica_id: replica(1),
    };
    let err = doc.import_snapshot(&bad, future_hlc, &g).unwrap_err();
    assert!(matches!(
        err,
        ArrayError::LoroSnapshotMalformed { .. } | ArrayError::LoroError { .. }
    ));
    assert_eq!(doc.to_schema().unwrap(), baseline);
    assert_eq!(doc.schema_hlc(), before_hlc);
    assert!(g.next().unwrap().physical_ms < future_hlc.physical_ms);
}

#[test]
fn import_snapshot_replicated_preserves_doc_and_hlc_when_loro_import_fails() {
    let g = generator(2);
    let baseline = simple_schema("baseline");
    let mut doc = SchemaDoc::from_schema(replica(2), &baseline, &g).unwrap();
    let before_hlc = doc.schema_hlc();

    let mut bad = vec![LORO_FORMAT_VERSION];
    bad.extend_from_slice(b"not valid loro data");
    let committed = Hlc {
        physical_ms: before_hlc.physical_ms + 1_000,
        logical: 0,
        replica_id: replica(1),
    };
    let err = doc.import_snapshot_replicated(&bad, committed).unwrap_err();
    assert!(matches!(
        err,
        ArrayError::LoroSnapshotMalformed { .. } | ArrayError::LoroError { .. }
    ));
    assert_eq!(doc.to_schema().unwrap(), baseline);
    assert_eq!(doc.schema_hlc(), before_hlc);
}

#[test]
fn import_snapshot_commits_the_remote_schema_and_the_next_hlc_once() {
    let g_a = generator(1);
    let g_b = generator(2);
    let remote = simple_schema("remote");
    let doc_a = SchemaDoc::from_schema(replica(1), &remote, &g_a).unwrap();
    let snapshot = doc_a.export_snapshot().unwrap();

    let mut doc_b = SchemaDoc::from_schema(replica(2), &simple_schema("local"), &g_b).unwrap();
    doc_b
        .import_snapshot(&snapshot, doc_a.schema_hlc(), &g_b)
        .unwrap();
    assert_eq!(doc_b.schema_hlc().replica_id, replica(2));
    assert!(doc_b.schema_hlc() > doc_a.schema_hlc());
    assert!(doc_b.schema_hlc() < g_b.next().unwrap());
}

#[test]
fn replace_schema_preserves_doc_when_generator_fails() {
    let g = generator(1);
    let baseline = simple_schema("baseline");
    let mut doc = SchemaDoc::from_schema(replica(1), &baseline, &g).unwrap();
    let before_hlc = doc.schema_hlc();

    g.observe(Hlc {
        physical_ms: crate::sync::hlc::MAX_PHYSICAL_MS,
        logical: u16::MAX - 1,
        replica_id: replica(99),
    })
    .unwrap();

    let err = doc
        .replace_schema(&simple_schema("replacement"), &g)
        .unwrap_err();
    assert!(matches!(err, ArrayError::InvalidHlc { .. }));
    assert_eq!(doc.to_schema().unwrap(), baseline);
    assert_eq!(doc.schema_hlc(), before_hlc);
}

#[test]
fn import_with_ops_missing_history_is_refused_and_leaves_the_doc() {
    let generator = generator(1);
    let baseline = simple_schema("baseline");
    let mut doc = SchemaDoc::from_schema(replica(1), &baseline, &generator).unwrap();
    let before_hlc = doc.schema_hlc();

    let source = loro::LoroDoc::new();
    source.get_map("m").insert("first", 1).unwrap();
    source.commit();
    let seen = source.oplog_vv();
    source.get_map("m").insert("second", 2).unwrap();
    source.commit();
    let later_ops = source.export(loro::ExportMode::updates(&seen)).unwrap();
    let mut envelope = vec![LORO_FORMAT_VERSION];
    envelope.extend_from_slice(&later_ops);

    let result = doc.import_snapshot(&envelope, Hlc::ZERO, &generator);
    assert!(matches!(result, Err(ArrayError::LoroError { .. })));
    assert_eq!(doc.to_schema().unwrap(), baseline);
    assert_eq!(doc.schema_hlc(), before_hlc);
}
