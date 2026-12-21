use super::*;

use nodedb_types::Surrogate;
use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::sync::wire::SyncProvenance;
use nodedb_types::{DatabaseId, QualifiedCollection};

fn prov(seq: u64) -> SyncProvenance {
    SyncProvenance {
        producer_id: 1,
        epoch: 1,
        stream_id: 1,
        seq,
    }
}

fn point(x: f64, y: f64) -> SridGeometry {
    SridGeometry::wgs84(Geometry::point(x, y))
}

#[test]
fn insert_emits_spatial_put_sub_record() {
    let op = SpatialOp::Insert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "places"),
        field: "loc".to_string(),
        surrogate: Surrogate::new(7),
        geometry: point(10.0, 20.0),
        provenance: Some(prov(1)),
    };
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_spatial_op(&op, &mut ops).expect("serialize insert");
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].record_type, RecordType::SpatialPut as u32);

    let decoded = nodedb_wal::record::SpatialPutPayload::from_bytes(&ops[0].payload)
        .expect("decode SpatialPutPayload");
    assert_eq!(decoded.collection, "places");
    assert_eq!(decoded.field, "loc");
    let geom: SridGeometry =
        zerompk::from_msgpack(&decoded.geometry_bytes).expect("decode geometry");
    assert_eq!(geom, point(10.0, 20.0));
}

#[test]
fn delete_emits_spatial_delete_sub_record() {
    let op = SpatialOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "places"),
        field: "loc".to_string(),
        surrogate: Some(Surrogate::new(7)),
        provenance: Some(prov(2)),
    };
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_spatial_op(&op, &mut ops).expect("serialize delete");
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].record_type, RecordType::SpatialDelete as u32);

    let decoded = nodedb_wal::record::SpatialDeletePayload::from_bytes(&ops[0].payload)
        .expect("decode SpatialDeletePayload");
    assert_eq!(decoded.collection, "places");
    assert_eq!(decoded.field, "loc");
}

#[test]
fn scan_emits_nothing() {
    let op = SpatialOp::Scan {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "places"),
        field: "loc".to_string(),
        predicate: nodedb_physical::physical_plan::SpatialPredicate::Intersects,
        query_geometry: point(0.0, 0.0),
        distance_meters: 0.0,
        attribute_filters: Vec::new(),
        limit: 10,
        projection: Vec::new(),
        rls_filters: Vec::new(),
        prefilter: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    };
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_spatial_op(&op, &mut ops).expect("serialize scan");
    assert!(ops.is_empty(), "read-only scan emits no sub-record");
}

/// A SQL spatial insert carries no provenance. It resolves to a
/// `SpatialPut` with the empty provenance, never a dropped write.
#[test]
fn insert_without_provenance_resolves_with_the_empty_provenance() {
    let op = SpatialOp::Insert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "places"),
        field: "loc".to_string(),
        surrogate: Surrogate::new(1),
        geometry: point(1.0, 1.0),
        provenance: None,
    };
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_spatial_op(&op, &mut ops).expect("serialize insert");
    assert_eq!(ops.len(), 1, "the insert is never dropped");
    assert_eq!(ops[0].record_type, RecordType::SpatialPut as u32);
    let decoded = nodedb_wal::record::SpatialPutPayload::from_bytes(&ops[0].payload)
        .expect("decode SpatialPutPayload");
    assert_eq!(decoded.provenance, SyncProvenance::default());
}

/// A SQL spatial delete carries no provenance. It resolves to a
/// `SpatialDelete` with the empty provenance, never a dropped write.
#[test]
fn delete_without_provenance_resolves_with_the_empty_provenance() {
    let op = SpatialOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "places"),
        field: "loc".to_string(),
        surrogate: Some(Surrogate::new(1)),
        provenance: None,
    };
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_spatial_op(&op, &mut ops).expect("serialize delete");
    assert_eq!(ops.len(), 1, "the delete is never dropped");
    assert_eq!(ops[0].record_type, RecordType::SpatialDelete as u32);
    let decoded = nodedb_wal::record::SpatialDeletePayload::from_bytes(&ops[0].payload)
        .expect("decode SpatialDeletePayload");
    assert_eq!(decoded.provenance, SyncProvenance::default());
}
