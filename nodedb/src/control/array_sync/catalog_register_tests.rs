use super::*;
use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::{DimSpec, DimType};
use nodedb_array::types::domain::{Domain, DomainBound};

fn snapshot() -> (Vec<u8>, SchemaHlc) {
    let schema = ArraySchemaBuilder::new("synced")
        .dim(DimSpec::new(
            "x",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
        ))
        .attr(AttrSpec::new("v", AttrType::Int64, true))
        .tile_extents(vec![4])
        .build()
        .expect("schema");
    let hlc_gen = nodedb_array::sync::hlc::HlcGenerator::new(ReplicaId(7));
    let doc = SchemaDoc::from_schema(ReplicaId(7), &schema, &hlc_gen).expect("doc");
    (doc.export_snapshot().expect("snapshot"), doc.schema_hlc())
}

/// Two nodes that decode the same snapshot build the same row, so the
/// entry a sync proposes does not depend on which node received it.
#[test]
fn a_snapshot_decodes_to_one_catalog_row() {
    let (bytes, hlc) = snapshot();
    let first = catalog_entry_of(TenantId::new(9), DatabaseId::new(4), "synced", &bytes, hlc)
        .expect("decode");
    let second = catalog_entry_of(TenantId::new(9), DatabaseId::new(4), "synced", &bytes, hlc)
        .expect("decode");
    assert_eq!(first, second);
    assert_eq!(
        first.array_id,
        ArrayId::in_database(TenantId::new(9), DatabaseId::new(4), "synced")
    );
}

#[test]
fn a_corrupt_snapshot_is_refused() {
    let (_, hlc) = snapshot();
    assert!(
        catalog_entry_of(
            TenantId::new(9),
            DatabaseId::new(4),
            "synced",
            b"garbage",
            hlc
        )
        .is_err()
    );
}
