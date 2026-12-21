use nodedb_array::types::ArrayId;

use super::*;
use crate::control::array_catalog::ArrayCatalogEntry;

fn mirror_with(db: u64, name: &str, incarnation: Hlc) -> ArrayCatalog {
    let mut mirror = ArrayCatalog::new();
    mirror
        .register(ArrayCatalogEntry {
            array_id: ArrayId::in_database(TenantId::new(1), DatabaseId::new(db), name),
            name: name.to_string(),
            schema_msgpack: vec![0x90],
            schema_hash: 7,
            created_at_ms: 0,
            prefix_bits: 8,
            audit_retain_ms: None,
            minimum_audit_retain_ms: None,
            modification_hlc: incarnation,
            incarnation,
        })
        .expect("register");
    mirror
}

#[test]
fn a_qualified_name_reads_its_own_database() {
    let incarnation = Hlc::new(70, 0);
    let mirror = mirror_with(5, "grid", incarnation);
    let named = nodedb_types::QualifiedCollection::new(DatabaseId::new(5), "grid");
    assert_eq!(
        array_incarnation_of(
            &mirror,
            TenantId::new(1),
            DatabaseId::new(5),
            named.as_str()
        )
        .expect("qualified name"),
        incarnation
    );
    assert_eq!(
        array_incarnation_of(&mirror, TenantId::new(1), DatabaseId::DEFAULT, "other")
            .expect("bare name"),
        Hlc::ZERO
    );
}

/// The gate is the array's incarnation gate, never a collection gate.
#[test]
fn the_gate_is_the_arrays_own() {
    let incarnation = Hlc::new(71, 0);
    let mirror = mirror_with(0, "grid", incarnation);
    assert_eq!(
        array_gate_key(
            &mirror,
            TenantId::new(1),
            DatabaseId::DEFAULT,
            "grid",
            incarnation
        )
        .expect("bare name"),
        Some(GateKey::Array(incarnation))
    );
}

/// A recreated array holds another incarnation: the planned one is gone.
#[test]
fn a_recreated_array_no_longer_holds_the_planned_incarnation() {
    let mirror = mirror_with(0, "grid", Hlc::new(73, 0));
    assert!(
        array_holds_incarnation(
            &mirror,
            TenantId::new(1),
            DatabaseId::DEFAULT,
            "grid",
            Hlc::new(73, 0)
        )
        .expect("bare name")
    );
    assert!(
        !array_holds_incarnation(
            &mirror,
            TenantId::new(1),
            DatabaseId::DEFAULT,
            "grid",
            Hlc::new(72, 0)
        )
        .expect("bare name")
    );
}
