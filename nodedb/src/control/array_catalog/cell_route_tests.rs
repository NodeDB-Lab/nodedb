use nodedb_array::types::ArrayId;

use super::*;
use crate::control::array_catalog::ArrayCatalogEntry;

fn row(db: u64, name: &str, incarnation: Hlc) -> ArrayCatalogEntry {
    ArrayCatalogEntry {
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
    }
}

fn at(mirror: &ArrayCatalog, db: u64, incarnation: Hlc) -> CellRoute {
    route(
        mirror,
        TenantId::new(1),
        DatabaseId::new(db),
        "grid",
        incarnation,
    )
}

#[test]
fn a_write_follows_its_moved_incarnation() {
    let mut mirror = ArrayCatalog::new();
    mirror
        .register(row(4, "grid", Hlc::new(10, 0)))
        .expect("register");
    assert_eq!(at(&mirror, 4, Hlc::new(10, 0)), CellRoute::Here);
    assert_eq!(
        at(&mirror, 3, Hlc::new(10, 0)),
        CellRoute::Moved(DatabaseId::new(4))
    );
}

/// A write for a dropped incarnation is superseded, even when a later
/// incarnation of the same name holds the key.
#[test]
fn a_write_for_a_dropped_incarnation_is_superseded() {
    let mut mirror = ArrayCatalog::new();
    assert_eq!(at(&mirror, 3, Hlc::new(10, 0)), CellRoute::Superseded);
    mirror
        .register(row(3, "grid", Hlc::new(20, 0)))
        .expect("register");
    assert_eq!(at(&mirror, 3, Hlc::new(10, 0)), CellRoute::Superseded);
    assert_eq!(at(&mirror, 3, Hlc::new(20, 0)), CellRoute::Here);
}

#[test]
fn an_unstamped_write_matches_by_key() {
    let mut mirror = ArrayCatalog::new();
    mirror
        .register(row(3, "grid", Hlc::new(20, 0)))
        .expect("register");
    assert_eq!(at(&mirror, 3, Hlc::ZERO), CellRoute::Here);
    assert_eq!(at(&mirror, 5, Hlc::ZERO), CellRoute::Superseded);
}
