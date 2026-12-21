use nodedb_columnar::MutationEngine;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::value::Value;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;

fn key() -> ColumnarKey {
    (DatabaseId::DEFAULT, TenantId::new(1), "hist".to_string())
}

fn charged(core: &super::super::CoreLoop) -> usize {
    core.maintenance
        .version_purge
        .columnar_history
        .get(&key())
        .map_or(0, |(bytes, _)| *bytes)
}

/// Overwrites raise the charge, a purge lowers it to what stays, and a
/// dropped collection releases it.
#[test]
fn the_charge_follows_the_history() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("valid");
    let mut engine = MutationEngine::new("hist".to_string(), schema);
    for ordinal in 1..=20 {
        engine
            .insert(&[Value::Integer(1), Value::Integer(ordinal)], ordinal)
            .expect("overwrite");
    }
    core.columnar_engines.insert(key(), engine);
    core.recharge_columnar_history(&key());
    let grown = charged(&core);
    assert!(grown > 0);
    let allocated = core.governor.budget(EngineId::Columnar).allocated();
    assert!(allocated >= grown);

    core.purge_columnar_versions_below(key().0, key().1, "hist", 20);
    assert!(
        charged(&core) < grown,
        "the purge releases the removed versions"
    );

    core.columnar_engines.remove(&key());
    core.recharge_all_columnar_history();
    assert_eq!(
        charged(&core),
        0,
        "a dropped collection releases its charge"
    );
}
