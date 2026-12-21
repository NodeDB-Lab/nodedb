use std::sync::Arc;

use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::{DimSpec, DimType};
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_array::types::domain::{Domain, DomainBound};
use nodedb_types::{Surrogate, TenantId};

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;

fn schema() -> Arc<nodedb_array::schema::ArraySchema> {
    Arc::new(
        ArraySchemaBuilder::new("vs")
            .dim(DimSpec::new(
                "x",
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(100)),
            ))
            .attr(AttrSpec::new("v", AttrType::Int64, true))
            .tile_extents(vec![10])
            .build()
            .expect("schema"),
    )
}

fn cell(x: i64, stamp: i64) -> ArrayPutCell {
    ArrayPutCell {
        coord: vec![CoordValue::Int64(x)],
        attrs: vec![CellValue::Int64(x)],
        surrogate: Surrogate::new(x as u32 + 1),
        system_from_ms: stamp,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    }
}

/// A write stamps a fresh ordinal of the shared clock, ignoring the
/// carried value. A Calvin ordinal below a stored version rises one
/// above it, so the new version sorts after the stored one.
#[test]
fn a_write_stamps_above_every_stored_version() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let aid = ArrayId::new(TenantId::new(1), "vs");
    core.array_engine
        .open_array(aid.clone(), schema(), 0x5)
        .expect("open");

    let mut first = vec![cell(1, 7)];
    let stamp = core.stamp_array_puts(&aid, 0, &mut first).expect("stamp");
    assert_ne!(stamp, 7, "the carried value never decides the version");
    assert_eq!(first[0].system_from_ms, stamp);
    core.array_engine
        .put_cells(&aid, 0, first, 1)
        .expect("put first");

    core.apply_scope.calvin_txn_ordinal = Some(stamp - 1_000);
    let mut second = vec![cell(2, 0)];
    let raised = core.stamp_array_puts(&aid, 0, &mut second).expect("stamp");
    assert_eq!(raised, stamp + 1);
    core.apply_scope.calvin_txn_ordinal = None;
    assert!(core.bitemporal_ordinal() > raised, "the stamp folded in");
}

/// A version under another placement never raises a write: each
/// replica interleaves two placements' applies in its own order.
#[test]
fn a_write_raises_only_above_its_own_placement() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let aid = ArrayId::new(TenantId::new(1), "vs");
    core.array_engine
        .open_array(aid.clone(), schema(), 0x5)
        .expect("open");
    let ahead = core.hlc.peek().saturating_add(9_000_000_000_000);
    core.array_engine
        .put_cells(&aid, 5, vec![cell(1, ahead)], 1)
        .expect("put on placement 5");

    let base = ahead - 1_000;
    core.apply_scope.replicated_ordinal = Some(base);
    let mut other = vec![cell(2, 0)];
    let stamp = core
        .stamp_array_puts(&aid, 6, &mut other)
        .expect("stamp on placement 6");
    assert_eq!(stamp, base, "placement 6 holds no version to raise above");
    let mut same = vec![cell(1, 0)];
    let raised = core
        .stamp_array_puts(&aid, 5, &mut same)
        .expect("stamp on placement 5");
    assert_eq!(
        raised,
        ahead + 1,
        "placement 5 raises above its own version"
    );
    core.apply_scope.replicated_ordinal = None;
}

/// Restored stamps fold into the clock: a later write stamps above the
/// highest of them.
#[test]
fn restored_stamps_fold_into_the_clock() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let aid = ArrayId::new(TenantId::new(1), "vs");
    core.array_engine
        .open_array(aid.clone(), schema(), 0x5)
        .expect("open");
    let ahead = core.hlc.peek().saturating_add(9_000_000_000_000);

    let tombstones = vec![ArrayDeleteCell {
        coord: vec![CoordValue::Int64(1)],
        system_from_ms: ahead,
        erasure: false,
    }];
    core.fold_restored_array_stamps(&[cell(1, 70)], &tombstones);
    assert!(core.hlc.peek() >= ahead, "the highest stamp folded in");

    let mut live = vec![cell(3, 70)];
    core.stamp_array_puts(&aid, 0, &mut live).expect("stamp");
    assert!(live[0].system_from_ms > ahead, "a live write stamps fresh");
}

/// Opening an array whose versions sit ahead of the clock folds them in,
/// so a later cut covers them.
#[test]
fn an_opened_array_folds_its_newest_version() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let aid = ArrayId::new(TenantId::new(1), "vs");
    core.array_engine
        .open_array(aid.clone(), schema(), 0x5)
        .expect("open");
    let ahead = core.hlc.peek().saturating_add(9_000_000_000_000);
    core.array_engine
        .put_cells(&aid, 0, vec![cell(1, ahead)], 1)
        .expect("put");
    core.fold_array_versions(&aid);
    assert!(core.hlc.peek() >= ahead);
}
