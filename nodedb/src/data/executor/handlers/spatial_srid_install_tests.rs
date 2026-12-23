// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::geometry::Srid;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;

const TID: u64 = 1;

fn redo(srid: u32) -> SpatialSridRedo {
    SpatialSridRedo {
        collection: "places".into(),
        field: "loc".into(),
        srid,
    }
}

#[test]
fn an_install_fixes_the_srid_of_an_index_with_no_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

    assert!(core.replay_spatial_srid(
        DatabaseId::DEFAULT,
        TID,
        1,
        redo(3857),
        &nodedb_wal::TombstoneSet::default(),
    ));

    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        "places".to_string(),
        "loc".to_string(),
    );
    let rtree = core.spatial_indexes.get(&key).expect("index");
    assert!(rtree.is_empty());
    assert!(rtree.srid_fixed());
    assert!(!rtree.accepts_srid(Srid::WGS84));
    let refused = core.check_restored_spatial_srid(DatabaseId::DEFAULT, TID, &redo(4326));
    assert!(
        matches!(refused, Err(crate::Error::MixedSrid { .. })),
        "{refused:?}"
    );
    core.check_restored_spatial_srid(DatabaseId::DEFAULT, TID, &redo(3857))
        .expect("the same SRID");
}
