use super::*;

fn barrier(index: u64, watermark: u64) -> StoredBarrier {
    StoredBarrier { index, watermark }
}

#[test]
fn settled_barriers_fold_into_the_one_that_still_binds() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    catalog.put_cut_floor(3, barrier(10, 100), 0).unwrap();
    catalog.put_cut_floor(3, barrier(20, 200), 5).unwrap();
    catalog.put_cut_floor(4, barrier(7, 70), 0).unwrap();
    assert_eq!(
        catalog.load_cut_floors().unwrap(),
        [
            (3, barrier(10, 100)),
            (3, barrier(20, 200)),
            (4, barrier(7, 70))
        ]
    );

    // Durable through 25: both barriers of group 3 lie below every entry
    // a restart delivers again, and the higher watermark binds them all.
    catalog.put_cut_floor(3, barrier(30, 300), 25).unwrap();
    assert_eq!(
        catalog.load_cut_floors().unwrap(),
        [
            (3, barrier(20, 200)),
            (3, barrier(30, 300)),
            (4, barrier(7, 70))
        ]
    );
}

#[test]
fn a_group_takes_several_barriers_in_one_write() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    assert!(catalog.group_cut_floors(3).unwrap().is_empty());
    catalog.put_cut_floor(3, barrier(40, 400), 0).unwrap();
    catalog
        .put_cut_floors(3, &[barrier(20, 200), barrier(10, 100)], 0)
        .unwrap();
    catalog.put_cut_floor(4, barrier(7, 70), 0).unwrap();
    assert_eq!(
        catalog.group_cut_floors(3).unwrap(),
        [barrier(10, 100), barrier(20, 200), barrier(40, 400)]
    );

    // Durable through 25 folds the two barriers below it.
    catalog.put_cut_floors(3, &[barrier(10, 100)], 25).unwrap();
    assert_eq!(
        catalog.group_cut_floors(3).unwrap(),
        [barrier(20, 200), barrier(40, 400)]
    );
}
