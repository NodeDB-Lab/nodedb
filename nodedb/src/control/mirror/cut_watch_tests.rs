use nodedb_types::MirrorCutAdvance;

use super::super::test_fixture::mirror_descriptor;
use super::*;

const DB: DatabaseId = DatabaseId::new(1100);

fn descriptor(status: MirrorStatus) -> DatabaseDescriptor {
    mirror_descriptor(DB.as_u64(), "mirror_db", status)
}

fn state_at(cut: u64, epoch: u64) -> MirrorCutState {
    MirrorCutState::default()
        .advanced(&MirrorCutAdvance {
            cut,
            epoch,
            ..MirrorCutAdvance::default()
        })
        .expect("raises")
}

fn following() -> MirrorCutWatch {
    let watch = MirrorCutWatch::new();
    watch.apply_descriptor(&descriptor(MirrorStatus::Following));
    watch
}

#[test]
fn an_entry_waits_for_its_cut_and_applies_for_the_epoch_that_raised_it() {
    let watch = following();
    assert_eq!(watch.verdict(DB, 1, 3), MirrorVerdict::Wait);
    watch.apply_state(DB, &state_at(1, 3));
    assert_eq!(watch.verdict(DB, 1, 3), MirrorVerdict::Apply);
}

/// A former applier's copy skips on a replica that decides after the new
/// epoch's cut, and on one that decides before it, once the fence lands.
#[test]
fn a_stale_epochs_copy_skips() {
    let watch = following();
    watch.apply_state(DB, &state_at(1, 5));
    assert_eq!(watch.verdict(DB, 1, 4), MirrorVerdict::Skip);

    let fenced = following();
    fenced.apply_state(DB, &state_at(1, 4));
    assert_eq!(fenced.verdict(DB, 2, 4), MirrorVerdict::Wait);
    let fence = state_at(1, 4)
        .advanced(&MirrorCutAdvance {
            cut: 1,
            epoch: 5,
            ..MirrorCutAdvance::default()
        })
        .expect("fences");
    fenced.apply_state(DB, &fence);
    assert_eq!(
        fenced.verdict(DB, 2, 4),
        MirrorVerdict::Skip,
        "the former applier's partial cut releases its lanes"
    );
    assert_eq!(fenced.verdict(DB, 2, 5), MirrorVerdict::Wait);
    assert_eq!(fenced.verdict(DB, 1, 4), MirrorVerdict::Apply);
}

#[test]
fn a_cut_past_the_seal_skips_and_one_at_it_applies() {
    let watch = following();
    watch.apply_state(DB, &state_at(3, 1));
    watch.apply_descriptor(&descriptor(MirrorStatus::Promoting { final_cut: 3 }));
    assert_eq!(watch.verdict(DB, 3, 1), MirrorVerdict::Apply);
    assert_eq!(watch.verdict(DB, 4, 1), MirrorVerdict::Skip);
}

#[test]
fn a_cut_raised_past_the_final_one_skips() {
    let watch = following();
    watch.apply_state(DB, &state_at(4, 1));
    watch.apply_descriptor(&descriptor(MirrorStatus::Promoting { final_cut: 3 }));
    assert_eq!(watch.verdict(DB, 4, 1), MirrorVerdict::Skip);
}

/// A replica whose data group lags the promotion still applies the cuts
/// the mirror took, and a late state moves nothing.
#[test]
fn a_promoted_mirror_decides_from_its_row() {
    let watch = following();
    watch.apply_state(DB, &state_at(3, 1));
    watch.apply_descriptor(&descriptor(MirrorStatus::Promoted));
    assert_eq!(watch.verdict(DB, 3, 1), MirrorVerdict::Apply);
    assert_eq!(watch.verdict(DB, 4, 1), MirrorVerdict::Skip);
    watch.apply_state(DB, &state_at(9, 1));
    assert_eq!(watch.verdict(DB, 9, 1), MirrorVerdict::Skip);
}

#[test]
fn a_dropped_or_unknown_database_skips_and_takes_no_state() {
    let watch = MirrorCutWatch::new();
    assert_eq!(watch.verdict(DB, 1, 1), MirrorVerdict::Skip);
    watch.apply_state(DB, &state_at(1, 1));
    assert_eq!(watch.verdict(DB, 1, 1), MirrorVerdict::Skip);

    let dropped = following();
    dropped.note_seal(DB, 4, 1);
    dropped.remove(DB);
    assert_eq!(dropped.verdict(DB, 1, 1), MirrorVerdict::Skip);
    assert_eq!(dropped.sealed_cut(DB, 4), None);
}

#[test]
fn a_late_state_moves_nothing_back() {
    let watch = following();
    watch.apply_state(DB, &state_at(3, 1));
    watch.apply_state(DB, &state_at(2, 1));
    assert_eq!(watch.verdict(DB, 3, 1), MirrorVerdict::Apply);
}

#[test]
fn seals_only_rise() {
    let watch = following();
    watch.note_seal(DB, 4, 5);
    watch.note_seal(DB, 4, 3);
    assert_eq!(watch.sealed_cut(DB, 4), Some(5));
    assert_eq!(watch.sealed_cut(DB, 5), None);
}

/// Every change that can move a verdict wakes the apply loop.
#[test]
fn every_change_wakes_a_subscriber() {
    let watch = following();
    let mut changed = watch.subscribe();
    assert!(!changed.has_changed().expect("sender lives"));
    watch.apply_state(DB, &state_at(1, 1));
    assert!(changed.has_changed().expect("sender lives"));
    changed.borrow_and_update();
    watch.apply_descriptor(&descriptor(MirrorStatus::Promoted));
    assert!(changed.has_changed().expect("sender lives"));
    changed.borrow_and_update();
    watch.remove(DB);
    assert!(changed.has_changed().expect("sender lives"));
}

/// Boot rebuilds the verdicts from the catalog alone.
#[test]
fn a_catalog_load_replaces_the_set() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    catalog
        .put_database(&descriptor(MirrorStatus::Following))
        .expect("put");
    catalog
        .raise_mirror_cut_state(DB, &state_at(2, 7))
        .expect("raise");
    let watch = MirrorCutWatch::new();
    let gone = DatabaseId::new(9);
    watch.apply_descriptor(&DatabaseDescriptor {
        id: gone,
        ..descriptor(MirrorStatus::Following)
    });
    assert_eq!(watch.verdict(gone, 1, 1), MirrorVerdict::Wait);
    watch.load_from_catalog(&catalog).expect("load");
    assert_eq!(watch.verdict(DB, 2, 7), MirrorVerdict::Apply);
    assert_eq!(watch.verdict(DB, 3, 7), MirrorVerdict::Wait);
    assert_eq!(watch.verdict(gone, 1, 1), MirrorVerdict::Skip);
}
