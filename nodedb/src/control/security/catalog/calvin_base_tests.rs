use super::*;

#[test]
fn bases_save_reload_and_remove() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    assert!(catalog.load_calvin_bases().expect("load").is_empty());

    catalog
        .save_calvin_bases(&[
            (3, Some(CalvinBase::Snapshot { through: 40 })),
            (5, Some(CalvinBase::Kept { from: 7 })),
        ])
        .expect("save");
    catalog
        .save_calvin_bases(&[(3, Some(CalvinBase::Kept { from: 41 })), (5, None)])
        .expect("save and remove");
    assert_eq!(
        catalog.load_calvin_bases().expect("load"),
        vec![(3, CalvinBase::Kept { from: 41 })]
    );

    assert_eq!(catalog.load_calvin_sequencer_install().expect("load"), 0);
    catalog.save_calvin_sequencer_install(88).expect("save");
    assert_eq!(catalog.load_calvin_sequencer_install().expect("load"), 88);
}

/// A sequencer snapshot installed at or above a kept base's `from`
/// skipped entries its scheduler never received.
#[test]
fn a_sequencer_install_ends_the_kept_bases_it_skips() {
    let kept = Some(CalvinBase::Kept { from: 10 });
    assert_eq!(CalvinBase::after_install(kept, 9), kept);
    assert_eq!(CalvinBase::after_install(kept, 10), None);
    let snapshot = Some(CalvinBase::Snapshot { through: 5 });
    assert_eq!(CalvinBase::after_install(snapshot, 80), snapshot);
}

#[test]
fn a_base_reaches_the_log_only_without_a_gap() {
    assert!(CalvinBase::reaches(None, 1), "the whole log is still held");
    assert!(!CalvinBase::reaches(None, 2));
    let snapshot = Some(CalvinBase::Snapshot { through: 40 });
    assert!(CalvinBase::reaches(snapshot, 41));
    assert!(CalvinBase::reaches(snapshot, 12));
    assert!(!CalvinBase::reaches(snapshot, 42), "index 41 is gone");
    let kept = Some(CalvinBase::Kept { from: 3 });
    assert!(CalvinBase::reaches(kept, 9_000));
    assert_eq!(CalvinBase::replay_start(snapshot), Some(41));
    assert_eq!(CalvinBase::replay_start(None), Some(1));
    assert_eq!(CalvinBase::replay_start(kept), None);
}
