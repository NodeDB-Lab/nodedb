use super::*;
use crate::data::executor::core_loop::write_note::tests::{make_core, wal_task};
use crate::types::Lsn;

#[test]
fn prepared_note_raises_known_cache_and_preserves_newer_versions() {
    let (mut core, _tx, _rx, _dir) = make_core();
    let task = wal_task(7);
    let home = collection_vshard(DatabaseId::DEFAULT, "docs").unwrap();
    let key = SliceKey {
        vshard: home,
        db: DatabaseId::DEFAULT,
        tenant: TenantId::new(1),
        collection: Box::from("docs"),
    };
    core.newest_ordinals.set_slice(key.clone(), Some(50));
    core.newest_ordinals.set_vshard(home, Some(50));
    let note = core.prepare_surrogate_write(&task, 1, "docs", 1).unwrap();
    core.publish_surrogate_write(note, 20);
    assert_eq!(core.newest_ordinals.slice(&key), Some(Some(50)));
    assert_eq!(core.newest_ordinals.vshard(home), Some(Some(50)));
    assert_eq!(core.watermark, Lsn::new(7));
    let note = core.prepare_surrogate_write(&task, 1, "docs", 1).unwrap();
    core.publish_surrogate_write(note, 80);
    assert_eq!(core.newest_ordinals.slice(&key), Some(Some(80)));
    assert_eq!(core.newest_ordinals.vshard(home), Some(Some(80)));
}

#[test]
fn prepared_note_leaves_unknown_cache_unknown() {
    let (mut core, _tx, _rx, _dir) = make_core();
    let task = wal_task(7);
    let note = core.prepare_surrogate_write(&task, 1, "docs", 1).unwrap();
    core.publish_surrogate_write(note, 80);
    let home = collection_vshard(DatabaseId::DEFAULT, "docs").unwrap();
    assert_eq!(core.newest_ordinals.vshard(home), None);
}

#[test]
fn prepared_note_checks_collection_database_before_publication() {
    let (core, _tx, _rx, _dir) = make_core();
    let task = wal_task(7);
    assert!(core.prepare_surrogate_write(&task, 1, "1/docs", 1).is_err());
    assert_eq!(core.watermark, Lsn::new(0));
}
