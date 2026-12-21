use std::collections::HashSet;

use super::*;

fn last_component(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or_default()
}

#[test]
fn two_node_ids_never_produce_the_same_key() {
    // Node ids that share a decimal prefix (1, 11, 111) are the case a
    // missing delimiter collides on.
    let node_ids = [0u64, 1, 2, 10, 11, 111, u64::MAX];
    let lsns = [0u64, 1, 11, 111, 1 << 32, u64::MAX];
    let mut seen = HashSet::new();
    for node_id in node_ids {
        for lsn in lsns {
            let key = wal_archive_segment_key("data/", node_id, "inc", lsn);
            assert!(seen.insert(key.clone()), "duplicate key {key}");
        }
    }
}

#[test]
fn two_incarnations_never_produce_the_same_key() {
    assert_ne!(
        wal_archive_segment_key("data/", 1, "aa", 5),
        wal_archive_segment_key("data/", 1, "bb", 5)
    );
}

#[test]
fn key_is_the_node_life_directory_plus_the_real_segment_name() {
    assert_eq!(
        wal_archive_segment_key("data/", 7, "abc", 42),
        "data/wal/7/abc/wal-00000000000000000042.seg"
    );
}

#[test]
fn key_filename_round_trips_to_first_lsn() {
    for lsn in [1u64, 64, u64::MAX] {
        let key = wal_archive_segment_key("p/", 3, "i", lsn);
        assert_eq!(
            parse_wal_archive_filename(last_component(&key)),
            Some(ArchivedObject::Segment { first_lsn: lsn })
        );
    }
}

#[test]
fn checksum_marker_round_trips() {
    for (lsn, crc) in [(1u64, 0u32), (64, 0xdead_beef), (u64::MAX, u32::MAX)] {
        let key = wal_archive_checksum_key("p/", 3, "i", lsn, crc);
        assert_eq!(
            parse_wal_archive_filename(last_component(&key)),
            Some(ArchivedObject::Checksum {
                first_lsn: lsn,
                crc32c: crc
            })
        );
    }
}

#[test]
fn foreign_names_are_ignored() {
    assert_eq!(parse_wal_archive_filename("notes.txt"), None);
    assert_eq!(
        parse_wal_archive_filename("wal-00000000000000000001.seg.xyz.crc"),
        None
    );
}
