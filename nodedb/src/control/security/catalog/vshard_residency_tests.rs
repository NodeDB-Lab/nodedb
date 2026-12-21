use super::*;

#[test]
fn rows_change_and_survive_a_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("system.redb");
    {
        let catalog = SystemCatalog::open(&path).expect("open");
        catalog
            .apply_vshard_residency(&[
                (3, Some(VShardResidency::HOSTED)),
                (4, Some(VShardResidency::HOSTED)),
                (5, Some(VShardResidency::DEPARTED)),
            ])
            .expect("write");
        catalog
            .apply_vshard_residency(&[
                (4, None),
                (
                    5,
                    Some(VShardResidency {
                        departed: true,
                        barrier_lsn: 9,
                        purged: true,
                    }),
                ),
            ])
            .expect("change");
    }
    let catalog = SystemCatalog::open(&path).expect("reopen");
    assert_eq!(
        catalog.load_vshard_residency().expect("load"),
        vec![
            (3, VShardResidency::HOSTED),
            (
                5,
                VShardResidency {
                    departed: true,
                    barrier_lsn: 9,
                    purged: true,
                }
            ),
        ]
    );
}
