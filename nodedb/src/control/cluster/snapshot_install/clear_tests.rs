use super::*;
use crate::control::router::vshard::VShardRouter;

#[test]
fn every_core_clears_and_only_the_home_core_reclaims() {
    let cores = CoreMap::from_router(&VShardRouter::round_robin(4));
    let collections: Vec<GroupCollection> = (0..8)
        .map(|i| GroupCollection {
            database_id: if i % 2 == 0 { 0 } else { 1025 },
            tenant_id: 1,
            name: format!("c{i}"),
        })
        .collect();

    let per_core = clear_targets_per_core(3, &collections, &cores).unwrap();
    assert_eq!(per_core.len(), 4);
    for targets in &per_core {
        assert_eq!(targets.len(), collections.len());
    }
    for (i, coll) in collections.iter().enumerate() {
        let reclaiming: Vec<usize> = per_core
            .iter()
            .enumerate()
            .filter(|(_, t)| t[i].reclaim_l1_files)
            .map(|(core, _)| core)
            .collect();
        let db = DatabaseId::new(coll.database_id);
        let home = cores
            .core_of(
                3,
                CollectionKey::from_bare(db, &coll.name).vshard().as_u32(),
            )
            .unwrap();
        assert_eq!(reclaiming, vec![home], "collection {}", coll.name);
        assert_eq!(
            per_core[0][i].collection,
            QualifiedCollection::new(db, &coll.name).as_str()
        );
    }
}
