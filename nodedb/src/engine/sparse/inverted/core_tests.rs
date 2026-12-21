use nodedb_fts::FtsSearchParams;
use nodedb_fts::posting::QueryMode;
use nodedb_types::Surrogate;

use super::*;
use crate::engine::sparse::inverted::test_support::body;

const DB: u64 = 0;

fn open_temp() -> (InvertedIndex, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test-inverted.redb");
    let db = Arc::new(GatedDatabase::create(&path).unwrap());
    let idx = InvertedIndex::open(db, crate::data::executor::core_loop::test_governor()).unwrap();
    (idx, dir)
}

#[test]
fn purge_collection_keeps_the_other_tenant() {
    let (idx, _dir) = open_temp();
    let t1 = TenantId::new(1);
    let t2 = TenantId::new(2);
    idx.index_document(DB, t1, "docs", Surrogate::new(1), &body("alpha bravo"))
        .unwrap();
    idx.index_document(DB, t2, "docs", Surrogate::new(1), &body("alpha bravo"))
        .unwrap();

    assert_eq!(
        idx.tenant_collections(DB, t1).unwrap(),
        vec!["docs".to_string()]
    );
    idx.purge_collection(DB, t1, "docs").unwrap();
    assert!(idx.tenant_collections(DB, t1).unwrap().is_empty());

    assert!(
        idx.search(
            DB,
            t1,
            "docs",
            FtsSearchParams {
                query: "alpha",
                top_k: 10,
                fuzzy_enabled: false,
                mode: QueryMode::And,
                prefilter: None
            }
        )
        .unwrap()
        .is_empty()
    );
    assert!(
        !idx.search(
            DB,
            t2,
            "docs",
            FtsSearchParams {
                query: "alpha",
                top_k: 10,
                fuzzy_enabled: false,
                mode: QueryMode::And,
                prefilter: None
            }
        )
        .unwrap()
        .is_empty()
    );
}
