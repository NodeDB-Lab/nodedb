// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::control::security::catalog::{
    IndexBuildState, StoredCollection, StoredIndex, StoredIndexRecord,
};

/// A catalog that holds one collection.
struct OneCollection(StoredCollection);

impl CollectionSource for OneCollection {
    fn list_database_ids(&self) -> crate::Result<Vec<DatabaseId>> {
        Ok(vec![DatabaseId::DEFAULT])
    }

    fn collections_in(&self, _database_id: DatabaseId) -> crate::Result<Vec<StoredCollection>> {
        Ok(vec![self.0.clone()])
    }

    fn collections_for_tenant(
        &self,
        _database_id: DatabaseId,
        _tenant_id: u64,
    ) -> crate::Result<Vec<StoredCollection>> {
        Ok(vec![self.0.clone()])
    }

    fn index_records_for_tenant(
        &self,
        _database_id: DatabaseId,
        _tenant_id: u64,
    ) -> crate::Result<Vec<StoredIndexRecord>> {
        Ok(Vec::new())
    }

    fn index_records_for_collection(
        &self,
        _database_id: DatabaseId,
        _tenant_id: u64,
        _collection: &str,
    ) -> crate::Result<Vec<StoredIndexRecord>> {
        Ok(Vec::new())
    }
}

fn index(name: &str, field: &str, predicate: &str) -> StoredIndex {
    StoredIndex {
        name: name.to_string(),
        field: field.to_string(),
        unique: false,
        case_insensitive: false,
        predicate: Some(predicate.to_string()),
        state: IndexBuildState::Building,
        owner: "owner".to_string(),
    }
}

/// A stored predicate that does not parse leaves out its own index. The
/// collection and its other indexes load, so the node starts.
#[test]
fn an_unparsable_index_predicate_leaves_out_only_that_index() {
    let mut coll = StoredCollection::new(1, "docs", "owner");
    coll.indexes = vec![
        index("broken", "$.a", "active = ("),
        index("sound", "$.b", "active = true"),
    ];

    let seeded = load_doc_config_registry_from(&OneCollection(coll)).expect("the seed loads");

    assert_eq!(seeded.len(), 1);
    let names: Vec<&str> = seeded[0]
        .1
        .index_paths
        .iter()
        .map(|path| path.name.as_str())
        .collect();
    assert_eq!(names, ["sound"]);
}
