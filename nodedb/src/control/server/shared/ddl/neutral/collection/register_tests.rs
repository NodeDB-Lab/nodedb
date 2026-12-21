use super::*;
use nodedb_physical::physical_plan::TextFieldSet;
use nodedb_types::DatabaseId;
use nodedb_types::{PrimaryEngine, VectorPrimaryConfig};

/// A catalog with no other collections — enough for the builder, which
/// only consults it to discover materialized-sum bindings.
struct EmptyCatalog;

impl CollectionSource for EmptyCatalog {
    fn list_database_ids(&self) -> crate::Result<Vec<DatabaseId>> {
        Ok(Vec::new())
    }
    fn collections_in(&self, _database_id: DatabaseId) -> crate::Result<Vec<StoredCollection>> {
        Ok(Vec::new())
    }
    fn collections_for_tenant(
        &self,
        _database_id: DatabaseId,
        _tenant_id: u64,
    ) -> crate::Result<Vec<StoredCollection>> {
        Ok(Vec::new())
    }
    fn index_records_for_tenant(
        &self,
        _database_id: DatabaseId,
        _tenant_id: u64,
    ) -> crate::Result<Vec<crate::control::security::catalog::StoredIndexRecord>> {
        Ok(Vec::new())
    }
    fn index_records_for_collection(
        &self,
        _database_id: DatabaseId,
        _tenant_id: u64,
        _collection: &str,
    ) -> crate::Result<Vec<crate::control::security::catalog::StoredIndexRecord>> {
        Ok(Vec::new())
    }
}

fn vector_primary_collection() -> StoredCollection {
    let mut coll = StoredCollection::new(1, "vec_primary", "owner");
    coll.primary = PrimaryEngine::Vector;
    coll.vector_primary = Some(VectorPrimaryConfig {
        vector_field: "vec".to_string(),
        dim: 3,
        ..VectorPrimaryConfig::default()
    });
    coll
}

/// The vector-primary marker must reach `CollectionConfig`.
///
/// This is the ONE builder both the live-DDL register broadcast and the
/// boot-time `doc_configs` seed go through, so a marker that survives here
/// survives a restart too. A marker that existed only after a live CREATE
/// will make a vector-primary collection readable until the first restart
/// and unreadable after it — the same defect one layer down.
#[test]
fn a_vector_primary_collection_carries_its_marker_into_the_doc_config() {
    let coll = vector_primary_collection();
    let config = build_doc_config_from_stored(
        &EmptyCatalog,
        crate::types::TenantId::new(coll.tenant_id),
        &coll,
        &[],
        TextFieldSet::default(),
    )
    .expect("build doc config");
    let vp = config
        .vector_primary
        .as_ref()
        .expect("a primary='vector' collection must register its vector-primary config");
    assert_eq!(vp.vector_field, "vec");
    assert_eq!(vp.dim, 3);
}

/// Every other engine must leave the marker unset, or every collection's
/// rows will be decoded as tagged sidecars.
#[test]
fn a_plain_document_collection_carries_no_vector_primary_marker() {
    let coll = StoredCollection::new(1, "plain_docs", "owner");
    let config = build_doc_config_from_stored(
        &EmptyCatalog,
        crate::types::TenantId::new(coll.tenant_id),
        &coll,
        &[],
        TextFieldSet::default(),
    )
    .expect("build doc config");
    assert!(config.vector_primary.is_none());
}

/// A declared key reaches the Data Plane config. The implicit `id` key
/// names no declared key.
#[test]
fn a_declared_key_reaches_the_doc_config() {
    let mut coll = StoredCollection::new(1, "items", "owner");
    coll.declared_primary_key = vec!["sku".to_string()];
    let config = build_doc_config_from_stored(
        &EmptyCatalog,
        crate::types::TenantId::new(coll.tenant_id),
        &coll,
        &[],
        TextFieldSet::default(),
    )
    .expect("build doc config");
    assert_eq!(config.declared_key.as_deref(), Some("sku"));

    let plain = StoredCollection::new(1, "docs", "owner");
    let config = build_doc_config_from_stored(
        &EmptyCatalog,
        crate::types::TenantId::new(plain.tenant_id),
        &plain,
        &[],
        TextFieldSet::default(),
    )
    .expect("build doc config");
    assert_eq!(config.declared_key, None);
}

/// A catalog that holds a fixed set of collections for one tenant.
struct FixedCatalog(Vec<StoredCollection>);

impl CollectionSource for FixedCatalog {
    fn list_database_ids(&self) -> crate::Result<Vec<DatabaseId>> {
        Ok(Vec::new())
    }
    fn collections_in(&self, _database_id: DatabaseId) -> crate::Result<Vec<StoredCollection>> {
        Ok(self.0.clone())
    }
    fn collections_for_tenant(
        &self,
        _database_id: DatabaseId,
        _tenant_id: u64,
    ) -> crate::Result<Vec<StoredCollection>> {
        Ok(self.0.clone())
    }
    fn index_records_for_tenant(
        &self,
        _database_id: DatabaseId,
        _tenant_id: u64,
    ) -> crate::Result<Vec<crate::control::security::catalog::StoredIndexRecord>> {
        Ok(Vec::new())
    }
    fn index_records_for_collection(
        &self,
        _database_id: DatabaseId,
        _tenant_id: u64,
        _collection: &str,
    ) -> crate::Result<Vec<crate::control::security::catalog::StoredIndexRecord>> {
        Ok(Vec::new())
    }
}

fn built_config<S: CollectionSource + ?Sized>(
    catalog: &S,
    coll: &StoredCollection,
) -> crate::engine::document::store::CollectionConfig {
    let mut indexes = derive_auto_indexes(coll.fields.iter().map(|(n, _)| n.as_str()));
    extend_with_catalog_indexes(&mut indexes, coll);
    build_doc_config_from_stored(
        catalog,
        crate::types::TenantId::new(coll.tenant_id),
        coll,
        &indexes,
        TextFieldSet::default(),
    )
    .expect("build doc config")
}

/// The live Register and the boot seed both call the one builder, so
/// one collection gives one digest, and it is the wire form's digest.
#[test]
fn the_builder_gives_one_digest_for_one_collection() {
    let coll = vector_primary_collection();
    let first = built_config(&EmptyCatalog, &coll);
    let second = built_config(&EmptyCatalog, &coll);
    assert_eq!(first.digest, second.digest);
    let wire = nodedb_physical::physical_plan::DocConfigWire {
        bitemporal: first.bitemporal,
        crdt_enabled: first.crdt_enabled,
        enforcement: first.enforcement.clone(),
        storage_mode: first.storage_mode.clone(),
        index_paths: Vec::new(),
        declared_key: first.declared_key.clone(),
        vector_primary: first.vector_primary.as_deref().cloned(),
        declared_columns: first.declared_columns.clone(),
        vector_fields: first.vector_fields.clone(),
    };
    assert_eq!(first.digest, wire.digest().expect("digest"));
}

/// A sum binding lives on the target. It changes the source's
/// `materialized_sum_sources`, so the source's digest changes.
#[test]
fn a_sum_binding_on_another_collection_changes_the_source_digest() {
    let source = StoredCollection::new(1, "entries", "owner");
    let mut target = StoredCollection::new(1, "accounts", "owner");
    let before = built_config(&FixedCatalog(vec![source.clone(), target.clone()]), &source);

    target
        .materialized_sums
        .push(crate::control::security::catalog::MaterializedSumDef {
            target_collection: target.name.clone(),
            target_column: "balance".into(),
            source_collection: crate::control::planner::sql_plan_convert::convert::db_qualified(
                source.database_id,
                &source.name,
            ),
            join_column: "account_id".into(),
            value_expr: nodedb_query::expr::SqlExpr::Column("amount".into()),
        });
    let after = built_config(&FixedCatalog(vec![source.clone(), target]), &source);

    assert!(before.enforcement.materialized_sum_sources.is_empty());
    assert_eq!(after.enforcement.materialized_sum_sources.len(), 1);
    assert_ne!(before.digest, after.digest);
}
