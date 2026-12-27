// SPDX-License-Identifier: BUSL-1.1

//! Boot-time seeding of active and soft-dropped document collection schemas
//! from the durable catalog.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::path::Path;

use crate::ServerConfig;
use crate::control::server::shared::ddl::neutral::collection::register::{
    build_doc_config_from_stored, derive_auto_indexes, extend_with_catalog_indexes,
};
use crate::control::server::shared::ddl::neutral::collection::text_fields::text_field_sets_by_collection;
use crate::data::executor::core_loop::DocConfigSeedEntry;
use crate::types::{DatabaseId, TenantId};

use super::constraint_reconcile::{CollectionSource, load_collections};
use super::data_plane::{CatalogSeedError, open_for_seed};

/// Load every active collection's `CollectionConfig` from the durable catalog
/// before Data Plane cores run WAL redo replay.
pub fn load_doc_config_registry(
    config: &ServerConfig,
) -> Result<Vec<DocConfigSeedEntry>, CatalogSeedError> {
    load_doc_config_registry_at(&config.catalog_path())
}

/// [`load_doc_config_registry`] against an explicit catalog path.
pub fn load_doc_config_registry_at(
    catalog_path: &Path,
) -> Result<Vec<DocConfigSeedEntry>, CatalogSeedError> {
    load_doc_config_registry_with(catalog_path, "collection schemas", true)
}

/// [`load_doc_config_registry`] against an already-open catalog.
pub fn load_doc_config_registry_from<S>(catalog: &S) -> crate::Result<Vec<DocConfigSeedEntry>>
where
    S: CollectionSource + ?Sized,
{
    load_doc_config_entries(catalog, true)
}

/// Load every soft-dropped (`!is_active`) collection's `CollectionConfig`
/// from the durable catalog for WAL replay fallback only.
pub fn load_dropped_doc_config_registry(
    config: &ServerConfig,
) -> Result<Vec<DocConfigSeedEntry>, CatalogSeedError> {
    load_dropped_doc_config_registry_at(&config.catalog_path())
}

/// [`load_dropped_doc_config_registry`] against an explicit catalog path.
pub fn load_dropped_doc_config_registry_at(
    catalog_path: &Path,
) -> Result<Vec<DocConfigSeedEntry>, CatalogSeedError> {
    load_doc_config_registry_with(catalog_path, "dropped collection schemas", false)
}

/// [`load_dropped_doc_config_registry`] against an already-open catalog.
pub fn load_dropped_doc_config_registry_from<S>(
    catalog: &S,
) -> crate::Result<Vec<DocConfigSeedEntry>>
where
    S: CollectionSource + ?Sized,
{
    load_doc_config_entries(catalog, false)
}

fn load_doc_config_registry_with(
    catalog_path: &Path,
    seed: &'static str,
    active: bool,
) -> Result<Vec<DocConfigSeedEntry>, CatalogSeedError> {
    let Some(catalog) = open_for_seed(seed, catalog_path)? else {
        return Ok(Vec::new());
    };
    load_doc_config_entries(&catalog, active)
        .map_err(|source| CatalogSeedError::load(seed, catalog_path, source))
}

fn load_doc_config_entries<S>(catalog: &S, active: bool) -> crate::Result<Vec<DocConfigSeedEntry>>
where
    S: CollectionSource + ?Sized,
{
    let all = load_collections(catalog)?;

    // Each tenant's index records read once, however many collections it holds.
    let mut text_fields_by_tenant: HashMap<
        (DatabaseId, u64),
        HashMap<String, nodedb_physical::physical_plan::TextFieldSet>,
    > = HashMap::new();
    all.into_iter()
        .filter(|(_, coll)| coll.is_active == active)
        .map(|(database_id, coll)| {
            let tenant_id = TenantId::new(coll.tenant_id);
            let mut indexes = derive_auto_indexes(coll.fields.iter().map(|(n, _)| n.as_str()));
            extend_with_catalog_indexes(&mut indexes, &coll);
            let tenant_fields = match text_fields_by_tenant.entry((database_id, coll.tenant_id)) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let records = catalog.index_records_for_tenant(database_id, coll.tenant_id)?;
                    entry.insert(text_field_sets_by_collection(&records)?)
                }
            };
            let text_fields = tenant_fields.remove(&coll.name).unwrap_or_default();
            let config =
                build_doc_config_from_stored(catalog, tenant_id, &coll, &indexes, text_fields)?;
            let key = (database_id, tenant_id, config.name.clone());
            Ok((key, config))
        })
        .collect()
}

#[cfg(test)]
#[path = "doc_config_seed_tests.rs"]
mod tests;
