// SPDX-License-Identifier: BUSL-1.1

//! Vector index declarations reported by `OriginCatalog::get_collection`.

use nodedb_sql::{SqlCatalogError, types::VectorIndexSpec};
use nodedb_types::{
    CollectionType, DocumentMode, columnar::ColumnType, vector_distance::DistanceMetric,
};

use crate::control::security::catalog::{StoredCollection, SystemCatalog};

/// Collect authoritative [`VectorIndexSpec`] entries for `stored` from explicit
/// `CREATE VECTOR INDEX` metadata (with uncommitted-DDL overlay),
/// `vector_primary` configuration, and declared `VECTOR(dim, metric)` fields on
/// document collections.
pub(super) fn collect_vector_index_specs(
    catalog: &SystemCatalog,
    database_id: u64,
    tenant_id: u64,
    stored: &StoredCollection,
) -> std::result::Result<Vec<VectorIndexSpec>, SqlCatalogError> {
    let committed = catalog
        .list_vector_index_params_in_database(database_id)
        .map_err(|e| SqlCatalogError::Unreadable {
            relation: stored.name.clone(),
            detail: e.to_string(),
        })?
        .into_iter()
        .filter(|entry| entry.tenant_id == tenant_id && entry.collection == stored.name)
        .collect();
    let entries = crate::control::catalog_overlay::resolve_collection_vector_index_params(
        database_id,
        tenant_id,
        &stored.name,
        committed,
    );

    let mut specs = Vec::with_capacity(entries.len() + 1);
    for entry in entries {
        let metric = if entry.metric.is_empty() {
            DistanceMetric::Cosine
        } else {
            DistanceMetric::parse(&entry.metric).unwrap_or(DistanceMetric::Cosine)
        };
        specs.push(VectorIndexSpec {
            field: entry.field_name,
            metric,
            dim: entry.dim,
        });
    }

    if let Some(vp) = &stored.vector_primary
        && !specs.iter().any(|spec| spec.field == vp.vector_field)
    {
        specs.push(VectorIndexSpec {
            field: vp.vector_field.clone(),
            metric: vp.metric,
            dim: vp.dim as usize,
        });
    }

    if matches!(stored.collection_type, CollectionType::Document(_))
        && stored.vector_primary.is_none()
    {
        for (field, dim, metric_str) in
            crate::control::server::shared::ddl::schema_validation::extract_vector_fields(
                &stored.fields,
            )
        {
            if !specs.iter().any(|spec| spec.field == field) {
                let metric = DistanceMetric::parse(&metric_str).unwrap_or(DistanceMetric::Cosine);
                specs.push(VectorIndexSpec { field, metric, dim });
            }
        }
        if let CollectionType::Document(DocumentMode::Strict(schema)) = &stored.collection_type {
            for col in &schema.columns {
                if let ColumnType::Vector(dim) = col.column_type
                    && !specs.iter().any(|spec| spec.field == col.name)
                {
                    specs.push(VectorIndexSpec {
                        field: col.name.clone(),
                        metric: DistanceMetric::Cosine,
                        dim: dim as usize,
                    });
                }
            }
        }
    }

    Ok(specs)
}
