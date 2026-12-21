// SPDX-License-Identifier: BUSL-1.1

//! Vector index declarations reported by `OriginCatalog::get_collection`.

use nodedb_sql::{SqlCatalogError, types::VectorIndexSpec};
use nodedb_types::{
    CollectionType, DocumentMode, columnar::ColumnType, vector_distance::DistanceMetric,
};

use crate::control::security::catalog::{
    IndexBuildState, IndexKind, IndexRecordState, StoredCollection, StoredIndexRecord,
    SystemCatalog,
};

/// Collect authoritative [`VectorIndexSpec`] entries for `stored` from explicit
/// `CREATE VECTOR INDEX` metadata (with uncommitted-DDL overlay),
/// `vector_primary` configuration, and declared `VECTOR(dim[, metric])` fields on
/// document collections.
pub(super) fn collect_vector_index_specs(
    catalog: &SystemCatalog,
    database_id: u64,
    tenant_id: u64,
    stored: &StoredCollection,
    index_records: &[StoredIndexRecord],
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
        let schemaless_fields =
            crate::control::server::shared::ddl::schema_validation::extract_vector_field_specs(
                &stored.fields,
            );
        let strict_fields: Vec<(&str, usize)> =
            if let CollectionType::Document(DocumentMode::Strict(schema)) = &stored.collection_type
            {
                schema
                    .columns
                    .iter()
                    .filter_map(|col| match col.column_type {
                        ColumnType::Vector(dim) => Some((col.name.as_str(), dim as usize)),
                        _ => None,
                    })
                    .collect()
            } else {
                Vec::new()
            };
        let mut declared_names: Vec<&str> = schemaless_fields
            .iter()
            .map(|(f, _, _)| f.as_str())
            .collect();
        for (col_name, _) in &strict_fields {
            if !declared_names.contains(col_name) {
                declared_names.push(col_name);
            }
        }
        let declared_count = declared_names.len();
        // A collection-level CREATE VECTOR INDEX (field == "") covers the
        // collection's default vector column ("embedding" or sole declared
        // VECTOR column); skip emitting a fallback L2 spec that would shadow it.
        let is_covered = |specs: &[VectorIndexSpec], field: &str| {
            specs.iter().any(|spec| {
                spec.field == field
                    || (spec.field.is_empty() && (field == "embedding" || declared_count == 1))
            })
        };

        for (field, dim, metric_opt) in schemaless_fields {
            if !is_covered(&specs, &field) {
                let metric = metric_opt
                    .as_deref()
                    .and_then(DistanceMetric::parse)
                    .unwrap_or(DistanceMetric::L2);
                specs.push(VectorIndexSpec { field, metric, dim });
            }
        }
        for (col_name, dim) in strict_fields {
            if !is_covered(&specs, col_name) {
                specs.push(VectorIndexSpec {
                    field: col_name.to_string(),
                    metric: DistanceMetric::L2,
                    dim,
                });
            }
        }
    }

    for record in index_records {
        if record.collection == stored.name
            && record.state == IndexRecordState::Ready
            && matches!(record.kind, IndexKind::Secondary | IndexKind::Vector)
        {
            for field in &record.fields {
                let bare = field.strip_prefix("$.").unwrap_or(field.as_str());
                if !specs.iter().any(|s| s.field == bare) {
                    specs.push(VectorIndexSpec {
                        field: bare.to_string(),
                        metric: DistanceMetric::Cosine,
                        dim: 0,
                    });
                }
            }
        }
    }

    for idx in &stored.indexes {
        let bare = idx.field.strip_prefix("$.").unwrap_or(idx.field.as_str());
        if idx.state == IndexBuildState::Ready && !specs.iter().any(|s| s.field == bare) {
            specs.push(VectorIndexSpec {
                field: bare.to_string(),
                metric: DistanceMetric::Cosine,
                dim: 0,
            });
        }
    }

    Ok(specs)
}

#[cfg(test)]
#[path = "vector_index_specs_tests.rs"]
mod tests;
