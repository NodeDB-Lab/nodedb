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
mod tests {
    use nodedb_types::{
        StoredVectorIndexParams, VectorPrimaryConfig,
        columnar::{ColumnDef, StrictSchema},
        hlc::Hlc,
    };

    use super::*;

    #[test]
    fn declared_document_vectors_default_to_l2_until_indexed() {
        let catalog = SystemCatalog::open_in_memory().expect("open catalog");

        let mut schemaless = StoredCollection::new(1, "sl_docs", "owner");
        schemaless.collection_type = CollectionType::Document(DocumentMode::Schemaless);
        schemaless.fields = vec![
            ("id".into(), "TEXT".into()),
            ("embedding".into(), "VECTOR(2)".into()),
        ];
        assert_eq!(
            collect_vector_index_specs(&catalog, 1, 1, &schemaless, &[]).expect("schemaless specs"),
            vec![VectorIndexSpec {
                field: "embedding".into(),
                metric: DistanceMetric::L2,
                dim: 2,
            }]
        );

        schemaless.fields = vec![("embedding".into(), "VECTOR(3, cosine)".into())];
        assert_eq!(
            collect_vector_index_specs(&catalog, 1, 1, &schemaless, &[])
                .expect("explicit type metric"),
            vec![VectorIndexSpec {
                field: "embedding".into(),
                metric: DistanceMetric::Cosine,
                dim: 3,
            }]
        );

        let schema = StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::required("emb", ColumnType::Vector(2)),
        ])
        .expect("strict schema");
        let mut strict = StoredCollection::new(1, "strict_docs", "owner");
        strict.collection_type = CollectionType::Document(DocumentMode::Strict(schema));
        assert_eq!(
            collect_vector_index_specs(&catalog, 1, 1, &strict, &[]).expect("strict specs"),
            vec![VectorIndexSpec {
                field: "emb".into(),
                metric: DistanceMetric::L2,
                dim: 2,
            }]
        );

        // An explicit collection-level CREATE VECTOR INDEX overrides the implicit
        // L2 default without leaving a duplicate field-level spec behind.
        catalog
            .put_vector_index_params(&StoredVectorIndexParams {
                database_id: 1,
                tenant_id: 1,
                collection: "strict_docs".into(),
                field_name: String::new(),
                dim: 2,
                metric: "cosine".into(),
                m: 16,
                ef_construction: 200,
                index_type: String::new(),
                pq_m: 0,
                ivf_cells: 0,
                ivf_nprobe: 0,
                modification_hlc: Hlc::ZERO,
            })
            .expect("put vector index params");
        assert_eq!(
            collect_vector_index_specs(&catalog, 1, 1, &strict, &[]).expect("indexed strict specs"),
            vec![VectorIndexSpec {
                field: String::new(),
                metric: DistanceMetric::Cosine,
                dim: 2,
            }]
        );

        let mut vp = StoredCollection::new(1, "vp_docs", "owner");
        vp.collection_type = CollectionType::Document(DocumentMode::Schemaless);
        vp.vector_primary = Some(VectorPrimaryConfig {
            vector_field: "vec".into(),
            dim: 4,
            metric: DistanceMetric::L2,
            ..VectorPrimaryConfig::default()
        });
        assert_eq!(
            collect_vector_index_specs(&catalog, 1, 1, &vp, &[]).expect("vp specs"),
            vec![VectorIndexSpec {
                field: "vec".into(),
                metric: DistanceMetric::L2,
                dim: 4,
            }]
        );
    }

    #[test]
    fn ready_stored_indexes_are_included_and_building_are_excluded() {
        use crate::control::security::catalog::StoredIndex;

        let catalog = SystemCatalog::open_in_memory().expect("open catalog");
        let mut coll = StoredCollection::new(1, "docs", "owner");
        coll.collection_type = CollectionType::Document(DocumentMode::Schemaless);
        coll.indexes = vec![
            StoredIndex {
                name: "idx_embedding_ready".into(),
                field: "$.embedding".into(),
                unique: false,
                case_insensitive: false,
                predicate: None,
                state: IndexBuildState::Ready,
                owner: "owner".into(),
            },
            StoredIndex {
                name: "idx_other_building".into(),
                field: "$.other".into(),
                unique: false,
                case_insensitive: false,
                predicate: None,
                state: IndexBuildState::Building,
                owner: "owner".into(),
            },
        ];

        let specs =
            collect_vector_index_specs(&catalog, 1, 1, &coll, &[]).expect("stored indexes specs");
        assert_eq!(
            specs,
            vec![VectorIndexSpec {
                field: "embedding".into(),
                metric: DistanceMetric::Cosine,
                dim: 0,
            }]
        );
    }
}
