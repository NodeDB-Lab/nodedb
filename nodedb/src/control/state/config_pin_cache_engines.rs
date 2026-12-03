// SPDX-License-Identifier: BUSL-1.1

//! Per-collection memory engine resolution for [`super::ConfigPinCache`].

use nodedb_mem::EngineId;
use nodedb_types::columnar::ColumnarProfile;
use nodedb_types::{
    CollectionKey, CollectionType, DatabaseId, DocumentMode, PrimaryEngine, TenantId,
};

use crate::control::security::catalog::{IndexKind, IndexRecordState, SystemCatalog};

/// Memory engine budgets attributed to an active catalog collection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CollectionEngineSet {
    pub doc_engine: Option<EngineId>,
    pub primary_engine: Option<EngineId>,
    pub has_fts: bool,
    pub has_vector: bool,
    pub has_spatial: bool,
}

impl CollectionEngineSet {
    fn push_unique(out: &mut Vec<EngineId>, engine: EngineId) {
        if !out.contains(&engine) {
            out.push(engine);
        }
    }

    pub fn push_document_engines(&self, out: &mut Vec<EngineId>) {
        Self::push_unique(out, self.doc_engine.unwrap_or(EngineId::DocumentSchemaless));
        self.push_overlay_engines(out);
    }

    pub fn push_columnar_engines(&self, out: &mut Vec<EngineId>) {
        Self::push_unique(out, self.primary_engine.unwrap_or(EngineId::Columnar));
        if self.has_spatial {
            Self::push_unique(out, EngineId::Spatial);
        }
    }

    pub fn push_crdt_engines(&self, out: &mut Vec<EngineId>) {
        Self::push_unique(out, EngineId::Crdt);
        Self::push_unique(out, self.doc_engine.unwrap_or(EngineId::DocumentSchemaless));
        self.push_overlay_engines(out);
    }

    pub fn push_known_engines(&self, out: &mut Vec<EngineId>) {
        if let Some(primary) = self.primary_engine {
            Self::push_unique(out, primary);
        }
        if let Some(doc) = self.doc_engine {
            Self::push_unique(out, doc);
        }
        self.push_overlay_engines(out);
    }

    fn push_overlay_engines(&self, out: &mut Vec<EngineId>) {
        if self.has_fts {
            Self::push_unique(out, EngineId::Fts);
        }
        if self.has_vector {
            Self::push_unique(out, EngineId::Vector);
        }
        if self.has_spatial {
            Self::push_unique(out, EngineId::Spatial);
        }
    }
}

pub(super) fn derive_collection_engines(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: TenantId,
    relation: &str,
) -> crate::Result<CollectionEngineSet> {
    let Ok(key) = CollectionKey::from_relation_name(database_id, relation) else {
        return Ok(CollectionEngineSet::default());
    };
    if key.name().is_empty() {
        return Ok(CollectionEngineSet::default());
    }
    let Some(coll) = catalog
        .get_committed_collection(database_id, tenant_id.as_u64(), key.name())?
        .filter(|coll| coll.is_active)
    else {
        return Ok(CollectionEngineSet::default());
    };
    let doc_engine = match &coll.collection_type {
        CollectionType::Document(DocumentMode::Strict(_)) => Some(EngineId::DocumentStrict),
        CollectionType::Document(DocumentMode::Schemaless) => Some(EngineId::DocumentSchemaless),
        _ => None,
    };
    let mut set = CollectionEngineSet {
        doc_engine,
        primary_engine: None,
        has_fts: false,
        has_vector: false,
        has_spatial: false,
    };
    if coll.primary == PrimaryEngine::Vector || coll.vector_primary.is_some() {
        set.primary_engine = Some(EngineId::Vector);
        set.has_vector = true;
    } else {
        set.primary_engine = match &coll.collection_type {
            CollectionType::Document(DocumentMode::Strict(_)) => Some(EngineId::DocumentStrict),
            CollectionType::Document(DocumentMode::Schemaless) => {
                Some(EngineId::DocumentSchemaless)
            }
            CollectionType::KeyValue(_) => Some(EngineId::Kv),
            CollectionType::Columnar(ColumnarProfile::Plain) => Some(EngineId::Columnar),
            CollectionType::Columnar(ColumnarProfile::Timeseries { .. }) => {
                Some(EngineId::Timeseries)
            }
            CollectionType::Columnar(ColumnarProfile::Spatial { .. }) => {
                set.has_spatial = true;
                Some(EngineId::Spatial)
            }
        };
    }
    let records = catalog.list_committed_index_records_for_collection(
        database_id.as_u64(),
        tenant_id.as_u64(),
        key.name(),
    )?;
    for record in records {
        if record.state == IndexRecordState::Dropping {
            continue;
        }
        match record.kind {
            IndexKind::FullText => set.has_fts = true,
            IndexKind::Vector | IndexKind::Sparse => set.has_vector = true,
            IndexKind::Spatial => set.has_spatial = true,
            IndexKind::Secondary | IndexKind::Sorted => {}
        }
    }
    Ok(set)
}
