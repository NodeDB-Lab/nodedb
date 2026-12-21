// SPDX-License-Identifier: BUSL-1.1

//! Native `OpCode::GraphRagFusion` physical plan builder (two- and three-source).

use nodedb_physical::physical_plan::GraphOp;
use nodedb_types::QualifiedCollection;
use nodedb_types::protocol::TextFields;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::native::dispatch::DispatchCtx;
use crate::engine::graph::traversal_options::MAX_GRAPH_TRAVERSAL_DEPTH;

use super::parse_direction;

const FUSION_TOP_K_CAP: usize = 10_000;

fn check_rrf_k(name: &str, value: f64) -> crate::Result<f64> {
    if !value.is_finite() || value <= 0.0 {
        return Err(crate::Error::BadRequest {
            detail: format!("{name} must be a positive finite number; got {value}"),
        });
    }
    Ok(value)
}

fn clamped_depth(value: Option<u32>, default: usize) -> crate::Result<usize> {
    let v = value.map(|v| v as usize).unwrap_or(default);
    if v > MAX_GRAPH_TRAVERSAL_DEPTH {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "expansion_depth {v} exceeds maximum allowed value {MAX_GRAPH_TRAVERSAL_DEPTH}"
            ),
        });
    }
    Ok(v)
}

/// The one edge label RAG fusion expands along.
///
/// RAG fusion follows one label or every label. A request with more than one
/// label is refused, never cut down to its first.
fn rag_fusion_edge_label(fields: &TextFields) -> crate::Result<Option<String>> {
    match fields.edge_labels.as_deref() {
        None | Some([]) => Ok(None),
        Some([label]) => Ok(Some(label.clone())),
        Some(labels) => Err(crate::Error::BadRequest {
            detail: format!(
                "RAG fusion takes one edge label, got {}: {labels:?}; send one label or none",
                labels.len()
            ),
        }),
    }
}

pub(crate) async fn build_rag_fusion(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let query_vector = fields
        .query_vector
        .as_ref()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| crate::Error::BadRequest {
            detail: "missing or empty 'query_vector'".to_string(),
        })?;
    let vector_top_k = fields.vector_top_k.unwrap_or(20) as usize;
    let final_top_k = fields.final_top_k.unwrap_or(10) as usize;
    if vector_top_k > FUSION_TOP_K_CAP || final_top_k > FUSION_TOP_K_CAP {
        return Err(crate::Error::BadRequest {
            detail: format!("fusion top_k exceeds maximum allowed value {FUSION_TOP_K_CAP}"),
        });
    }
    let vector_k = check_rrf_k("vector_k", fields.vector_k.unwrap_or(60.0))?;
    let graph_k = check_rrf_k("graph_k", fields.graph_k.unwrap_or(60.0))?;
    let (bm25_query, bm25_field, rrf_k_triple) = match (&fields.bm25_query, &fields.bm25_field) {
        (Some(query), Some(field)) => {
            let text_k = check_rrf_k("text_k", fields.text_k.unwrap_or(60.0))?;
            crate::control::planner::catalog_adapter::check_text_read(
                ctx.state.credentials.catalog(),
                ctx.database_id().as_u64(),
                ctx.tenant_id().as_u64(),
                collection,
                Some(field.as_str()),
            )?;
            (
                Some(query.clone()),
                Some(field.clone()),
                Some((vector_k, text_k, graph_k)),
            )
        }
        (Some(_), None) => {
            return Err(crate::Error::BadRequest {
                detail: "native RAG fusion with 'bm25_query' requires 'bm25_field'".to_string(),
            });
        }
        (None, Some(_)) => {
            return Err(crate::Error::BadRequest {
                detail: "native RAG fusion with 'bm25_field' requires 'bm25_query'".to_string(),
            });
        }
        (None, None) => {
            if let Some(tk) = fields.text_k {
                check_rrf_k("text_k", tk)?;
            }
            (None, None, None)
        }
    };
    Ok(PhysicalPlan::Graph(GraphOp::RagFusion {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        query_vector: query_vector.clone(),
        vector_top_k,
        edge_label: rag_fusion_edge_label(fields)?,
        direction: parse_direction(fields.direction.as_deref())?,
        expansion_depth: clamped_depth(fields.expansion_depth, 2)?,
        final_top_k,
        rrf_k: (vector_k, graph_k),
        rrf_k_triple,
        vector_field: fields.vector_field.clone().unwrap_or_default(),
        options: Default::default(),
        bm25_query,
        bm25_field,
        stage: nodedb_physical::physical_plan::RagStage::Local,
        // The native graph ops carry no temporal field: they read the
        // current graph. `AS OF` reads go through the SQL surface.
        scope: nodedb_physical::physical_plan::GraphReadScope::default(),
    }))
}

#[cfg(test)]
#[path = "rag_fusion_tests.rs"]
mod tests;
