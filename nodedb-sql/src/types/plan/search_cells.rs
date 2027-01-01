// SPDX-License-Identifier: Apache-2.0

//! Search-cell classification for plan variants.

use super::variants::SqlPlan;
use crate::types::query::Projection;

impl SqlPlan {
    /// Whether this plan's rows carry the search cells `distance` and
    /// `_surrogate`.
    ///
    /// The three variants here lower to the vector-hit row shape
    /// (`classify_hit_shape` → `HitShape::Vector`, over `VectorOp::Search |
    /// MultiSearch | SparseSearch | MultiVectorScoreSearch`): the engine emits
    /// `{id: <surrogate>, distance, …}` rows, and the post-process arm resolves
    /// the surrogate to the user primary key.
    ///
    /// Hybrid fusion rows (`HybridSearch`, `HybridSearchTriple`) classify as
    /// `HitShape::Hybrid` and carry a `doc_id` plus a score alias instead, so
    /// they are not search-cell plans.
    pub fn carries_search_cells(&self) -> bool {
        match self {
            SqlPlan::VectorSearch { .. }
            | SqlPlan::SparseSearch { .. }
            | SqlPlan::MultiVectorSearch { .. } => true,
            // A pass-through tail (e.g. `ORDER BY sparse_score(...) ASC` or
            // `ORDER BY vector_distance(...) DESC`) keeps the inner search's
            // `distance` and `_surrogate` cells on every emitted row. A list
            // that names an entry beside its star is a SELECT list of its
            // own, and returns the columns it spells.
            SqlPlan::Subquery {
                input, projection, ..
            } if projection.is_empty()
                || projection
                    .iter()
                    .all(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_))) =>
            {
                input.carries_search_cells()
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::temporal::TemporalScope;
    use crate::types::*;

    fn scan() -> SqlPlan {
        SqlPlan::Scan {
            collection: "c".into(),
            alias: None,
            engine: EngineType::DocumentSchemaless,
            filters: Vec::new(),
            projection: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: TemporalScope::default(),
        }
    }

    #[test]
    fn only_the_three_vector_hit_variants_carry_the_cells() {
        assert!(
            SqlPlan::VectorSearch {
                collection: "c".into(),
                field: "e".into(),
                query_vector: vec![0.1],
                top_k: Some(1),
                ef_search: 2,
                metric: Some(DistanceMetric::Cosine),
                filters: Vec::new(),
                array_prefilter: None,
                index_prefilter: None,
                ann_options: VectorAnnOptions::default(),
                skip_payload_fetch: false,
                payload_filters: Vec::new(),
                pk_prefilter: None,
                projection: Vec::new(),
                temporal: crate::temporal::TemporalScope::default(),
            }
            .carries_search_cells()
        );
        assert!(
            SqlPlan::SparseSearch {
                collection: "c".into(),
                field: "t".into(),
                query_entries: vec![(3, 1.0)],
                top_k: Some(1),
                filters: Vec::new(),
                projection: Vec::new(),
                temporal: crate::temporal::TemporalScope::default(),
            }
            .carries_search_cells()
        );
        assert!(
            SqlPlan::MultiVectorSearch {
                collection: "c".into(),
                query_vector: vec![0.1],
                top_k: 1,
                ef_search: 2,
                projection: Vec::new(),
                temporal: crate::temporal::TemporalScope::default(),
            }
            .carries_search_cells()
        );
        let sparse = SqlPlan::SparseSearch {
            collection: "c".into(),
            field: "t".into(),
            query_entries: vec![(3, 1.0)],
            top_k: None,
            filters: Vec::new(),
            projection: Vec::new(),
            temporal: crate::temporal::TemporalScope::default(),
        };
        assert!(
            SqlPlan::Subquery {
                input: Box::new(sparse.clone()),
                filters: Vec::new(),
                projection: Vec::new(),
                window_functions: Vec::new(),
                sort_keys: Vec::new(),
                offset: 0,
                distinct: false,
                limit: Some(2),
            }
            .carries_search_cells()
        );
        assert!(
            !SqlPlan::Subquery {
                input: Box::new(sparse),
                filters: Vec::new(),
                projection: vec![Projection::Column("id".into())],
                window_functions: Vec::new(),
                sort_keys: Vec::new(),
                offset: 0,
                distinct: false,
                limit: Some(2),
            }
            .carries_search_cells()
        );
        assert!(!scan().carries_search_cells());
    }
}
