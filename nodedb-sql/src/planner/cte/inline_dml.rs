// SPDX-License-Identifier: Apache-2.0

//! CTE inlining for DML `selection_query` subplans.

use crate::types::{DmlSelectionQuery, SqlPlan, VectorPrimaryDeletePlan, VectorPrimaryUpdatePlan};

use super::inline::inline_cte;

pub(super) fn inline_selection_query(
    selection: &Option<DmlSelectionQuery>,
    cte_name: &str,
    cte_plan: &SqlPlan,
) -> Option<DmlSelectionQuery> {
    selection.as_ref().map(|sel| DmlSelectionQuery {
        query: Box::new(inline_cte(&sel.query, cte_name, cte_plan)),
        key_columns: sel.key_columns.clone(),
        residual_filters: sel.residual_filters.clone(),
    })
}

pub(super) fn inline_vector_delete(
    vp: &VectorPrimaryDeletePlan,
    cte_name: &str,
    cte_plan: &SqlPlan,
) -> SqlPlan {
    SqlPlan::VectorPrimaryDelete(VectorPrimaryDeletePlan {
        selection_query: inline_selection_query(&vp.selection_query, cte_name, cte_plan),
        ..vp.clone()
    })
}

pub(super) fn inline_vector_update(
    vp: &VectorPrimaryUpdatePlan,
    cte_name: &str,
    cte_plan: &SqlPlan,
) -> SqlPlan {
    SqlPlan::VectorPrimaryUpdate(VectorPrimaryUpdatePlan {
        selection_query: inline_selection_query(&vp.selection_query, cte_name, cte_plan),
        ..vp.clone()
    })
}
