// SPDX-License-Identifier: Apache-2.0

//! CTE inlining inside a LATERAL plan.
//!
//! Every plan a LATERAL join holds resolves the CTE: the outer side, a
//! loop's inner plan and each ON subquery. A top-k inner side is a
//! collection name, and the planner refuses a CTE there.

use crate::types::{LateralLoopPlan, LateralOnSubquery, LateralTopKPlan, SqlPlan};

use super::inline::inline_cte;

/// `top_k` with `cte_name` resolved in each plan it holds.
pub(super) fn top_k(
    top_k: &LateralTopKPlan,
    cte_name: &str,
    cte_plan: &SqlPlan,
) -> LateralTopKPlan {
    let mut top_k = top_k.clone();
    top_k.outer = Box::new(inline_cte(&top_k.outer, cte_name, cte_plan));
    on_subqueries(&mut top_k.on_subqueries, cte_name, cte_plan);
    top_k
}

/// `lateral_loop` with `cte_name` resolved in each plan it holds.
pub(super) fn lateral_loop(
    lateral_loop: &LateralLoopPlan,
    cte_name: &str,
    cte_plan: &SqlPlan,
) -> LateralLoopPlan {
    let mut lateral_loop = lateral_loop.clone();
    lateral_loop.outer = Box::new(inline_cte(&lateral_loop.outer, cte_name, cte_plan));
    lateral_loop.inner = Box::new(inline_cte(&lateral_loop.inner, cte_name, cte_plan));
    on_subqueries(&mut lateral_loop.on_subqueries, cte_name, cte_plan);
    lateral_loop
}

fn on_subqueries(on_subqueries: &mut [LateralOnSubquery], cte_name: &str, cte_plan: &SqlPlan) {
    for on in on_subqueries {
        on.plan = inline_cte(&on.plan, cte_name, cte_plan);
    }
}
