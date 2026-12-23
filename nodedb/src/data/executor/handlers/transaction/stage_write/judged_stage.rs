// SPDX-License-Identifier: BUSL-1.1

//! A `MetaOp::StageWrite` with the subquery values its `CHECK`s read.

use nodedb_physical::physical_plan::{CheckFacts, PhysicalPlan};

use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::enforcement::check_constraint::CheckSubqueries;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Stage `plan` and judge its post-images with `check_facts` in scope.
    pub(in crate::data::executor) fn execute_judged_stage_write(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        plan: &PhysicalPlan,
        check_facts: &[CheckFacts],
    ) -> Response {
        let held = std::mem::replace(
            &mut self.apply_scope.check_subqueries,
            CheckSubqueries::Resolved(check_facts.into()),
        );
        let response = self.execute_stage_write(task, tid, plan);
        self.apply_scope.check_subqueries = held;
        response
    }
}
