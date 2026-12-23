// SPDX-License-Identifier: BUSL-1.1

//! Control flow execution: IF/ELSIF/ELSE, WHILE, LOOP, FOR.

use super::Flow;
use super::StatementExecutor;
use crate::control::planner::procedural::ast::*;
use crate::control::planner::procedural::executor::bindings::RowBindings;
use crate::control::planner::procedural::executor::eval;
use crate::control::planner::procedural::executor::fuel::ExecutionBudget;

/// The condition/branches of an `IF/ELSIF/ELSE` statement.
pub(super) struct IfBranches<'a> {
    pub condition: &'a SqlExpr,
    pub then_block: &'a [Statement],
    pub elsif_branches: &'a [ElsIfBranch],
    pub else_block: &'a Option<Vec<Statement>>,
}

/// The bounds/body of a `FOR` loop statement.
pub(super) struct ForLoopSpec<'a> {
    pub var: &'a str,
    pub start: &'a SqlExpr,
    pub end: &'a SqlExpr,
    pub reverse: bool,
    pub body: &'a [Statement],
}

impl<'a> StatementExecutor<'a> {
    pub(super) async fn execute_if(
        &self,
        branches: IfBranches<'_>,
        bindings: &RowBindings,
        budget: &mut ExecutionBudget,
    ) -> crate::Result<Flow> {
        let IfBranches {
            condition,
            then_block,
            elsif_branches,
            else_block,
        } = branches;
        let effective = self.effective_bindings(bindings);
        let cond_sql = effective.substitute(&condition.sql);
        if eval::evaluate_condition(self.state, self.database_id, self.tenant_id, &cond_sql).await?
        {
            return self
                .execute_statements_flow(then_block, bindings, budget)
                .await;
        }
        for branch in elsif_branches {
            let effective = self.effective_bindings(bindings);
            let branch_cond = effective.substitute(&branch.condition.sql);
            if eval::evaluate_condition(self.state, self.database_id, self.tenant_id, &branch_cond)
                .await?
            {
                return self
                    .execute_statements_flow(&branch.body, bindings, budget)
                    .await;
            }
        }
        if let Some(else_stmts) = else_block {
            return self
                .execute_statements_flow(else_stmts, bindings, budget)
                .await;
        }
        Ok(Flow::Continue)
    }

    pub(super) async fn execute_while(
        &self,
        condition: &SqlExpr,
        body: &[Statement],
        bindings: &RowBindings,
        budget: &mut ExecutionBudget,
    ) -> crate::Result<Flow> {
        loop {
            budget.consume_iteration()?;
            let effective = self.effective_bindings(bindings);
            let cond_sql = effective.substitute(&condition.sql);
            if !eval::evaluate_condition(self.state, self.database_id, self.tenant_id, &cond_sql)
                .await?
            {
                break;
            }
            match self.execute_statements_flow(body, bindings, budget).await? {
                Flow::Break => break,
                Flow::Continue | Flow::LoopContinue => {}
            }
        }
        Ok(Flow::Continue)
    }

    pub(super) async fn execute_loop(
        &self,
        body: &[Statement],
        bindings: &RowBindings,
        budget: &mut ExecutionBudget,
    ) -> crate::Result<Flow> {
        loop {
            budget.consume_iteration()?;
            match self.execute_statements_flow(body, bindings, budget).await? {
                Flow::Break => break,
                Flow::Continue | Flow::LoopContinue => {}
            }
        }
        Ok(Flow::Continue)
    }

    pub(super) async fn execute_for(
        &self,
        spec: ForLoopSpec<'_>,
        bindings: &RowBindings,
        budget: &mut ExecutionBudget,
    ) -> crate::Result<Flow> {
        let ForLoopSpec {
            var,
            start,
            end,
            reverse,
            body,
        } = spec;
        let effective = self.effective_bindings(bindings);
        let start_sql = effective.substitute(&start.sql);
        let end_sql = effective.substitute(&end.sql);
        let start_val =
            eval::evaluate_int(self.state, self.database_id, self.tenant_id, &start_sql).await?;
        let end_val =
            eval::evaluate_int(self.state, self.database_id, self.tenant_id, &end_sql).await?;

        let range: Box<dyn Iterator<Item = i64> + Send> = if reverse {
            Box::new((end_val..=start_val).rev())
        } else {
            Box::new(start_val..=end_val)
        };

        let _shadow_guard = self.shadow_local_var(var);
        for val in range {
            budget.consume_iteration()?;
            self.clear_local_var(var);
            let loop_bindings = bindings.with_variable(var, &val.to_string());
            match self
                .execute_statements_flow(body, &loop_bindings, budget)
                .await?
            {
                Flow::Break => break,
                Flow::Continue | Flow::LoopContinue => {}
            }
        }
        Ok(Flow::Continue)
    }
}
