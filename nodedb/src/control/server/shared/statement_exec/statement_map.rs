// SPDX-License-Identifier: BUSL-1.1

//! The statement each planned task belongs to.
//!
//! A request plans as one task set. The map holds one statement index per
//! task, in task order. A derived task (an implicit edge, a balance move)
//! takes the statement of the task whose processing appended it.

use nodedb_physical::physical_task::PhysicalTask;

/// One statement index per task, in task order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StatementMap(Vec<u32>);

impl StatementMap {
    /// The map of a request of one statement that plans `tasks` tasks.
    pub fn single(tasks: usize) -> Self {
        Self(vec![0; tasks])
    }

    /// Add one task of `statement` at the end.
    pub fn push(&mut self, statement: u32) {
        self.0.push(statement);
    }

    /// The number of tasks the map covers.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the map covers no task.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The statement of `task`, or `None` for an index past the end.
    pub fn statement_of(&self, task: usize) -> Option<u32> {
        self.0.get(task).copied()
    }

    /// One past the highest statement index, or 0 for an empty map.
    /// A trailing statement that plans no task is not counted.
    pub fn statement_count(&self) -> usize {
        self.0
            .iter()
            .max()
            .map_or(0, |highest| *highest as usize + 1)
    }

    /// Add one entry per derived task, in append order.
    ///
    /// `parents[i]` is the index of the task whose processing appended
    /// derived task `i`. Each derived task takes its parent's statement.
    /// A parent must sit before its child, so it has an entry when the
    /// child is pushed. A parent with no entry returns an internal error.
    pub fn push_derived(&mut self, parents: &[usize]) -> crate::Result<()> {
        for &parent in parents {
            let Some(statement) = self.statement_of(parent) else {
                return Err(crate::Error::Internal {
                    detail: format!(
                        "derived task {} names parent task {parent}, which has no statement",
                        self.len()
                    ),
                });
            };
            self.push(statement);
        }
        Ok(())
    }

    /// Debug check: the map holds one entry per task.
    pub fn debug_check_covers(&self, tasks: &[PhysicalTask]) {
        debug_assert_eq!(
            self.len(),
            tasks.len(),
            "the statement map must hold one entry per task"
        );
    }

    /// Group `items`, one per task in task order, by statement.
    ///
    /// The result holds one list per statement: at least `statement_count`
    /// lists, and one more than the highest statement the map names. A task
    /// with no entry in the map returns an internal error.
    pub fn group<T>(
        &self,
        items: impl IntoIterator<Item = T>,
        statement_count: usize,
    ) -> crate::Result<StatementGroups<T>> {
        let count = statement_count.max(self.statement_count());
        let mut by_statement: Vec<Vec<T>> = (0..count).map(|_| Vec::new()).collect();
        let mut task_statements = Vec::with_capacity(self.len());
        for (task, item) in items.into_iter().enumerate() {
            let statement = self.statement_of(task).map(|statement| statement as usize);
            // Every entry is below `count`, so a mapped task finds its list.
            let Some((statement, list)) = statement
                .and_then(|statement| by_statement.get_mut(statement).map(|l| (statement, l)))
            else {
                return Err(crate::Error::Internal {
                    detail: format!(
                        "task {task} has no statement: the statement map holds {} entries",
                        self.len()
                    ),
                });
            };
            list.push(item);
            task_statements.push(statement);
        }
        Ok(StatementGroups {
            by_statement,
            task_statements,
        })
    }
}

/// Per-task items grouped by statement. See [`StatementMap::group`].
#[derive(Debug)]
pub struct StatementGroups<T> {
    /// One list per statement, in statement order. A statement that planned
    /// no task has an empty list.
    pub by_statement: Vec<Vec<T>>,
    /// The statement of each task, in task order.
    pub task_statements: Vec<usize>,
}

#[cfg(test)]
#[path = "statement_map_tests.rs"]
mod tests;
