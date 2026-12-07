// SPDX-License-Identifier: BUSL-1.1

//! One planned SQL statement, run the same way by every protocol: its atomic
//! routes, its per-task loop, the single-task dispatch primitive, and the
//! fold of its answer. Each protocol renders the answer in its own shape.

pub mod answer;
pub mod atomic;
pub mod dispatch;
pub mod edge_recon;
pub mod error;
pub mod fallible_returning;
pub mod read_rows;
pub mod several_writes;
pub mod statement_map;
pub mod task_loop;

pub(crate) use answer::StatementAnswer;
pub(crate) use atomic::{AtomicRoute, AtomicStatement, calvin_answer, route_atomic_statement};
pub(crate) use dispatch::authorize_one_task;
pub(crate) use edge_recon::{
    EdgeRecon, try_edge_recon, try_multi_shard_predicate_recon, try_settled_recon,
};
pub(crate) use error::StatementError;
pub use error::{RequestError, StatementAt};
pub(crate) use read_rows::{ReadStatement, collect_read_rows};
pub(crate) use several_writes::{SeveralWrites, several_writes_route, writes_unmaterialized_clone};
pub use statement_map::{StatementGroups, StatementMap};
pub(crate) use task_loop::{
    PlannedStatement, StatementExec, run_implicit_statement, run_statement_loop,
};
