// SPDX-License-Identifier: Apache-2.0

//! Plan-time substitution of session-dependent SQL scalar functions.

mod expr;
mod plan;
mod recursive_ast;

pub(crate) use expr::resolve_projections;
pub use expr::{is_session_function, resolve_session_expr};
pub(crate) use plan::resolve_session_in_plan_mut;

#[cfg(test)]
mod tests;
