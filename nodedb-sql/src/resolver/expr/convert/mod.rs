// SPDX-License-Identifier: Apache-2.0

//! Convert sqlparser AST expressions to our SqlExpr IR.

mod array_concat;
pub mod builtins;
mod date_arith;
pub mod entry;
pub mod identifier;
pub mod literals;
pub mod null_safe;
pub mod operators;
pub mod predicates;
mod typed_literal;

pub use entry::convert_expr;
pub(in crate::resolver::expr) use entry::convert_expr_depth;
