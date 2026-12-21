// SPDX-License-Identifier: BUSL-1.1

//! Compiled RLS predicate AST with `$auth.*` session variable support.
//!
//! Predicates are parsed and validated at policy creation time, stored as
//! compiled AST nodes. At query time, the planner substitutes `$auth.*`
//! references with concrete values from `AuthContext`, producing static
//! `ScanFilter` values that the Data Plane can evaluate without any
//! awareness of sessions or JWT claims.
//!
//! # Predicate Expressions
//!
//! ```text
//! // Simple comparison with session variable:
//! user_id = $auth.id
//!
//! // Set membership:
//! $auth.roles CONTAINS 'admin'
//! allowed_groups INTERSECTS $auth.groups
//!
//! // Composite:
//! (user_id = $auth.id) OR ($auth.roles CONTAINS 'admin')
//!
//! // Nested metadata:
//! $auth.metadata.plan = 'enterprise'
//! ```
//!
//! # Policy Combination
//!
//! - **Permissive** (default): OR-combined. Row visible if ANY permissive policy passes.
//! - **Restrictive**: AND-combined. ALL restrictive policies must pass.
//! - Final: `(any permissive passes) AND (all restrictive pass)`

use nodedb_types::datetime::NdbDateTime;
use nodedb_types::json_msgpack::InstantKind;
use serde::{Deserialize, Serialize};

use super::auth_context::AuthContext;
use crate::bridge::scan_filter::FilterOp;

/// A compiled RLS predicate expression.
///
/// Parsed at policy creation time. Validated for correctness (unknown `$auth`
/// fields are rejected). Stored in `RlsPolicy::compiled_predicate`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RlsPredicate {
    /// Field comparison: `<doc_field> <op> <value_or_auth_ref>`.
    Compare {
        /// Document field path (e.g., "user_id", "tenant_id").
        field: String,
        /// Comparison operator.
        op: CompareOp,
        /// Right-hand side: literal or `$auth.*` reference.
        value: PredicateValue,
    },

    /// Set membership: `<set_source> CONTAINS <element>`.
    ///
    /// `set_source` is either a doc field (array) or `$auth.*` (array).
    /// `element` is either a literal or `$auth.*` (scalar).
    Contains {
        /// The set (must resolve to an array).
        set: PredicateValue,
        /// The element to check membership of.
        element: PredicateValue,
    },

    /// Set intersection: `<left_set> INTERSECTS <right_set>`.
    ///
    /// True if any element appears in both sets.
    Intersects {
        left: PredicateValue,
        right: PredicateValue,
    },

    /// Comparison of two values that name no document field:
    /// `$auth.status = 'active'`, or a bare `$auth.x` (`IS NOT NULL`).
    ///
    /// Plan-time only. Substitution resolves both sides against the session
    /// and lowers the result to a verdict, never to a row filter, so no row
    /// field can stand in for a session value.
    CompareValues {
        left: PredicateValue,
        op: CompareOp,
        right: PredicateValue,
    },

    /// Conjunction: all children must pass.
    And(Vec<RlsPredicate>),
    /// Disjunction: at least one child must pass.
    Or(Vec<RlsPredicate>),
    /// Negation.
    Not(Box<RlsPredicate>),

    /// Always-true sentinel (used for superuser bypass).
    AlwaysTrue,
    /// Always-false sentinel (used for deny-all).
    AlwaysFalse,
}

/// Comparison operators supported in RLS predicates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompareOp {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
    In,
    NotIn,
    Like,
    ILike,
    IsNull,
    IsNotNull,
}

impl CompareOp {
    /// The `ScanFilter` operator this comparison lowers to.
    pub fn as_filter_op(&self) -> FilterOp {
        match self {
            Self::Eq => FilterOp::Eq,
            Self::Ne => FilterOp::Ne,
            Self::Gt => FilterOp::Gt,
            Self::Gte => FilterOp::Gte,
            Self::Lt => FilterOp::Lt,
            Self::Lte => FilterOp::Lte,
            Self::In => FilterOp::In,
            Self::NotIn => FilterOp::NotIn,
            Self::Like => FilterOp::Like,
            Self::ILike => FilterOp::Ilike,
            Self::IsNull => FilterOp::IsNull,
            Self::IsNotNull => FilterOp::IsNotNull,
        }
    }

    /// Parse from SQL-style operator string.
    pub fn from_str_sql(s: &str) -> Option<Self> {
        match s {
            "=" => Some(Self::Eq),
            "!=" | "<>" => Some(Self::Ne),
            ">" => Some(Self::Gt),
            ">=" => Some(Self::Gte),
            "<" => Some(Self::Lt),
            "<=" => Some(Self::Lte),
            _ => {
                let upper = s.to_uppercase();
                match upper.as_str() {
                    "IN" => Some(Self::In),
                    "NOT_IN" | "NOT IN" => Some(Self::NotIn),
                    "LIKE" => Some(Self::Like),
                    "ILIKE" => Some(Self::ILike),
                    "IS_NULL" | "IS NULL" => Some(Self::IsNull),
                    "IS_NOT_NULL" | "IS NOT NULL" => Some(Self::IsNotNull),
                    _ => None,
                }
            }
        }
    }
}

/// A value in a predicate: either a literal or an `$auth.*` session reference.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PredicateValue {
    /// A literal JSON value (string, number, bool, array, null).
    Literal(serde_json::Value),
    /// A literal typed against the declared `TIMESTAMP` / `TIMESTAMPTZ`
    /// column it is compared with. Policy compilation resolves a numeric
    /// (epoch milliseconds) or text (ISO-8601) literal to this at
    /// `CREATE RLS POLICY` and again at every load, by the same rule the
    /// planner applies to a query predicate, so the Data Plane compares an
    /// instant with an instant.
    Instant { at: NdbDateTime, kind: InstantKind },
    /// A document field reference (resolved at Data Plane scan time).
    Field(String),
    /// A session variable reference: `$auth.id`, `$auth.roles`, etc.
    /// Resolved at plan time via `AuthContext::resolve_variable()`.
    AuthRef(String),
    /// A session function call: `$auth.scope_status('pro:all')`, `$auth.scope_expires_at('pro:all')`.
    /// Resolved at plan time via the scope grant store.
    AuthFunc { func: String, args: Vec<String> },
}

impl PredicateValue {
    /// Check if this is an `$auth.*` reference or function.
    pub fn is_auth_ref(&self) -> bool {
        matches!(self, Self::AuthRef(_) | Self::AuthFunc { .. })
    }

    /// Resolve this value using the given `AuthContext`.
    ///
    /// - `Literal`: returned as-is.
    /// - `Instant`: its ISO-8601 rendering.
    /// - `Field`: `None` (resolved at scan time by the Data Plane).
    /// - `AuthRef`: resolved via `AuthContext::resolve_variable()`.
    /// - `AuthFunc`: resolved via `AuthContext` metadata (pre-computed).
    ///
    /// Returns `None` if an `AuthRef`/`AuthFunc` cannot be resolved.
    pub fn resolve(&self, auth: &AuthContext) -> Option<serde_json::Value> {
        match self {
            Self::Literal(v) => Some(v.clone()),
            Self::Instant { at, .. } => Some(serde_json::Value::String(at.to_iso8601())),
            Self::Field(_) => None,
            Self::AuthRef(field) => auth.resolve_variable(field),
            Self::AuthFunc { func, args } => {
                // Functions are resolved via pre-computed metadata keys.
                // e.g., scope_status('pro:all') → metadata["scope_status.pro:all"]
                let arg = args.first().map(|s| s.as_str()).unwrap_or("");
                let key = format!("{func}.{arg}");
                auth.resolve_variable(&format!("metadata.{key}"))
            }
        }
    }

    /// Resolve this value to the `nodedb_types::Value` a `ScanFilter` carries.
    ///
    /// An `Instant` keeps its typed kind (`Value::NaiveDateTime` for a
    /// `TIMESTAMP` column, `Value::DateTime` for `TIMESTAMPTZ`); every other
    /// variant goes through [`Self::resolve`]. Returns `None` when a `Field`
    /// is asked for a value, or an `$auth.*` reference cannot be resolved.
    pub fn resolve_scan_value(&self, auth: &AuthContext) -> Option<nodedb_types::Value> {
        match self {
            Self::Instant { at, kind } => Some(kind.value(*at)),
            Self::Literal(_) | Self::Field(_) | Self::AuthRef(_) | Self::AuthFunc { .. } => {
                self.resolve(auth).map(nodedb_types::Value::from)
            }
        }
    }
}

/// Whether a policy is permissive (OR-combined) or restrictive (AND-combined).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum PolicyMode {
    /// Default: OR-combined with other permissive policies.
    /// Row visible if ANY permissive policy passes.
    #[default]
    Permissive,
    /// AND-combined: ALL restrictive policies must pass.
    /// Applied after permissive evaluation.
    Restrictive,
}

#[cfg(test)]
#[path = "predicate_tests.rs"]
mod tests;
