// SPDX-License-Identifier: BUSL-1.1

//! MATCH pattern AST — Cypher-compatible graph pattern representations.
//!
//! Represents parsed MATCH queries as structured data for compilation
//! into physical execution plans. Supports:
//! - Node bindings with optional labels: `(a:Person)`
//! - Edge bindings with types and direction: `-[:KNOWS]->`
//! - Variable-length paths: `[:KNOWS*1..3]`
//! - OPTIONAL MATCH (LEFT JOIN semantics)
//! - Anti-join via WHERE NOT EXISTS { MATCH ... }
//! - Multiple comma-separated patterns (self-join)

use nodedb_types::Value;
use serde::{Deserialize, Serialize};

/// A complete MATCH query with clauses, predicates, and return projection.
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct MatchQuery {
    /// MATCH and OPTIONAL MATCH clauses.
    pub clauses: Vec<MatchClause>,
    /// WHERE predicates (field = value, comparison operators).
    pub where_predicates: Vec<WherePredicate>,
    /// RETURN column list. Empty = return all bound variables.
    pub return_columns: Vec<ReturnColumn>,
    /// Whether RETURN DISTINCT was specified.
    pub distinct: bool,
    /// LIMIT on returned rows: the cap on the merged result, after ORDER BY
    /// and OFFSET.
    pub limit: Option<usize>,
    /// OFFSET: rows of the ordered, merged result to skip before LIMIT.
    pub offset: Option<usize>,
    /// ORDER BY clauses.
    pub order_by: Vec<OrderByColumn>,
    /// Optional collection name from `IN 'collection'` clause.
    pub collection: Option<String>,
}

/// A single MATCH or OPTIONAL MATCH clause containing one or more patterns.
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct MatchClause {
    /// Pattern triples: `(a)-[r]->(b)`.
    /// Multiple patterns in one clause (comma-separated) represent self-joins.
    pub patterns: Vec<PatternChain>,
    /// Whether this is an OPTIONAL MATCH (LEFT JOIN semantics).
    pub optional: bool,
}

/// A chain of connected pattern triples: `(a)-[r1]->(b)-[r2]->(c)`.
///
/// Represented as a sequence of triples sharing intermediate node bindings.
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct PatternChain {
    pub triples: Vec<PatternTriple>,
}

/// A single pattern element: `(src)-[edge]->(dst)`.
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct PatternTriple {
    pub src: NodeBinding,
    pub edge: EdgeBinding,
    pub dst: NodeBinding,
}

/// A node variable binding in a pattern.
///
/// `(a:Person)` → `NodeBinding { name: Some("a"), label: Some("Person") }`
/// `(:Person)` → `NodeBinding { name: None, label: Some("Person") }`
/// `(a)` → `NodeBinding { name: Some("a"), label: None }`
/// `()` → `NodeBinding { name: None, label: None }`
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct NodeBinding {
    /// Variable name (e.g., `a`). None for anonymous nodes.
    pub name: Option<String>,
    /// Required node label (collection/type filter). None = any type.
    pub label: Option<String>,
}

/// An edge variable binding in a pattern.
///
/// `-[:KNOWS]->` → `EdgeBinding { name: None, edge_type: Some("KNOWS"), direction: Right, .. }`
/// `-[r:KNOWS*1..3]->` → variable-length path
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct EdgeBinding {
    /// Variable name (e.g., `r`). None for anonymous edges.
    pub name: Option<String>,
    /// Required edge type/label. None = any type.
    pub edge_type: Option<String>,
    /// Traversal direction.
    pub direction: EdgeDirection,
    /// Minimum hops (1 for fixed-length, >0 for variable-length).
    pub min_hops: usize,
    /// Maximum hops (same as min_hops for fixed-length).
    pub max_hops: usize,
}

impl EdgeBinding {
    /// Whether this is a variable-length path (min != max or > 1 hop).
    pub fn is_variable_length(&self) -> bool {
        self.min_hops != self.max_hops || self.min_hops > 1
    }
}

/// Edge traversal direction.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[repr(u8)]
#[msgpack(c_enum)]
pub enum EdgeDirection {
    /// `->` (outbound)
    Right = 0,
    /// `<-` (inbound)
    Left = 1,
    /// `-` (undirected / both directions)
    Both = 2,
}

impl EdgeDirection {
    /// Convert to CSR Direction.
    pub fn to_csr_direction(self) -> crate::engine::graph::edge_store::Direction {
        match self {
            Self::Right => crate::engine::graph::edge_store::Direction::Out,
            Self::Left => crate::engine::graph::edge_store::Direction::In,
            Self::Both => crate::engine::graph::edge_store::Direction::Both,
        }
    }
}

/// A WHERE predicate.
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub enum WherePredicate {
    /// `a.name = 'Alice'`
    Equals {
        binding: String,
        field: String,
        value: String,
    },
    /// `a.age > 25`
    Comparison {
        binding: String,
        field: String,
        op: ComparisonOp,
        value: String,
    },
    /// `a.w = NULL` / `a.w <> NULL` / `a.age > NULL`
    NullComparison {
        binding: String,
        field: String,
        op: ComparisonOp,
    },
    /// `a.w IS NULL` / `a.w IS NOT NULL`
    IsNull {
        binding: String,
        field: String,
        negated: bool,
    },
    /// `a.w IN (1, NULL)` / `a.w NOT IN (1, NULL)`
    InList {
        binding: String,
        field: String,
        values: Vec<Value>,
        negated: bool,
    },
    /// Logical conjunction (`left AND right`).
    And(Vec<WherePredicate>),
    /// Logical disjunction (`left OR right`).
    Or(Vec<WherePredicate>),
    /// Kleene three-valued negation (`NOT expr`).
    Not(Box<WherePredicate>),
    /// `WHERE NOT EXISTS { MATCH (a)-[:BLOCKED]->(b) }`
    NotExists { sub_pattern: MatchClause },
    /// `WHERE id(r) = 'purchase-001'` or `WHERE id(r1) <> id(r2)`.
    Id {
        binding: String,
        op: ComparisonOp,
        value: String,
        rhs_is_id: bool,
    },
    /// `WHERE id(r) = NULL` / `WHERE id(r) <> NULL`.
    IdNullComparison { binding: String, op: ComparisonOp },
    /// `WHERE id(r) IS NULL` / `WHERE id(r) IS NOT NULL`.
    IdIsNull { binding: String, negated: bool },
    /// `WHERE id(r) IN ('a', NULL)` / `WHERE id(r) NOT IN ('a', NULL)`.
    IdInList {
        binding: String,
        values: Vec<Value>,
        negated: bool,
    },
}

impl WherePredicate {
    /// Append every `(binding, field)` property access referenced anywhere in
    /// this predicate tree.
    pub fn collect_property_accesses<'a>(&'a self, out: &mut Vec<(&'a str, &'a str)>) {
        match self {
            Self::Equals { binding, field, .. }
            | Self::Comparison { binding, field, .. }
            | Self::NullComparison { binding, field, .. }
            | Self::IsNull { binding, field, .. }
            | Self::InList { binding, field, .. }
                if !field.is_empty() =>
            {
                out.push((binding.as_str(), field.as_str()));
            }
            Self::And(parts) | Self::Or(parts) => {
                for part in parts {
                    part.collect_property_accesses(out);
                }
            }
            Self::Not(inner) => inner.collect_property_accesses(out),
            Self::Equals { .. }
            | Self::Comparison { .. }
            | Self::NullComparison { .. }
            | Self::IsNull { .. }
            | Self::InList { .. }
            | Self::NotExists { .. }
            | Self::Id { .. }
            | Self::IdNullComparison { .. }
            | Self::IdIsNull { .. }
            | Self::IdInList { .. } => {}
        }
    }

    /// Append every binding variable referenced inside an `id(<var>)` call
    /// anywhere in this predicate tree.
    pub fn collect_id_calls<'a>(&'a self, out: &mut Vec<&'a str>) {
        match self {
            Self::Id {
                binding,
                value,
                rhs_is_id,
                ..
            } => {
                out.push(binding.as_str());
                if *rhs_is_id {
                    out.push(value.as_str());
                }
            }
            Self::IdNullComparison { binding, .. }
            | Self::IdIsNull { binding, .. }
            | Self::IdInList { binding, .. } => {
                out.push(binding.as_str());
            }
            Self::And(parts) | Self::Or(parts) => {
                for part in parts {
                    part.collect_id_calls(out);
                }
            }
            Self::Not(inner) => inner.collect_id_calls(out),
            Self::Equals { .. }
            | Self::Comparison { .. }
            | Self::NullComparison { .. }
            | Self::IsNull { .. }
            | Self::InList { .. }
            | Self::NotExists { .. } => {}
        }
    }
}

/// Comparison operator for WHERE predicates.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[repr(u8)]
#[msgpack(c_enum)]
pub enum ComparisonOp {
    Eq = 0,
    Neq = 1,
    Lt = 2,
    Lte = 3,
    Gt = 4,
    Gte = 5,
}

/// A RETURN column specification.
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct ReturnColumn {
    /// Expression: `a.name`, `b`, `count(*)`.
    pub expr: String,
    /// Optional alias: `AS alias_name`.
    pub alias: Option<String>,
}

/// ORDER BY column.
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct OrderByColumn {
    pub expr: String,
    pub ascending: bool,
}

/// The first character of a binding name the compiler chose, not the query.
///
/// No variable a query names holds a NUL byte. The executor strips every row
/// key that opens with one before a row reaches a client.
pub const COMPILER_NAME_PREFIX: char = '\u{0}';

/// Whether the compiler chose `name`.
pub fn is_compiler_name(name: &str) -> bool {
    name.starts_with(COMPILER_NAME_PREFIX)
}

/// Parse an `id(<var>)` expression (case-insensitive `id`, single identifier
/// inside parentheses). Returns `None` for any other expression.
pub fn parse_id_call(expr: &str) -> Option<&str> {
    let trimmed = expr.trim();
    let prefix = trimmed.get(..2)?;
    if !prefix.eq_ignore_ascii_case("id") {
        return None;
    }
    let after_name = trimmed[2..].trim_start();
    let inner = after_name.strip_prefix('(')?.strip_suffix(')')?.trim();
    if inner.is_empty()
        || !inner
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80)
    {
        return None;
    }
    Some(inner)
}

impl MatchQuery {
    /// Get all unique node variable names the query binds. A node the
    /// compiler named for the query is not one of them.
    pub fn bound_node_names(&self) -> Vec<String> {
        let mut names = Vec::new();
        for clause in &self.clauses {
            for chain in &clause.patterns {
                for triple in &chain.triples {
                    if let Some(ref n) = triple.src.name
                        && !is_compiler_name(n)
                        && !names.contains(n)
                    {
                        names.push(n.clone());
                    }
                    if let Some(ref n) = triple.dst.name
                        && !is_compiler_name(n)
                        && !names.contains(n)
                    {
                        names.push(n.clone());
                    }
                }
            }
        }
        names
    }

    /// Every `(binding, field)` property access the query makes: a dotted
    /// RETURN or ORDER BY expression (including inside aggregate calls), and a
    /// WHERE predicate with a field.
    pub fn property_accesses(&self) -> Vec<(&str, &str)> {
        let mut out: Vec<(&str, &str)> = Vec::new();
        for col in &self.return_columns {
            out.extend(super::aggregate_ast::expr_property_access(&col.expr));
        }
        for col in &self.order_by {
            out.extend(super::aggregate_ast::expr_property_access(&col.expr));
        }
        for predicate in &self.where_predicates {
            predicate.collect_property_accesses(&mut out);
        }
        out
    }

    /// The edge variables referenced by `id(<var>)` in RETURN, ORDER BY, or WHERE.
    pub fn id_call_edge_vars(&self) -> std::collections::HashSet<String> {
        let edges = self.bound_edge_names();
        let mut out = std::collections::HashSet::new();
        let mut maybe_push = |var: &str| {
            if edges.iter().any(|e| e == var) {
                out.insert(var.to_string());
            }
        };
        for col in &self.return_columns {
            if let Some(var) = super::aggregate_ast::expr_id_call(&col.expr) {
                maybe_push(var);
            }
        }
        for col in &self.order_by {
            if let Some(var) = super::aggregate_ast::expr_id_call(&col.expr) {
                maybe_push(var);
            }
        }
        let mut where_ids = Vec::new();
        for predicate in &self.where_predicates {
            predicate.collect_id_calls(&mut where_ids);
        }
        for var in where_ids {
            maybe_push(var);
        }
        out
    }

    /// Whether any `RETURN` column is an aggregate call (`count`, `sum`, `min`,
    /// `max`, `avg`).
    pub fn has_return_aggregates(&self) -> bool {
        use super::aggregate_ast::{ReturnExpr, parse_return_expr};
        self.return_columns
            .iter()
            .any(|col| matches!(parse_return_expr(&col.expr), Ok(ReturnExpr::Aggregate(_))))
    }

    /// Whether the query defers tail execution (projection, aggregation,
    /// `DISTINCT`, `ORDER BY`, `OFFSET`, `LIMIT`) from data plane cores to the
    /// coordinator after merging and deduplicating matches.
    pub fn defers_tail(&self) -> bool {
        self.reads_node_properties() || self.has_return_aggregates()
    }

    /// Whether the query reads a property of a node variable: `a.field` in
    /// RETURN, ORDER BY or WHERE, where `a` is not a relationship.
    ///
    /// A node's document lives on one data plane core and a match can be found
    /// on another, so such a query finishes on the control plane, after the
    /// documents of its nodes are fetched.
    pub fn reads_node_properties(&self) -> bool {
        let edges = self.bound_edge_names();
        self.property_accesses()
            .into_iter()
            .any(|(binding, _)| !edges.iter().any(|e| e == binding))
    }

    /// The edge variables whose properties the query reads. A row carries
    /// each one's property object from the moment the edge is bound.
    pub fn edge_property_vars(&self) -> std::collections::HashSet<String> {
        let edges = self.bound_edge_names();
        self.property_accesses()
            .into_iter()
            .filter(|(binding, _)| edges.iter().any(|e| e == binding))
            .map(|(binding, _)| binding.to_string())
            .collect()
    }

    /// Every edge binding of the query's top-level clauses, by variable name.
    pub fn edge_bindings(&self) -> impl Iterator<Item = &EdgeBinding> {
        self.clauses
            .iter()
            .flat_map(|c| c.patterns.iter())
            .flat_map(|chain| chain.triples.iter())
            .map(|triple| &triple.edge)
    }

    /// Get all unique edge variable names bound in the query.
    pub fn bound_edge_names(&self) -> Vec<String> {
        let mut names = Vec::new();
        for clause in &self.clauses {
            for chain in &clause.patterns {
                for triple in &chain.triples {
                    if let Some(ref n) = triple.edge.name
                        && !names.contains(n)
                    {
                        names.push(n.clone());
                    }
                }
            }
        }
        names
    }
}
