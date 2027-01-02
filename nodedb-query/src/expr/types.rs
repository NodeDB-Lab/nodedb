// SPDX-License-Identifier: Apache-2.0

//! SqlExpr AST node definitions.

use nodedb_types::Value;

/// The column name that references the whole row.
///
/// SQL `*` as a function argument (`to_jsonb(*)`) lowers to
/// `Column(WHOLE_ROW_COLUMN)`, which evaluates to the row document itself.
pub const WHOLE_ROW_COLUMN: &str = "*";

/// A serializable SQL expression that can be evaluated against a document.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum SqlExpr {
    /// Column reference: extract field value from the document.
    /// [`WHOLE_ROW_COLUMN`] is the whole document.
    Column(String),
    /// Literal value.
    Literal(Value),
    /// Binary operation: left op right.
    BinaryOp {
        left: Box<SqlExpr>,
        op: BinaryOp,
        right: Box<SqlExpr>,
    },
    /// Unary negation: `-expr`. `NOT expr` is [`SqlExpr::logical_not`].
    Negate(Box<SqlExpr>),
    /// Scalar function call.
    Function { name: String, args: Vec<SqlExpr> },
    /// CAST(expr AS type).
    Cast {
        expr: Box<SqlExpr>,
        to_type: CastType,
    },
    /// CASE WHEN cond1 THEN val1 ... ELSE default END.
    Case {
        operand: Option<Box<SqlExpr>>,
        when_thens: Vec<(SqlExpr, SqlExpr)>,
        else_expr: Option<Box<SqlExpr>>,
    },
    /// COALESCE(expr1, expr2, ...): first non-null value.
    Coalesce(Vec<SqlExpr>),
    /// NULLIF(expr1, expr2): returns NULL if expr1 = expr2, else expr1.
    NullIf(Box<SqlExpr>, Box<SqlExpr>),
    /// IS NULL / IS NOT NULL.
    IsNull { expr: Box<SqlExpr>, negated: bool },
    /// OLD column reference: extract field value from the pre-update document.
    /// Used in TRANSITION CHECK predicates. Resolves against the OLD row
    /// when evaluated via `eval_with_old()`. Returns NULL in normal `eval()`.
    OldColumn(String),
    /// `EXCLUDED.col` reference from `INSERT ... ON CONFLICT DO UPDATE`:
    /// the column value from the row proposed for insertion that
    /// triggered the conflict. Resolves against the incoming row when
    /// evaluated via `eval_with_excluded()`. Returns NULL in plain
    /// `eval()` / `eval_with_old()`.
    ExcludedColumn(String),
    /// Quantified comparison: `left <op> ANY(right)` (`all = false`) or
    /// `left <op> ALL(right)` (`all = true`).
    QuantifiedCompare {
        left: Box<SqlExpr>,
        op: BinaryOp,
        all: bool,
        right: Box<SqlExpr>,
    },
}

impl SqlExpr {
    /// Fold `exprs` with `op` into a balanced binary tree of depth
    /// `ceil(log2(exprs.len())) + 1`, returning `None` when `exprs` is empty.
    pub fn balanced_binary(mut exprs: Vec<SqlExpr>, op: BinaryOp) -> Option<SqlExpr> {
        match exprs.len() {
            0 => None,
            1 => exprs.pop(),
            n => {
                let right_exprs = exprs.split_off(n / 2);
                let left = Self::balanced_binary(exprs, op)?;
                let right = Self::balanced_binary(right_exprs, op)?;
                Some(SqlExpr::BinaryOp {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                })
            }
        }
    }
}

/// Binary operators.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[msgpack(c_enum)]
pub enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Eq,
    NotEq,
    Gt,
    GtEq,
    Lt,
    LtEq,
    And,
    Or,
    Concat,
    /// `IS DISTINCT FROM`: `<>` with NULL as a value, so never NULL.
    IsDistinctFrom,
    /// `IS NOT DISTINCT FROM`: `=` with NULL as a value, so never NULL.
    IsNotDistinctFrom,
}

pub use super::cast_type::CastType;

/// A computed projection column: alias + expression.
#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct ComputedColumn {
    pub alias: String,
    pub expr: SqlExpr,
}

/// The first character of the internal row key a computed entry writes
/// under. No wire identifier holds NUL, so such a key never meets a stored
/// column.
pub const COMPUTED_KEY_MARK: char = '\0';

/// What follows [`COMPUTED_KEY_MARK`] in the key of a named relation's column.
/// It keeps that key apart from the key of a computed entry, which a digit
/// follows.
const RELATION_KEY_TAG: char = 'r';

/// The row key of the column `name` at `position` of a named relation, for a
/// name that two columns of the relation share.
pub fn relation_row_key(position: usize, name: &str) -> String {
    format!("{COMPUTED_KEY_MARK}{RELATION_KEY_TAG}{position}:{name}")
}

/// Whether `key` is a [`relation_row_key`].
pub fn is_relation_row_key(key: &str) -> bool {
    key.strip_prefix(COMPUTED_KEY_MARK)
        .is_some_and(|rest| rest.starts_with(RELATION_KEY_TAG))
}

impl ComputedColumn {
    /// Whether this column writes under an internal computed key.
    ///
    /// Such a key names one computed entry. A row that already holds a value
    /// under it holds that entry's value, computed below the reader. The key
    /// of a relation's column is no such key: a relation around this one can
    /// have a column with the same key and another value.
    pub fn writes_internal_key(&self) -> bool {
        self.alias.starts_with(COMPUTED_KEY_MARK) && !is_relation_row_key(&self.alias)
    }
}

/// A GROUP BY key specification for aggregate physical execution.
///
/// A bare-column key extracts its value from the document field named by
/// `field` and emits it in the aggregate output row under `output_name`. For a
/// plain column these are the same string. `expr` carries a computed-key
/// expression to evaluate per row; it is always `None` for bare-column keys.
#[derive(
    Debug,
    Clone,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct GroupKeySpec {
    /// Output column name for this group key (alias, else the raw column name).
    pub output_name: String,
    /// Bare-column extraction key. `Some` for a plain `Column` group key.
    pub field: Option<String>,
    /// Computed-key expression, evaluated per row. `None` for bare-column keys.
    pub expr: Option<SqlExpr>,
}

impl GroupKeySpec {
    /// Build a bare-column group key: extract from `name` and emit under the
    /// same column name, with no computed expression.
    pub fn column(name: impl Into<String>) -> Self {
        let name = name.into();
        Self {
            output_name: name.clone(),
            field: Some(name),
            expr: None,
        }
    }
}
