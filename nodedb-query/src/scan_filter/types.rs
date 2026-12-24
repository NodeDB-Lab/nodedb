// SPDX-License-Identifier: Apache-2.0

//! `ScanFilter` record and its wire codec.

use crate::expr::SqlExpr;

use super::op::FilterOp;

/// A single filter predicate for document scan evaluation.
///
/// Supports comparison operators (`eq`, `ne`, `gt`, `gte`, `lt`, `lte`,
/// `contains`, `like`, `not_like`, `ilike`, `not_ilike`, `in`, `not_in`,
/// `is_null`, `is_not_null`, array predicates), disjunctive groups (`or`),
/// Kleene three-valued negation (`not`), and arbitrary `SqlExpr` predicates
/// (`expr`).
///
/// OR representation: `{"op": "or", "clauses": [[filter1, filter2], [filter3]]}`
/// means `(filter1 AND filter2) OR filter3`. Each clause is an AND-group;
/// the document evaluates the disjunction across groups.
///
/// NOT representation: `{"op": "not", "clauses": [[filter1, filter2]]}`
/// negates its inner clauses under Kleene three-valued logic.
///
/// Wire form (zerompk): `[field, op_name, value, clauses, expr]`. `op_name`
/// is the `FilterOp::as_str` tag and decodes through `FilterOp::parse`, so
/// an unknown name is a decode error.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ScanFilter {
    #[serde(default)]
    pub field: String,
    pub op: FilterOp,
    #[serde(default)]
    pub value: nodedb_types::Value,
    /// Disjunctive clause groups for `OR` / negated inner clauses for `NOT`.
    /// Each inner Vec is an AND-group.
    #[serde(default)]
    pub clauses: Vec<Vec<ScanFilter>>,
    /// Expression predicate payload. Only meaningful when `op == FilterOp::Expr`;
    /// must be `None` for every other operator.
    #[serde(default)]
    pub expr: Option<SqlExpr>,
}

impl ScanFilter {
    /// The stored fields `filters` read, each once. A dotted path names its
    /// top-level field as well as the path, so a row that keeps only these
    /// fields still answers the filters.
    pub fn referenced_fields(filters: &[ScanFilter]) -> Vec<String> {
        let mut fields = Vec::new();
        for filter in filters {
            filter.collect_fields(&mut fields);
        }
        fields
    }

    fn collect_fields(&self, fields: &mut Vec<String>) {
        let mut add = |name: &str| {
            if !name.is_empty() && !fields.iter().any(|f| f == name) {
                fields.push(name.to_owned());
            }
        };
        add(&self.field);
        // A column comparison names its right-hand column in `value`.
        if matches!(
            self.op,
            FilterOp::GtColumn
                | FilterOp::GteColumn
                | FilterOp::LtColumn
                | FilterOp::LteColumn
                | FilterOp::EqColumn
                | FilterOp::NeColumn
        ) && let nodedb_types::Value::String(column) = &self.value
        {
            add(column);
            if let Some((top, _)) = column.split_once('.') {
                add(top);
            }
        }
        if let Some((top, _)) = self.field.split_once('.') {
            add(top);
        }
        if let Some(expr) = &self.expr {
            for column in crate::expr_parse::referenced_columns(expr) {
                add(&column);
            }
        }
        for group in &self.clauses {
            for clause in group {
                clause.collect_fields(fields);
            }
        }
    }
}

impl zerompk::ToMessagePack for ScanFilter {
    fn write<W: zerompk::Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        writer.write_array_len(5)?;
        self.field.write(writer)?;
        writer.write_string(self.op.as_str())?;
        self.value.write(writer)?;
        self.clauses.write(writer)?;
        self.expr.write(writer)
    }
}

impl<'a> zerompk::FromMessagePack<'a> for ScanFilter {
    fn read<R: zerompk::Read<'a>>(reader: &mut R) -> zerompk::Result<Self> {
        reader.check_array_len(5)?;
        let field = String::read(reader)?;
        let op = FilterOp::parse(&reader.read_string()?)?;
        let value = nodedb_types::Value::read(reader)?;
        let clauses = Vec::<Vec<ScanFilter>>::read(reader)?;
        let expr = Option::<SqlExpr>::read(reader)?;
        Ok(Self {
            field,
            op,
            value,
            clauses,
            expr,
        })
    }
}

#[cfg(test)]
#[path = "types_tests.rs"]
mod tests;
