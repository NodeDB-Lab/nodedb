// SPDX-License-Identifier: BUSL-1.1

//! Point a consumer's references at the keys a source's rows carry.
//!
//! A source plan can carry an output column under a key other than its
//! name: a computed entry beside a star writes under an internal key, and a
//! renamed LATERAL inner column reads its source column. A plan that reads
//! the source by output name reads that key instead. A projected column
//! keeps its output name as its alias, so the response shows the name.

use nodedb_sql::types::{
    AggregateExpr, Filter, FilterExpr, Projection, SortKey, SqlExpr, WindowSpec,
};

use super::rekey::RowKeys;

/// The relation a renamer's references name.
pub(super) enum Source<'a> {
    /// The single input of a post-processor. Every reference reads it.
    Only,
    /// A relation in a row of several, named by this qualifier. An
    /// unqualified reference reads it too.
    Named(&'a str),
}

/// Renames references to one source's output names.
pub(super) struct Renamer<'a> {
    pub source: Source<'a>,
    pub keys: &'a RowKeys,
}

impl Renamer<'_> {
    /// The key `name`, read under `table`, carries in the source's rows.
    fn key(&self, table: Option<&str>, name: &str) -> Option<&str> {
        let reads_source = match (&self.source, table) {
            (Source::Only, _) | (Source::Named(_), None) => true,
            (Source::Named(source), Some(table)) => *source == table,
        };
        if !reads_source {
            return None;
        }
        self.keys
            .iter()
            .find(|(output, _)| output == name)
            .map(|(_, key)| key.as_str())
    }

    /// `field`, a possibly qualified column name, read under its key.
    pub(super) fn field(&self, field: &mut String) {
        let (table, name) = match field.rsplit_once('.') {
            Some((table, name)) => (Some(table), name),
            None => (None, field.as_str()),
        };
        let renamed = self.key(table, name).map(|key| match table {
            Some(table) => format!("{table}.{key}"),
            None => key.to_string(),
        });
        if let Some(renamed) = renamed {
            *field = renamed;
        }
    }

    pub(super) fn expr(&self, expr: &mut SqlExpr) {
        match expr {
            SqlExpr::Column { table, name } => {
                if let Some(key) = self.key(table.as_deref(), name) {
                    *name = key.to_string();
                }
            }
            SqlExpr::BinaryOp { left, right, .. }
            | SqlExpr::QuantifiedCompare { left, right, .. } => {
                self.expr(left);
                self.expr(right);
            }
            SqlExpr::UnaryOp { expr, .. }
            | SqlExpr::Cast { expr, .. }
            | SqlExpr::IsNull { expr, .. } => self.expr(expr),
            SqlExpr::Function { args, .. } | SqlExpr::ArrayLiteral(args) => {
                args.iter_mut().for_each(|arg| self.expr(arg));
            }
            SqlExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                if let Some(operand) = operand {
                    self.expr(operand);
                }
                for (when, then) in when_then.iter_mut() {
                    self.expr(when);
                    self.expr(then);
                }
                if let Some(else_expr) = else_expr {
                    self.expr(else_expr);
                }
            }
            SqlExpr::InList { expr, list, .. } => {
                self.expr(expr);
                list.iter_mut().for_each(|item| self.expr(item));
            }
            SqlExpr::Between {
                expr, low, high, ..
            } => {
                self.expr(expr);
                self.expr(low);
                self.expr(high);
            }
            SqlExpr::Like { expr, pattern, .. } => {
                self.expr(expr);
                self.expr(pattern);
            }
            // A subquery reads its own relations.
            SqlExpr::Subquery(_) | SqlExpr::Literal(_) | SqlExpr::Wildcard => {}
        }
    }

    pub(super) fn filters(&self, filters: &mut [Filter]) {
        filters.iter_mut().for_each(|filter| self.filter(filter));
    }

    fn filter(&self, filter: &mut Filter) {
        match &mut filter.expr {
            FilterExpr::Comparison { field, .. }
            | FilterExpr::InList { field, .. }
            | FilterExpr::Between { field, .. }
            | FilterExpr::IsNull { field }
            | FilterExpr::IsNotNull { field } => self.field(field),
            FilterExpr::And(filters) | FilterExpr::Or(filters) => self.filters(filters),
            FilterExpr::Not(filter) => self.filter(filter),
            FilterExpr::Expr(expr) => self.expr(expr),
        }
    }

    /// Each projected source column reads its key and keeps its output name
    /// as its alias.
    pub(super) fn projection(&self, projection: &mut [Projection]) {
        for item in projection.iter_mut() {
            match item {
                Projection::Column(qualified) => {
                    let (table, name) = match qualified.rsplit_once('.') {
                        Some((table, name)) => (Some(table.to_string()), name.to_string()),
                        None => (None, qualified.clone()),
                    };
                    if let Some(key) = self.key(table.as_deref(), &name) {
                        *item = Projection::Computed {
                            expr: SqlExpr::Column {
                                table,
                                name: key.to_string(),
                            },
                            alias: name,
                        };
                    }
                }
                Projection::Computed { expr, .. } | Projection::CpComputed { expr, .. } => {
                    self.expr(expr);
                }
                Projection::Star | Projection::QualifiedStar(_) => {}
            }
        }
    }

    pub(super) fn sort_keys(&self, keys: &mut [SortKey]) {
        keys.iter_mut().for_each(|key| self.expr(&mut key.expr));
    }

    pub(super) fn windows(&self, windows: &mut [WindowSpec]) {
        for spec in windows.iter_mut() {
            spec.args.iter_mut().for_each(|arg| self.expr(arg));
            spec.partition_by.iter_mut().for_each(|key| self.expr(key));
            self.sort_keys(&mut spec.order_by);
        }
    }

    pub(super) fn aggregates(&self, aggregates: &mut [AggregateExpr]) {
        for aggregate in aggregates.iter_mut() {
            aggregate.args.iter_mut().for_each(|arg| self.expr(arg));
        }
    }

    /// Each grouped source column reads its key. A key the SELECT list
    /// gives no alias keeps its output name as its alias.
    pub(super) fn group_by(&self, group_by: &mut [SqlExpr], aliases: &mut Vec<Option<String>>) {
        aliases.resize(group_by.len(), None);
        for (key, alias) in group_by.iter_mut().zip(aliases.iter_mut()) {
            if let SqlExpr::Column { table, name } = key
                && let Some(row_key) = self.key(table.as_deref(), name)
            {
                if alias.is_none() {
                    *alias = Some(name.clone());
                }
                *name = row_key.to_string();
            } else {
                self.expr(key);
            }
        }
    }

    pub(super) fn join_keys(&self, on: &mut [(String, String)]) {
        for (left, right) in on.iter_mut() {
            self.field(left);
            self.field(right);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_sql::types::{CompareOp, SqlValue};

    fn keys() -> RowKeys {
        vec![("a".to_string(), "\u{0}0:a".to_string())]
    }

    #[test]
    fn a_projected_column_reads_the_key_under_its_name() {
        let keys = keys();
        let renamer = Renamer {
            source: Source::Only,
            keys: &keys,
        };
        let mut projection = vec![
            Projection::Column("s.a".into()),
            Projection::Column("b".into()),
        ];
        renamer.projection(&mut projection);
        assert!(matches!(
            &projection[0],
            Projection::Computed { expr: SqlExpr::Column { name, .. }, alias }
                if name == "\u{0}0:a" && alias == "a"
        ));
        assert!(matches!(&projection[1], Projection::Column(name) if name == "b"));
    }

    #[test]
    fn a_named_source_renames_only_its_own_references() {
        let keys = keys();
        let renamer = Renamer {
            source: Source::Named("s"),
            keys: &keys,
        };
        let mut filters = vec![
            Filter {
                expr: FilterExpr::Comparison {
                    field: "s.a".into(),
                    op: CompareOp::Gt,
                    value: SqlValue::Int(1),
                },
            },
            Filter {
                expr: FilterExpr::IsNull {
                    field: "t.a".into(),
                },
            },
        ];
        renamer.filters(&mut filters);
        assert!(matches!(
            &filters[0].expr,
            FilterExpr::Comparison { field, .. } if field == "s.\u{0}0:a"
        ));
        assert!(matches!(&filters[1].expr, FilterExpr::IsNull { field } if field == "t.a"));
    }
}
