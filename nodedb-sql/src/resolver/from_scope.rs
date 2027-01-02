// SPDX-License-Identifier: Apache-2.0

//! FROM-clause resolution and `JOIN ... USING` column checks for [`TableScope`],
//! split out of `columns.rs`.

use nodedb_types::DatabaseId;

use super::columns::{ResolvedTable, TableScope};
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::table_name_from_factor;
use crate::temporal::TemporalScope;
use crate::types::SqlCatalog;

impl TableScope {
    /// Reject a `USING (column)` key that `right_ref`'s relation or every
    /// other relation lacks, or that either side declares more than once.
    pub fn check_using_column(&self, right_ref: Option<&str>, column: &str) -> Result<()> {
        let col = column;
        let right_key = right_ref.map(str::to_lowercase);
        let right = right_key.as_deref().and_then(|key| self.tables.get(key));
        let carriers: Vec<(&str, &ResolvedTable)> = self
            .order
            .iter()
            .filter(|key| !self.qualified_only.contains(*key))
            .filter_map(|key| {
                let table = &self.tables[key];
                self.column_exists(table, col)
                    .then_some((key.as_str(), table))
            })
            .collect();
        let has_both = match (right, right_key.as_deref()) {
            (Some(right), Some(key)) => {
                if Self::is_ambiguous_in_table(right, col)
                    || carriers
                        .iter()
                        .any(|(k, t)| *k != key && Self::is_ambiguous_in_table(t, col))
                {
                    return Err(SqlError::AmbiguousColumn {
                        column: col.to_string(),
                    });
                }
                self.column_exists(right, col) && carriers.iter().any(|(k, _)| *k != key)
            }
            _ => {
                if carriers
                    .iter()
                    .any(|(_, t)| Self::is_ambiguous_in_table(t, col))
                {
                    return Err(SqlError::AmbiguousColumn {
                        column: col.to_string(),
                    });
                }
                carriers.len() >= 2
            }
        };
        if has_both {
            Ok(())
        } else {
            Err(SqlError::UnknownColumn {
                table: right_key.unwrap_or_else(|| "<unknown>".into()),
                column: col.to_string(),
            })
        }
    }

    /// Resolve tables from a FROM clause.
    ///
    /// A derived-subquery factor is planned here so its relation carries the
    /// search cells its plan produces; the planner context (`functions`,
    /// `temporal`) is required for that and for no other arm.
    pub fn resolve_from(
        catalog: &dyn SqlCatalog,
        functions: &FunctionRegistry,
        temporal: TemporalScope,
        from: &[sqlparser::ast::TableWithJoins],
    ) -> Result<Self> {
        let mut scope = Self::new();
        let from_names = crate::resolver::derived::from_relation_names(from);
        for twj in from {
            scope.resolve_table_with_joins(catalog, functions, temporal, twj, &from_names)?;
        }
        Ok(scope)
    }

    fn resolve_table_with_joins(
        &mut self,
        catalog: &dyn SqlCatalog,
        functions: &FunctionRegistry,
        temporal: TemporalScope,
        twj: &sqlparser::ast::TableWithJoins,
        from_names: &[String],
    ) -> Result<()> {
        let chain_start = self.order.len();
        self.resolve_table_factor(catalog, functions, temporal, &twj.relation)
            .map_err(|e| {
                crate::resolver::derived::refuse_correlated_derived(e, &twj.relation, from_names)
            })?;
        for join in &twj.joins {
            let before_right = self.order.len();
            self.resolve_table_factor(catalog, functions, temporal, &join.relation)
                .map_err(|e| {
                    crate::resolver::derived::refuse_correlated_derived(
                        e,
                        &join.relation,
                        from_names,
                    )
                })?;
            let left_keys = self.order[chain_start..before_right].to_vec();
            let right_keys = self.order[before_right..].to_vec();
            self.record_using_from_join(&left_keys, &right_keys, &join.join_operator)?;
        }
        Ok(())
    }

    fn resolve_table_factor(
        &mut self,
        catalog: &dyn SqlCatalog,
        functions: &FunctionRegistry,
        temporal: TemporalScope,
        factor: &sqlparser::ast::TableFactor,
    ) -> Result<()> {
        // ARRAY_*(...) table-valued function: synthesize a ResolvedTable
        // from the columns the call's rows carry so equi-join keys against
        // the TVF's output rows resolve.
        if let Some(resolved) =
            crate::resolver::array_tvf::resolve_array_tvf(catalog, factor, temporal)?
        {
            self.add(resolved)?;
            return Ok(());
        }
        if let sqlparser::ast::TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } = factor
        {
            if alias.is_some() {
                return Err(SqlError::FeatureNotSupported {
                    detail: "table alias on a parenthesised join is not supported".into(),
                });
            }
            self.resolve_table_with_joins(catalog, functions, temporal, table_with_joins, &[])?;
            return Ok(());
        }
        // Derived subquery, LATERAL or not: register the alias as the relation
        // its projection list exposes — a column reference on the alias
        // resolves without a catalog lookup. A non-LATERAL subquery is planned
        // so its relation carries the search cells the plan produces; a
        // correlated LATERAL one cannot be planned at scope time, and the
        // lateral planner routes its shapes without those cells.
        if let sqlparser::ast::TableFactor::Derived {
            lateral,
            subquery,
            alias,
            ..
        } = factor
        {
            let Some(alias) = alias else {
                return Err(SqlError::Unsupported {
                    detail: "subquery in FROM must have an alias".into(),
                });
            };
            let alias_str = crate::reserved::check_ast_identifier(&alias.name)?;
            if !*lateral {
                crate::resolver::derived::check_materialized_column_aliases(
                    catalog,
                    &alias_str,
                    alias.columns.len(),
                )?;
            }
            let declared: Vec<String> = alias
                .columns
                .iter()
                .map(|column| crate::reserved::check_ast_identifier(&column.name))
                .collect::<Result<_>>()?;
            let plan = if *lateral {
                None
            } else {
                Some(crate::planner::select::plan_query(
                    subquery, catalog, functions, temporal,
                )?)
            };
            let (info, output) = crate::resolver::derived::infer_subquery_output(
                catalog,
                &alias_str,
                subquery,
                plan.as_ref(),
                functions,
                temporal,
            )?;
            self.add_derived(
                ResolvedTable {
                    name: alias_str.clone(),
                    alias: Some(alias_str),
                    info: crate::resolver::derived::rename_output_columns(info, &declared),
                },
                crate::resolver::derived::rename_star_columns(output.columns, &declared),
                output.mixed,
            )?;
            return Ok(());
        }
        if let sqlparser::ast::TableFactor::Table {
            name,
            args: Some(_),
            ..
        } = factor
        {
            return Err(SqlError::FeatureNotSupported {
                detail: format!("table-valued function '{name}' is not supported"),
            });
        }
        if let sqlparser::ast::TableFactor::Table {
            name,
            alias: Some(alias),
            ..
        } = factor
            && !alias.columns.is_empty()
        {
            return Err(SqlError::FeatureNotSupported {
                detail: format!(
                    "a column alias list on table '{name}' is not supported; rename the columns \
                     in a subquery: (SELECT col AS new_name FROM {name}) AS {}",
                    alias.name
                ),
            });
        }
        if let Some((name, alias)) = table_name_from_factor(factor)? {
            let info = catalog
                .resolve_relation(DatabaseId::DEFAULT, &name)?
                .ok_or_else(|| SqlError::UnknownTable { name: name.clone() })?;
            let mixed = catalog.statement_relation_mixes_open(&name);
            let table = ResolvedTable { name, alias, info };
            let key = table.ref_name().to_string();
            self.add(table)?;
            if mixed {
                self.mark_mixed(&key);
            }
            return Ok(());
        }
        match factor {
            sqlparser::ast::TableFactor::UNNEST { .. } => Err(SqlError::FeatureNotSupported {
                detail: "UNNEST in FROM is not supported".into(),
            }),
            _ => Err(SqlError::FeatureNotSupported {
                detail: "this FROM clause construct is not supported".into(),
            }),
        }
    }
}
