// SPDX-License-Identifier: Apache-2.0

//! The columns a `*` in a SELECT list expands into, for positional keys.
//!
//! `ORDER BY 3` after a `*` counts the star's columns, as in PostgreSQL. A
//! star lists each relation of the FROM clause in FROM order, and each
//! relation's columns in the order its rows return them. A stored relation
//! lists its stored columns. A derived table or a CTE lists its body's
//! SELECT-list columns. This is the column list a star's response announces.
//!
//! Each column is named through its relation, as `t.a`. A bare `a` can
//! resolve to a SELECT alias of the same name. A qualified name always reads
//! the stored column. A read of one relation drops the qualifier after the
//! alias pass, since its rows key each field by bare name.
//!
//! A relation that accepts undeclared columns has no fixed column list, so
//! a position at or after its star names no known column.

use std::borrow::Cow;

use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::normalize_object_name_checked;
use crate::planner::select::has_aggregation;
use crate::reserved::check_ast_identifier;
use crate::resolver::columns::{ResolvedTable, TableScope};
use crate::resolver::derived::{infer_subquery_relation_and_star, rename_star_columns};
use crate::resolver::star::relation_star;
use crate::temporal::TemporalScope;
use crate::types::{ColumnInfo, SqlCatalog};

/// What one `*` of a SELECT list expands into.
pub(in crate::planner::select) enum StarExpansion {
    /// The star's columns, in output order, each as a column reference.
    Columns(Vec<ast::Expr>),
    /// The star reaches `relation`, which has no fixed column list.
    /// `fixed` holds the columns of the relations before it, which the
    /// star lists first.
    Open {
        fixed: Vec<ast::Expr>,
        relation: String,
    },
}

/// The FROM clause a SELECT list's stars expand over. The clause resolves
/// against the catalog on the first star a positional key reaches.
pub(in crate::planner::select) struct StarColumns<'a> {
    from: &'a [ast::TableWithJoins],
    catalog: &'a dyn SqlCatalog,
    functions: &'a FunctionRegistry,
    temporal: TemporalScope,
    scope: Option<TableScope>,
}

impl<'a> StarColumns<'a> {
    pub(in crate::planner::select) fn new(
        from: &'a [ast::TableWithJoins],
        catalog: &'a dyn SqlCatalog,
        functions: &'a FunctionRegistry,
        temporal: TemporalScope,
    ) -> Self {
        Self {
            from,
            catalog,
            functions,
            temporal,
            scope: None,
        }
    }

    /// The columns the star `item` expands into. An item that is not a star
    /// expands into no column.
    pub(in crate::planner::select) fn expand(
        &mut self,
        item: &ast::SelectItem,
    ) -> Result<StarExpansion> {
        let scope = match self.scope.take() {
            Some(scope) => scope,
            None => {
                TableScope::resolve_from(self.catalog, self.functions, self.temporal, self.from)?
            }
        };
        let expansion = self.expand_in(&scope, item);
        self.scope = Some(scope);
        expansion
    }

    /// Qualify a bare column reference with the relation that owns it, so a
    /// SELECT alias of the same name never shadows the stored column.
    ///
    /// Returns `None` when the FROM clause is empty or no relation uniquely
    /// owns the column.
    pub(in crate::planner::select) fn qualify_column(
        &mut self,
        ident: &ast::Ident,
    ) -> Result<Option<ast::Expr>> {
        if self.from.is_empty() {
            return Ok(None);
        }
        let scope = match self.scope.take() {
            Some(scope) => scope,
            None => {
                TableScope::resolve_from(self.catalog, self.functions, self.temporal, self.from)?
            }
        };
        let name = crate::parser::normalize::normalize_ident(ident);
        let qualified = if let Some(table) = scope.single_table() {
            if table.info.open_schema || scope.declared_column(None, &name).is_some() {
                Some(column_expr(table.ref_name(), &name))
            } else {
                None
            }
        } else {
            match scope.resolve_bare(&name) {
                Ok(crate::resolver::columns::BareColumn::Relation(table)) => {
                    Some(column_expr(table.ref_name(), &name))
                }
                Ok(
                    crate::resolver::columns::BareColumn::Output
                    | crate::resolver::columns::BareColumn::Outer,
                )
                | Err(_) => None,
            }
        };
        self.scope = Some(scope);
        Ok(qualified)
    }

    /// The columns the star `item` expands into over the relations of
    /// `scope`.
    fn expand_in(&self, scope: &TableScope, item: &ast::SelectItem) -> Result<StarExpansion> {
        let relations: Vec<&ResolvedTable> = match item {
            ast::SelectItem::Wildcard(_) => scope.tables_in_order().collect(),
            ast::SelectItem::QualifiedWildcard(kind, _) => {
                let name = match kind {
                    ast::SelectItemQualifiedWildcardKind::ObjectName(name) => {
                        normalize_object_name_checked(name)?
                    }
                    ast::SelectItemQualifiedWildcardKind::Expr(expr) => {
                        return Err(SqlError::Unsupported {
                            detail: format!("`{expr}.*` has no column list"),
                        });
                    }
                };
                let table = scope
                    .table_by_ref(&name)
                    .ok_or(SqlError::UnknownTable { name })?;
                vec![table]
            }
            ast::SelectItem::UnnamedExpr(_)
            | ast::SelectItem::ExprWithAlias { .. }
            | ast::SelectItem::ExprWithAliases { .. } => Vec::new(),
        };
        let mut columns = Vec::new();
        for table in relations {
            if table.info.open_schema {
                return Ok(StarExpansion::Open {
                    fixed: columns,
                    relation: table.ref_name().to_string(),
                });
            }
            let qualifier = table.ref_name();
            columns.extend(
                self.relation_columns(table)?
                    .iter()
                    .map(|column| column_expr(qualifier, &column.name)),
            );
        }
        Ok(StarExpansion::Columns(columns))
    }

    /// The columns a star over `table` lists. A derived table of this FROM
    /// clause lists its body's SELECT list, read from the body itself. Its
    /// resolved relation also holds the search cells a vector body resolves
    /// by name, which the body's rows do not list.
    fn relation_columns(&self, table: &ResolvedTable) -> Result<Vec<ColumnInfo>> {
        let factors = self.from.iter().flat_map(|twj| {
            std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation))
        });
        for factor in factors {
            let ast::TableFactor::Derived {
                subquery,
                alias: Some(alias),
                ..
            } = factor
            else {
                continue;
            };
            let name = check_ast_identifier(&alias.name)?;
            if name != table.ref_name() {
                continue;
            }
            let declared: Vec<String> = alias
                .columns
                .iter()
                .map(|column| check_ast_identifier(&column.name))
                .collect::<Result<_>>()?;
            let (_, star) = infer_subquery_relation_and_star(
                self.catalog,
                &name,
                subquery,
                None,
                self.functions,
                self.temporal,
            )?;
            return Ok(rename_star_columns(star, &declared));
        }
        Ok(relation_star(self.catalog, table))
    }
}

/// `select` with each star of a grouped SELECT list replaced by the columns
/// it lists. Borrowed unchanged when the SELECT groups no rows or holds no
/// star.
///
/// A group row carries its keys and aggregates, never a stored row, so a
/// star over it reads nothing. PostgreSQL lists the star's columns, and
/// each must be a GROUP BY key. A star over a relation with no fixed column
/// list is refused.
pub(in crate::planner::select) fn expand_grouped_stars<'s>(
    select: &'s ast::Select,
    functions: &FunctionRegistry,
    stars: &mut StarColumns<'_>,
) -> Result<Cow<'s, ast::Select>> {
    let is_star = |item: &ast::SelectItem| {
        matches!(
            item,
            ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..)
        )
    };
    if !select.projection.iter().any(is_star) || !has_aggregation(select, functions) {
        return Ok(Cow::Borrowed(select));
    }
    let mut projection = Vec::with_capacity(select.projection.len());
    for item in &select.projection {
        if !is_star(item) {
            projection.push(item.clone());
            continue;
        }
        match stars.expand(item)? {
            StarExpansion::Columns(columns) => {
                projection.extend(columns.into_iter().map(ast::SelectItem::UnnamedExpr));
            }
            StarExpansion::Open { relation, .. } => {
                return Err(SqlError::FeatureNotSupported {
                    detail: format!(
                        "a `*` over \"{relation}\" in a grouped SELECT has no fixed column \
                         list. Name the columns instead"
                    ),
                });
            }
        }
    }
    let mut expanded = select.clone();
    expanded.projection = projection;
    Ok(Cow::Owned(expanded))
}

/// A reference to the column `name` through `qualifier`. Both parts are
/// quoted, so each names its stored spelling.
fn column_expr(qualifier: &str, name: &str) -> ast::Expr {
    let quoted = |part: &str| ast::Ident::with_quote('"', part);
    ast::Expr::CompoundIdentifier(vec![quoted(qualifier), quoted(name)])
}
