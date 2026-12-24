// SPDX-License-Identifier: Apache-2.0

//! The anchor arm of a collection-backed `WITH RECURSIVE`, and the columns
//! the CTE exposes.

use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::normalize_ident;
use crate::planner::ast_helpers::{single_table_qualifiers, strip_single_table_qualifiers};
use crate::planner::select::{
    convert_projection, convert_where_to_filters, helpers, plan_nested_arm,
};
use crate::resolver::columns::{ResolvedTable, TableScope};
use crate::resolver::derived::{
    infer_subquery_relation_and_star, rename_output_columns, rename_star_columns,
};
use crate::resolver::star::relation_star;
use crate::temporal::TemporalScope;
use crate::types::*;

use super::recursive_clauses::{Arm, refuse, refuse_subqueries, refuse_unread_clauses};
use super::recursive_scan::branch_query;

/// One output column: its name and the expression that computes it.
#[derive(Debug, Clone)]
pub(super) struct OutputColumn {
    pub name: String,
    pub expr: SqlExpr,
}

/// The rows an arm returns.
#[derive(Debug, Clone)]
pub(super) enum ArmOutput {
    /// The collection's rows as stored: the arm's SELECT list is one star
    /// over the collection.
    WholeRows,
    /// The SELECT list, one entry per output column.
    Columns(Vec<OutputColumn>),
}

/// The planning inputs both arms share.
#[derive(Clone, Copy)]
pub(super) struct ArmContext<'a> {
    pub cte_name: &'a str,
    pub declared_columns: &'a [String],
    pub catalog: &'a dyn SqlCatalog,
    pub functions: &'a FunctionRegistry,
    pub temporal: TemporalScope,
}

/// The planned anchor arm.
pub(super) struct Anchor {
    /// The one collection the recursion reads.
    pub table: ResolvedTable,
    pub filters: Vec<Filter>,
    pub output: ArmOutput,
    /// The relation the CTE name resolves to in the recursive arm, and the
    /// columns a star over it lists.
    pub relation: (CollectionInfo, Vec<ColumnInfo>),
}

/// Plan the anchor arm.
///
/// `step_reads_whole_rows` says whether the recursive arm's SELECT list is
/// one star over its collection.
pub(super) fn plan_anchor(
    ctx: ArmContext<'_>,
    select: &ast::Select,
    step_reads_whole_rows: bool,
) -> Result<Anchor> {
    let arm = Arm::Anchor;
    refuse_unread_clauses(select, arm, ctx.functions)?;
    refuse_subqueries(select, arm)?;
    let single_factor = matches!(
        select.from.as_slice(),
        [from] if from.joins.is_empty()
            && matches!(from.relation, ast::TableFactor::Table { args: None, .. })
    );
    if !single_factor {
        return Err(refuse(
            arm,
            "a FROM clause other than one collection",
            "Read one collection and join the others in the query that reads the definition",
        ));
    }

    // The ordinary planner checks the arm: names, engine rules, and whether
    // a predicate routes to an index search.
    let query = branch_query(select);
    let plan = plan_nested_arm(&query, ctx.catalog, ctx.functions, ctx.temporal)?;
    refuse_unscannable(&plan)?;

    let scope = TableScope::resolve_from(ctx.catalog, ctx.functions, ctx.temporal, &select.from)?;
    let table = scope
        .single_table()
        .cloned()
        .ok_or_else(|| refuse(arm, "an unresolved FROM clause", "Name one collection"))?;
    refuse_unscannable_engine(&table)?;

    let bare = strip_single_table_qualifiers(select, &single_table_qualifiers(&table))?;
    let filters = match &bare.selection {
        Some(predicate) => convert_where_to_filters(predicate, &scope)?,
        None => Vec::new(),
    };

    let whole_rows = step_reads_whole_rows
        && ctx.declared_columns.is_empty()
        && matches!(bare.projection.as_slice(), [ast::SelectItem::Wildcard(_)]);
    let output = if whole_rows {
        refuse_star_options(&bare.projection, arm)?;
        ArmOutput::WholeRows
    } else {
        let columns = arm_columns(ctx, &bare.projection, &scope, arm)?;
        ArmOutput::Columns(name_columns(ctx, columns)?)
    };

    let (info, star) = infer_subquery_relation_and_star(
        ctx.catalog,
        ctx.cte_name,
        &query,
        Some(&plan),
        ctx.functions,
        ctx.temporal,
    )?;
    let relation = match &output {
        ArmOutput::WholeRows => (info, star),
        ArmOutput::Columns(columns) => {
            let names: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
            // Every column has a name here, so no other name resolves.
            let closed = CollectionInfo {
                open_schema: false,
                ..rename_output_columns(info, &names)
            };
            (closed, rename_star_columns(star, &names))
        }
    };
    Ok(Anchor {
        table,
        filters,
        output,
        relation,
    })
}

/// The columns of an arm's SELECT list, converted against `scope`.
///
/// A star lists the relation's columns. A relation with an open schema has
/// no fixed list, so a star over it is refused.
pub(super) fn arm_columns(
    ctx: ArmContext<'_>,
    items: &[ast::SelectItem],
    scope: &TableScope,
    arm: Arm,
) -> Result<Vec<OutputColumn>> {
    refuse_star_options(items, arm)?;
    let mut columns = Vec::new();
    for item in items {
        let star = match item {
            ast::SelectItem::UnnamedExpr(expr) => {
                columns.push(output_column(expr, unnamed_output(expr), scope)?);
                continue;
            }
            ast::SelectItem::ExprWithAlias { expr, alias } => {
                columns.push(output_column(expr, normalize_ident(alias), scope)?);
                continue;
            }
            ast::SelectItem::ExprWithAliases { .. } => {
                return Err(refuse(
                    arm,
                    &format!("the multi-alias item '{item}'"),
                    "Give the expression one alias",
                ));
            }
            ast::SelectItem::Wildcard(_) => scope.single_table(),
            ast::SelectItem::QualifiedWildcard(
                ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                _,
            ) => {
                let name = crate::parser::normalize::normalize_object_name_checked(name)?;
                match scope.table_by_ref(&name) {
                    Some(table) => Some(table),
                    None => return Err(SqlError::UnknownTable { name }),
                }
            }
            ast::SelectItem::QualifiedWildcard(
                ast::SelectItemQualifiedWildcardKind::Expr(_),
                _,
            ) => None,
        };
        let Some(table) = star else {
            return Err(refuse(
                arm,
                &format!("the star '{item}' over more than one relation"),
                "List the columns, or qualify the star with one relation",
            ));
        };
        if table.info.open_schema {
            return Err(refuse(
                arm,
                &format!(
                    "the star '{item}' over '{}', which has no fixed column list,",
                    table.ref_name()
                ),
                "List the columns in both arms",
            ));
        }
        let qualifier = scope.qualified_column_qualifier(table.ref_name());
        let joined = scope.single_table().is_none();
        for column in relation_star(ctx.catalog, table) {
            columns.push(OutputColumn {
                expr: SqlExpr::Column {
                    table: qualifier.clone().filter(|_| joined),
                    name: column.name.clone(),
                },
                name: column.name,
            });
        }
    }
    Ok(columns)
}

/// `expr` converted as the output column `name`.
fn output_column(expr: &ast::Expr, name: String, scope: &TableScope) -> Result<OutputColumn> {
    // An aliased item converts to its expression whatever its shape.
    let item = ast::SelectItem::ExprWithAlias {
        expr: expr.clone(),
        alias: ast::Ident::with_quote('"', name.clone()),
    };
    match convert_projection(std::slice::from_ref(&item), scope)?.pop() {
        Some(Projection::Computed { expr, .. }) => Ok(OutputColumn { name, expr }),
        _ => Err(SqlError::FeatureNotSupported {
            detail: format!(
                "'{expr}' in the SELECT list of a WITH RECURSIVE arm is not supported. \
                 Compute it in the query that reads the definition"
            ),
        }),
    }
}

/// The output name of an unaliased item.
fn unnamed_output(expr: &ast::Expr) -> String {
    match expr {
        ast::Expr::Identifier(ident) => normalize_ident(ident),
        ast::Expr::CompoundIdentifier(parts) => parts
            .last()
            .map(normalize_ident)
            .unwrap_or_else(|| helpers::unaliased_item_name(expr)),
        _ => helpers::unaliased_item_name(expr),
    }
}

/// The anchor's columns under the names the CTE declares.
///
/// A row is keyed by column name, so two columns of one name are refused.
fn name_columns(ctx: ArmContext<'_>, mut columns: Vec<OutputColumn>) -> Result<Vec<OutputColumn>> {
    if !ctx.declared_columns.is_empty() {
        if columns.len() != ctx.declared_columns.len() {
            return Err(SqlError::RecursiveColumnMismatch {
                cte_name: ctx.cte_name.to_owned(),
                anchor_cols: columns.len(),
                declared_cols: ctx.declared_columns.len(),
            });
        }
        for (column, declared) in columns.iter_mut().zip(ctx.declared_columns) {
            column.name.clone_from(declared);
        }
    }
    let mut seen = std::collections::HashSet::new();
    for column in &columns {
        if !seen.insert(column.name.as_str()) {
            return Err(SqlError::DuplicateRecursiveColumn {
                cte_name: ctx.cte_name.to_owned(),
                column: column.name.clone(),
            });
        }
    }
    Ok(columns)
}

/// Refuse `* EXCLUDE (...)`, `* RENAME ...` and the other star options.
pub(super) fn refuse_star_options(items: &[ast::SelectItem], arm: Arm) -> Result<()> {
    let plain = ast::WildcardAdditionalOptions::default();
    for item in items {
        if let ast::SelectItem::Wildcard(options) | ast::SelectItem::QualifiedWildcard(_, options) =
            item
            && *options != plain
        {
            return Err(refuse(
                arm,
                &format!("the star option in '{item}'"),
                "List the columns",
            ));
        }
    }
    Ok(())
}

/// Refuse an anchor that does not read its collection row by row.
///
/// The recursion scans the collection once and evaluates the anchor's WHERE
/// over each row. An index search returns rows that no per-row predicate
/// selects.
fn refuse_unscannable(plan: &SqlPlan) -> Result<()> {
    let scannable = match plan {
        SqlPlan::Scan { .. }
        | SqlPlan::PointGet { .. }
        | SqlPlan::DocumentIndexLookup(_)
        | SqlPlan::RangeScan(_) => true,
        SqlPlan::TimeseriesScan(scan) => {
            scan.output.is_empty() && scan.aggregates.is_empty() && scan.group_by.is_empty()
        }
        _ => false,
    };
    if scannable {
        return Ok(());
    }
    Err(refuse(
        Arm::Anchor,
        "an index search or a computed relation",
        "Read one collection with a row filter, and search in the query that reads the definition",
    ))
}

/// Refuse a relation the recursion cannot scan by name.
fn refuse_unscannable_engine(table: &ResolvedTable) -> Result<()> {
    match table.info.engine {
        EngineType::DocumentSchemaless
        | EngineType::DocumentStrict
        | EngineType::KeyValue
        | EngineType::Columnar
        | EngineType::Timeseries
        | EngineType::Spatial => Ok(()),
        EngineType::Array
        | EngineType::ContinuousAggregate
        | EngineType::StreamingMaterializedView => Err(refuse(
            Arm::Anchor,
            &format!("the array or view '{}'", table.name),
            "Copy its rows to a collection and read that",
        )),
    }
}
