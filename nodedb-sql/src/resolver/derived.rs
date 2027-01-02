// SPDX-License-Identifier: Apache-2.0

//! Output-column inference for derived, LATERAL, and CTE relations.

use std::collections::HashSet;

use sqlparser::ast::{self, Expr, SelectItem, SelectItemQualifiedWildcardKind, SetExpr};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::{normalize_ident, normalize_object_name_checked};
use crate::planner::compare_type::{OperandType, PgType, function_arg_type};
use crate::planner::cte::join_constraint;
use crate::resolver::ColumnScope;
use crate::resolver::columns::{ResolvedTable, TableScope};
use crate::resolver::row_keys::row_keys;
use crate::resolver::star::scope_star;
use crate::temporal::TemporalScope;
use crate::types::{CollectionInfo, ColumnInfo, EngineType, SqlCatalog, SqlDataType, SqlPlan};
use nodedb_types::columnar::{FloatWidth, IntWidth};

/// The relation a subquery alias exposes.
///
/// A synthesized relation carries `EngineType::DocumentSchemaless`: it is a
/// MessagePack row stream, and the CTE lowering depends on that. Openness
/// rides on `CollectionInfo::open_schema`, not on the engine.
///
/// `plan` is the subquery's own plan. The search cells (`distance`,
/// `_surrogate`) are read from it, never re-derived from the AST: the planner
/// is the only layer that decides whether an operator form routes to a search.
/// A correlated LATERAL subquery cannot be planned at scope time and carries
/// no plan: it routes no search cells either (the lateral planner handles its
/// shapes directly).
pub fn infer_subquery_relation(
    catalog: &dyn SqlCatalog,
    alias: &str,
    query: &ast::Query,
    plan: Option<&SqlPlan>,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Result<CollectionInfo> {
    infer_subquery_relation_and_star(catalog, alias, query, plan, functions, temporal)
        .map(|(info, _)| info)
}

/// The relation a subquery alias exposes, as [`infer_subquery_relation`]
/// gives it, and the columns a star over the alias lists.
///
/// The star lists the body's SELECT-list columns, which is what the body's
/// rows return. The search cells resolve by name and are not in that list.
pub fn infer_subquery_relation_and_star(
    catalog: &dyn SqlCatalog,
    alias: &str,
    query: &ast::Query,
    plan: Option<&SqlPlan>,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Result<(CollectionInfo, Vec<ColumnInfo>)> {
    infer_subquery_output(catalog, alias, query, plan, functions, temporal)
        .map(|(info, output)| (info, output.columns))
}

/// The relation a subquery alias exposes, as [`infer_subquery_relation`]
/// gives it, and the columns its body returns with the origin of each.
pub(crate) fn infer_subquery_output(
    catalog: &dyn SqlCatalog,
    alias: &str,
    query: &ast::Query,
    plan: Option<&SqlPlan>,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Result<(CollectionInfo, BodyOutput)> {
    let (mut projected, reach) = infer_projection(catalog, query, functions, temporal)?;
    let open_schema = reach.is_open();
    for column in &mut projected {
        column.info.is_primary_key = false;
    }
    let listed = || projected.iter().filter(|c| !c.name_only);
    let output = BodyOutput {
        columns: listed().map(|c| c.info.clone()).collect(),
        origins: listed().map(|c| c.origin.clone()).collect(),
        open: open_schema,
        mixed: reach == StarFields::Mixed,
    };
    // `USING (k)` makes one `k` of the two, so the name is not ambiguous. The
    // star keeps both cells, as the body's rows do.
    let mut columns: Vec<ColumnInfo> = projected
        .into_iter()
        .filter(|c| !c.using_copy)
        .map(|c| c.info)
        .collect();
    // A search-shaped plan answers with the source columns plus two synthetic
    // cells: `distance` (Float64) and `_surrogate`, the internal row id
    // resolved to the user primary key. Neither is a declared column of a
    // closed-schema source, so derived-relation inference must declare them:
    // without it `s.distance` and `s._surrogate` resolve against no relation
    // and are refused with 42703, while the same projection over an
    // open-schema source runs.
    if plan.is_some_and(SqlPlan::carries_search_cells) {
        if !columns.iter().any(|c| c.name == "distance") {
            columns.push(synthetic_column("distance"));
        }
        if !columns.iter().any(|c| c.name == "_surrogate") {
            columns.push(synthetic_column("_surrogate"));
        }
    }
    let info = CollectionInfo {
        name: alias.to_string(),
        engine: EngineType::DocumentSchemaless,
        columns,
        primary_key: Some("id".into()),
        has_auto_tier: false,
        indexes: Vec::new(),
        // A materialized subquery/CTE relation has already validated any
        // `FOR VALID_TIME` / `AS OF VALID TIME` clause against its real base
        // collections when planning `plan`.
        bitemporal: plan.is_some()
            && !matches!(temporal.valid_time, crate::temporal::ValidTime::Any),
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema,
        text_indexes: None,
        vector_indexes: None,
    };
    Ok((info, output))
}

/// `star` renamed by the column alias list `names`, as
/// [`rename_output_columns`] renames the relation's columns.
pub fn rename_star_columns(star: Vec<ColumnInfo>, names: &[String]) -> Vec<ColumnInfo> {
    if names.is_empty() {
        return star;
    }
    names
        .iter()
        .enumerate()
        .map(|(index, name)| match star.get(index) {
            Some(column) => ColumnInfo {
                name: name.clone(),
                ..column.clone()
            },
            None => synthetic_column(name),
        })
        .chain(star.iter().skip(names.len()).cloned())
        .collect()
}

/// A relation whose output shape is not inferable, named `alias`.
///
/// Any column name resolves against it. The recursive arm of a `WITH
/// RECURSIVE` names the working table while planning its own body, so that
/// arm's shape is not known yet.
pub fn open_subquery_relation(alias: &str) -> CollectionInfo {
    CollectionInfo {
        name: alias.to_string(),
        engine: EngineType::DocumentSchemaless,
        columns: Vec::new(),
        primary_key: Some("id".into()),
        has_auto_tier: false,
        indexes: Vec::new(),
        bitemporal: false,
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema: true,
        text_indexes: None,
        vector_indexes: None,
    }
}

/// Refuse positional aliases when the execution catalog cannot materialize them.
pub(crate) fn check_materialized_column_aliases(
    catalog: &dyn SqlCatalog,
    name: &str,
    count: usize,
) -> Result<()> {
    if count > 0 && !catalog.supports_materialized_relation_column_aliases() {
        return Err(SqlError::Unsupported {
            detail: format!(
                "relation '{name}' uses a positional column alias list unsupported by this executor. Name columns in the body SELECT instead"
            ),
        });
    }
    Ok(())
}

/// Rename an inferred relation's columns to an alias column list.
///
/// `WITH c(a, b) AS (...)` and `FROM (...) AS t(a, b)` name the output
/// positionally. The declared names replace the inferred ones; a type the
/// inferred column carried survives at the same position. A list shorter than
/// the output renames the first columns, and the others keep their names.
pub fn rename_output_columns(mut info: CollectionInfo, names: &[String]) -> CollectionInfo {
    if names.is_empty() {
        return info;
    }
    let inferred = std::mem::take(&mut info.columns);
    info.columns = names
        .iter()
        .enumerate()
        .map(|(index, name)| match inferred.get(index) {
            Some(column) => ColumnInfo {
                name: name.clone(),
                ..column.clone()
            },
            None => synthetic_column(name),
        })
        .chain(inferred.iter().skip(names.len()).cloned())
        .collect();
    info
}

/// One column a query projects.
struct ProjectedColumn {
    info: ColumnInfo,
    /// Whether a star lists it as the right side's copy of a `USING` column.
    using_copy: bool,
    /// Whether it only makes a `USING` name resolve. A star over an open
    /// schema reads it from the rows and does not list it.
    name_only: bool,
    origin: ColumnOrigin,
}

/// The fields a query's rows can hold that its columns do not list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StarFields {
    None,
    /// The undeclared fields of one relation.
    OneRelation,
    /// The undeclared fields of two or more relations. No catalog tells which
    /// of them holds a field.
    Mixed,
}

impl StarFields {
    fn is_open(self) -> bool {
        self != Self::None
    }
}

/// What puts a column in a SELECT list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ColumnOrigin {
    /// An entry of its own.
    Entry,
    /// A star over the relation that a join's merged rows key by `qualifier`.
    /// The rows of the relation hold the column under `key`.
    Star { qualifier: String, key: String },
}

/// The columns the body of a CTE or a derived table returns, in order.
#[derive(Debug, Clone)]
pub(crate) struct BodyOutput {
    pub columns: Vec<ColumnInfo>,
    /// The origin of each column, parallel to `columns`.
    pub origins: Vec<ColumnOrigin>,
    /// Whether the body's rows can hold more columns than `columns` lists.
    pub open: bool,
    /// Whether those further columns come from two or more relations.
    pub mixed: bool,
}

impl ProjectedColumn {
    fn named(info: ColumnInfo) -> Self {
        Self {
            info,
            using_copy: false,
            name_only: false,
            origin: ColumnOrigin::Entry,
        }
    }

    /// The columns a star over `table` lists.
    fn starred(star: Vec<ColumnInfo>, table: &ResolvedTable) -> Vec<Self> {
        let keys = row_keys(star.iter().map(|column| column.name.as_str()));
        star.into_iter()
            .zip(keys)
            .map(|(info, key)| Self {
                origin: ColumnOrigin::Star {
                    qualifier: table.ref_name().to_owned(),
                    key,
                },
                ..Self::named(info)
            })
            .collect()
    }
}

/// The columns each right side of a `JOIN ... USING` shares with the relations
/// before it, by the name the right side is referenced by.
fn using_columns(from: &[ast::TableWithJoins]) -> Result<Vec<(String, String)>> {
    let mut shared = Vec::new();
    for join in from.iter().flat_map(|twj| &twj.joins) {
        let (Some(ast::JoinConstraint::Using(columns)), Some(right)) = (
            join_constraint(&join.join_operator),
            factor_reference_name(&join.relation),
        ) else {
            continue;
        };
        for column in columns {
            shared.push((right.clone(), normalize_object_name_checked(column)?));
        }
    }
    Ok(shared)
}

/// The columns a query projects, and whether a name outside them resolves
/// against it.
fn infer_projection(
    catalog: &dyn SqlCatalog,
    query: &ast::Query,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Result<(Vec<ProjectedColumn>, StarFields)> {
    let Some(with) = &query.with else {
        return infer_body(catalog, &query.body, functions, temporal);
    };
    if with.cte_tables.is_empty() {
        return infer_body(catalog, &query.body, functions, temporal);
    }
    if with.recursive {
        let Some(cte) = with.cte_tables.first() else {
            return infer_body(catalog, &query.body, functions, temporal);
        };
        let name = crate::reserved::check_ast_identifier(&cte.alias.name)?;
        let cte_catalog = crate::planner::select::CteCatalog::open(catalog, &name);
        return infer_body(&cte_catalog, &query.body, functions, temporal);
    }
    let mut relations = Vec::with_capacity(with.cte_tables.len());
    let mut stars = Vec::with_capacity(with.cte_tables.len());
    let mut mixed = Vec::new();
    for cte in &with.cte_tables {
        let name = crate::reserved::check_ast_identifier(&cte.alias.name)?;
        let declared: Vec<String> = cte
            .alias
            .columns
            .iter()
            .map(|column| crate::reserved::check_ast_identifier(&column.name))
            .collect::<Result<_>>()?;
        let earlier = crate::planner::select::CteCatalog {
            inner: catalog,
            relations: relations.clone(),
            stars: stars.clone(),
            mixed: mixed.clone(),
        };
        let (info, output) =
            infer_subquery_output(&earlier, &name, &cte.query, None, functions, temporal)?;
        if output.mixed {
            mixed.push(name.clone());
        }
        stars.push((name.clone(), rename_star_columns(output.columns, &declared)));
        relations.push((name, rename_output_columns(info, &declared)));
    }
    let cte_catalog = crate::planner::select::CteCatalog {
        inner: catalog,
        relations,
        stars,
        mixed,
    };
    infer_body(&cte_catalog, &query.body, functions, temporal)
}

/// The columns `body` returns, in order, with the types the plan knows.
/// `None` when the list is open or not readable from the text.
pub(crate) fn listed_columns(
    catalog: &dyn SqlCatalog,
    body: &SetExpr,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Option<Vec<ColumnInfo>> {
    match infer_body(catalog, body, functions, temporal) {
        Ok((columns, StarFields::None)) => Some(columns.into_iter().map(|c| c.info).collect()),
        Ok((_, StarFields::OneRelation | StarFields::Mixed)) | Err(_) => None,
    }
}

fn infer_body(
    catalog: &dyn SqlCatalog,
    body: &SetExpr,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Result<(Vec<ProjectedColumn>, StarFields)> {
    match body {
        SetExpr::Select(select) => infer_select_projection(catalog, select, functions, temporal),
        SetExpr::Query(query) => infer_projection(catalog, query, functions, temporal),
        // A set operation takes its output names from the left arm.
        SetExpr::SetOperation { left, .. } => infer_body(catalog, left, functions, temporal),
        // A row constructor, a `TABLE` command, and a DML body carry no
        // projection list to read names from.
        SetExpr::Values(_)
        | SetExpr::Table(_)
        | SetExpr::Insert(_)
        | SetExpr::Update(_)
        | SetExpr::Delete(_)
        | SetExpr::Merge(_) => Ok((Vec::new(), StarFields::OneRelation)),
    }
}

fn infer_select_projection(
    catalog: &dyn SqlCatalog,
    select: &ast::Select,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Result<(Vec<ProjectedColumn>, StarFields)> {
    let plain =
        crate::planner::lateral::plain::with_plain_laterals(select, catalog, functions, temporal);
    let select = plain.as_ref();
    let scope = TableScope::resolve_from(catalog, functions, temporal, &select.from)?;
    let mut columns = Vec::new();
    // The relations a star reads undeclared fields of, by reference name.
    let mut open: HashSet<String> = HashSet::new();
    let mut mixed = false;
    let mut reads_fields_of = |table: &ResolvedTable| {
        if table.info.open_schema {
            open.insert(table.ref_name().to_string());
            mixed |= scope.is_mixed(table);
        }
    };
    let mut reads_an_unknown_relation = false;

    for item in &select.projection {
        match item {
            SelectItem::Wildcard(_) => {
                let shared = using_columns(&select.from)?;
                for table in scope.tables_in_order() {
                    let star = scope_star(catalog, &scope, table);
                    columns.extend(ProjectedColumn::starred(star, table).into_iter().map(
                        |column| {
                            let using_copy = shared.iter().any(|(right, name)| {
                                right == table.ref_name() && *name == column.info.name
                            });
                            ProjectedColumn {
                                using_copy,
                                ..column
                            }
                        },
                    ));
                    reads_fields_of(table);
                }
                columns.extend(
                    shared
                        .iter()
                        .filter(|(_, name)| !columns.iter().any(|c| c.info.name == *name))
                        .map(|(_, name)| ProjectedColumn {
                            name_only: true,
                            ..ProjectedColumn::named(synthetic_column(name))
                        })
                        .collect::<Vec<_>>(),
                );
            }
            SelectItem::QualifiedWildcard(kind, _) => {
                let table_ref = match kind {
                    SelectItemQualifiedWildcardKind::ObjectName(name) => {
                        normalize_object_name_checked(name)?
                    }
                    // `STRUCT<...>('x').*` expands a value, not a relation, so
                    // the names it yields are not readable from the FROM clause.
                    SelectItemQualifiedWildcardKind::Expr(_) => {
                        reads_an_unknown_relation = true;
                        continue;
                    }
                };
                match scope.table_by_ref(&table_ref) {
                    Some(table) => {
                        let star = scope_star(catalog, &scope, table);
                        columns.extend(ProjectedColumn::starred(star, table));
                        reads_fields_of(table);
                    }
                    // The qualifier names a relation of an enclosing query.
                    None => reads_an_unknown_relation = true,
                }
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                columns.push(ProjectedColumn::named(inferred_column(
                    &scope,
                    expr,
                    &normalize_ident(alias),
                )));
            }
            SelectItem::UnnamedExpr(expr) => {
                columns.push(ProjectedColumn::named(unnamed_column(&scope, expr)));
            }
            SelectItem::ExprWithAliases { aliases, .. } => {
                return Err(SqlError::Unsupported {
                    detail: format!(
                        "multi-alias projection ('AS' with {} names) is not supported; \
                         give the expression a single alias",
                        aliases.len()
                    ),
                });
            }
        }
    }

    let fields = if mixed || open.len() > 1 {
        StarFields::Mixed
    } else if reads_an_unknown_relation || !open.is_empty() {
        StarFields::OneRelation
    } else {
        StarFields::None
    };
    Ok((columns, fields))
}

/// The column an unaliased projection item exposes.
///
/// A bare or two-part column reference keeps the source column's declared
/// name and type. Any other expression takes its rendered form as its name
/// and its plan-time expression type when known.
fn unnamed_column(scope: &TableScope, expr: &Expr) -> ColumnInfo {
    let name = match expr {
        Expr::Identifier(ident) => normalize_ident(ident),
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => normalize_ident(&parts[1]),
        _ => crate::planner::select::helpers::unaliased_item_name(expr),
    };
    inferred_column(scope, expr, &name)
}

/// The column `expr` exposes under `name`, keeping its declared column type
/// when `expr` names a column of `scope` and otherwise its plan-time
/// expression type.
fn inferred_column(scope: &TableScope, expr: &Expr, name: &str) -> ColumnInfo {
    let named = match expr {
        Expr::Identifier(ident) => Some((None, normalize_ident(ident))),
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            Some((Some(normalize_ident(&parts[0])), normalize_ident(&parts[1])))
        }
        _ => None,
    };
    if let Some((qualifier, col_name)) = named {
        return match scope.declared_column(qualifier.as_deref(), &col_name) {
            Some(column) => ColumnInfo {
                name: name.to_string(),
                ..column.clone()
            },
            None => synthetic_column(name),
        };
    }
    let col_scope = ColumnScope::Relations(scope);
    let Ok(converted) = crate::resolver::expr::convert_expr(expr, &col_scope) else {
        return synthetic_column(name);
    };
    match function_arg_type(&converted, &col_scope) {
        OperandType::Typed(pg) => column_from_pg_type(name, pg),
        OperandType::Untyped | OperandType::Unknown => synthetic_column(name),
    }
}

/// A derived column carrying the `SqlDataType` and width corresponding to `pg`.
pub(crate) fn column_from_pg_type(name: &str, pg: PgType) -> ColumnInfo {
    let (data_type, int_width, float_width, raw_type) = match pg.name {
        "smallint" => (SqlDataType::Int64, Some(IntWidth::I16), None, None),
        "integer" => (SqlDataType::Int64, Some(IntWidth::I32), None, None),
        "bigint" => (SqlDataType::Int64, Some(IntWidth::I64), None, None),
        "real" => (SqlDataType::Float64, None, Some(FloatWidth::F32), None),
        "double precision" => (SqlDataType::Float64, None, Some(FloatWidth::F64), None),
        "numeric" => (SqlDataType::Decimal(None), None, None, None),
        "text" => (SqlDataType::String, None, None, None),
        "boolean" => (SqlDataType::Bool, None, None, None),
        "timestamp without time zone" => (SqlDataType::Timestamp, None, None, None),
        "timestamp with time zone" => (SqlDataType::Timestamptz, None, None, None),
        "uuid" => (SqlDataType::Uuid, None, None, None),
        "bytea" => (SqlDataType::Bytes, None, None, None),
        "jsonb" => (SqlDataType::Json, None, None, None),
        "geometry" => (SqlDataType::Geometry, None, None, None),
        "interval" => (SqlDataType::Duration, None, None, None),
        "anyarray" => (SqlDataType::Json, None, None, Some("ARRAY".to_string())),
        _ => return synthetic_column(name),
    };
    ColumnInfo {
        name: name.to_string(),
        data_type,
        nullable: true,
        is_primary_key: false,
        default: None,
        raw_type,
        int_width,
        float_width,
    }
}

/// A column that resolves by name and declares no type.
fn synthetic_column(name: &str) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        data_type: SqlDataType::Unknown,
        nullable: true,
        is_primary_key: false,
        default: None,
        raw_type: None,
        int_width: None,
        float_width: None,
    }
}

/// The names the relations of a FROM clause are referenced by: each table's
/// alias, else its name, and each derived table's alias.
pub fn from_relation_names(from: &[ast::TableWithJoins]) -> Vec<String> {
    from.iter()
        .flat_map(|twj| std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)))
        .filter_map(factor_reference_name)
        .collect()
}

/// The name a FROM-clause relation is referenced by: a table's alias, else
/// its name, or a derived table's alias. `None` for any other factor.
pub fn factor_reference_name(factor: &ast::TableFactor) -> Option<String> {
    match factor {
        ast::TableFactor::Table { name, alias, .. } => match alias {
            Some(alias) => Some(normalize_ident(&alias.name)),
            None => normalize_object_name_checked(name).ok(),
        },
        ast::TableFactor::Derived {
            alias: Some(alias), ..
        } => Some(normalize_ident(&alias.name)),
        _ => None,
    }
}

/// The refusal for a derived table without `LATERAL` that refers to
/// another relation of the same FROM clause.
///
/// The body is planned on its own, so such a reference fails to resolve.
/// PostgreSQL refuses it and points to `LATERAL`, and so does this. Any
/// other error passes through unchanged.
pub fn refuse_correlated_derived(
    err: SqlError,
    factor: &ast::TableFactor,
    from_names: &[String],
) -> SqlError {
    let ast::TableFactor::Derived { lateral: false, .. } = factor else {
        return err;
    };
    match err {
        SqlError::UnknownTable { name } if from_names.contains(&name) => SqlError::Unsupported {
            detail: format!(
                "invalid reference to FROM-clause entry for table \"{name}\": a subquery \
                     in FROM cannot refer to other relations of the same query level; write \
                     JOIN LATERAL (SELECT ...) to correlate it"
            ),
        },
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::SqlCatalogError;
    use nodedb_types::DatabaseId;
    use sqlparser::ast::Statement;

    struct TestCatalog;

    fn strict(name: &str, columns: &[&str]) -> CollectionInfo {
        CollectionInfo {
            name: name.into(),
            engine: EngineType::DocumentStrict,
            columns: columns
                .iter()
                .map(|c| ColumnInfo {
                    name: (*c).into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                    is_primary_key: false,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                })
                .collect(),
            primary_key: Some("a".into()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(EngineType::DocumentStrict),
            text_indexes: None,
            vector_indexes: None,
        }
    }

    impl SqlCatalog for TestCatalog {
        fn get_collection(
            &self,
            _database_id: DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            Ok(match name {
                "src" => Some(strict("src", &["a", "b"])),
                "labels" => {
                    let mut info = strict("labels", &["id"]);
                    info.columns.push(ColumnInfo {
                        name: "g".into(),
                        data_type: SqlDataType::String,
                        nullable: false,
                        is_primary_key: false,
                        default: None,
                        raw_type: None,
                        int_width: None,
                        float_width: None,
                    });
                    Some(info)
                }
                "loose" => {
                    let mut info = strict("loose", &["x"]);
                    info.engine = EngineType::DocumentSchemaless;
                    info.open_schema = true;
                    Some(info)
                }
                _ => None,
            })
        }
    }

    fn parse_query(sql: &str) -> ast::Query {
        let stmts = crate::parser::statement::parse_sql(sql).expect("parse failed");
        match &stmts[0] {
            Statement::Query(query) => (**query).clone(),
            other => panic!("expected a query, got {other:?}"),
        }
    }

    fn infer(sql: &str) -> CollectionInfo {
        let query = parse_query(sql);
        let functions = crate::functions::registry::FunctionRegistry::new();
        let plan = crate::planner::select::plan_query(
            &query,
            &TestCatalog,
            &functions,
            TemporalScope::default(),
        )
        .expect("plan failed");
        infer_subquery_relation(
            &TestCatalog,
            "t",
            &query,
            Some(&plan),
            &functions,
            TemporalScope::default(),
        )
        .expect("inference failed")
    }

    #[test]
    fn bare_identifier_keeps_the_declared_type() {
        let info = infer("SELECT a FROM src");
        assert_eq!(info.columns.len(), 1);
        assert_eq!(info.columns[0].name, "a");
        assert_eq!(info.columns[0].data_type, SqlDataType::Int64);
        assert!(!info.open_schema);
    }

    #[test]
    fn qualified_identifier_exposes_the_unqualified_name() {
        let info = infer("SELECT i.b FROM src AS i");
        assert_eq!(info.columns.len(), 1);
        assert_eq!(info.columns[0].name, "b");
    }

    #[test]
    fn alias_names_the_output_column_and_keeps_its_expression_type() {
        let info = infer("SELECT a + 1 AS total, a AS k, a % 2 AS parity FROM src");
        assert_eq!(info.columns[0].name, "total");
        assert_eq!(info.columns[0].data_type, SqlDataType::Int64);
        assert_eq!(info.columns[1].name, "k");
        assert_eq!(info.columns[1].data_type, SqlDataType::Int64);
        assert_eq!(info.columns[2].name, "parity");
        assert_eq!(info.columns[2].data_type, SqlDataType::Int64);

        let plan = |sql: &str| {
            crate::planner::select::plan_query(
                &parse_query(sql),
                &TestCatalog,
                &crate::functions::registry::FunctionRegistry::new(),
                TemporalScope::default(),
            )
        };
        for bad in [
            "SELECT * FROM (SELECT a % 2 AS k FROM src) q JOIN labels r ON q.k = r.g",
            "SELECT * FROM (SELECT a AS k FROM src) q JOIN labels r ON q.k = r.g",
            "WITH q AS (SELECT a % 2 AS k FROM src) SELECT * FROM q JOIN labels r ON q.k = r.g",
        ] {
            assert!(
                matches!(plan(bad), Err(SqlError::UndefinedOperator { .. })),
                "expected 42883 for `{bad}`, got {:?}",
                plan(bad)
            );
        }
    }

    #[test]
    fn star_over_a_closed_source_stays_closed() {
        let info = infer("SELECT * FROM src");
        let names: Vec<&str> = info.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, vec!["a", "b"]);
        assert!(!info.open_schema);
    }

    /// A `USING` column has one name over both sides, so the derived relation
    /// resolves it. A column both sides declare without `USING` stays
    /// ambiguous.
    #[test]
    fn a_star_over_a_using_join_resolves_the_shared_column_once() {
        let info = infer("SELECT * FROM src x JOIN src y USING (a)");
        let names: Vec<&str> = info.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, vec!["a", "b", "b"]);

        let plan = |sql: &str| {
            crate::planner::select::plan_query(
                &parse_query(sql),
                &TestCatalog,
                &crate::functions::registry::FunctionRegistry::new(),
                TemporalScope::default(),
            )
        };
        plan("SELECT a FROM (SELECT * FROM src x JOIN src y USING (a)) d").expect("one a");
        plan("WITH d AS (SELECT * FROM src x JOIN src y USING (a)) SELECT a FROM d")
            .expect("one a in a CTE");
        assert!(matches!(
            plan("SELECT b FROM (SELECT * FROM src x JOIN src y USING (a)) d"),
            Err(SqlError::AmbiguousColumn { .. })
        ));
    }

    #[test]
    fn star_over_an_open_source_stays_open() {
        let info = infer("SELECT * FROM loose");
        assert!(info.open_schema);
    }

    #[test]
    fn set_operation_takes_the_left_arm_shape() {
        let info = infer("SELECT a FROM src UNION ALL SELECT b FROM src");
        assert_eq!(info.columns.len(), 1);
        assert_eq!(info.columns[0].name, "a");
    }

    #[test]
    fn alias_column_list_renames_positionally() {
        let info = rename_output_columns(infer("SELECT a, b FROM src"), &["p".into(), "q".into()]);
        let names: Vec<&str> = info.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, vec!["p", "q"]);
        assert_eq!(info.columns[0].data_type, SqlDataType::Int64);
    }

    #[test]
    fn a_short_alias_column_list_keeps_the_other_columns() {
        let info = rename_output_columns(infer("SELECT a, b FROM src"), &["p".into()]);
        let names: Vec<&str> = info.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, vec!["p", "b"]);
    }

    #[test]
    fn vector_search_projection_declares_the_synthetic_distance_column() {
        // `SEARCH c USING VECTOR(...)` preprocesses to `ORDER BY
        // vector_distance(...)`; the response layer appends a `distance`
        // cell, so the derived relation must name it even when the source
        // schema is closed.
        let info = infer("SELECT * FROM src ORDER BY vector_distance(b, ARRAY[0.1, 0.2]) LIMIT 2");
        let names: Vec<&str> = info.columns.iter().map(|c| c.name.as_str()).collect();
        assert!(names.contains(&"distance"), "columns: {names:?}");
    }

    #[test]
    fn plain_ordered_projection_has_no_distance_column() {
        let info = infer("SELECT * FROM src ORDER BY b LIMIT 2");
        let names: Vec<&str> = info.columns.iter().map(|c| c.name.as_str()).collect();
        assert!(!names.contains(&"distance"), "columns: {names:?}");
    }

    /// Every function that routes an ORDER BY to a vector search produces a
    /// `distance` cell, so every one of them must declare it.
    #[test]
    fn every_vector_search_function_declares_the_distance_column() {
        for call in [
            "vector_distance(b, ARRAY[0.1])",
            "vector_cosine_distance(b, ARRAY[0.1])",
            "vector_neg_inner_product(b, ARRAY[0.1])",
        ] {
            let info = infer(&format!("SELECT * FROM src ORDER BY {call} LIMIT 2"));
            let names: Vec<&str> = info.columns.iter().map(|c| c.name.as_str()).collect();
            assert!(names.contains(&"distance"), "{call}: columns {names:?}");
        }
    }
}
