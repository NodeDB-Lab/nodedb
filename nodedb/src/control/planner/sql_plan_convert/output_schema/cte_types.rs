// SPDX-License-Identifier: BUSL-1.1

//! Column types of the relations a `WITH` clause or a derived table names.
//!
//! The outer query of a CTE plan reads each definition by its name, and the
//! stored catalog holds no relation under that name. [`CteTypesCatalog`]
//! answers for those names with the columns the definition body's own output
//! schema announces, and passes every other name to the stored catalog. A
//! column read through a CTE or a derived table then carries the type its
//! body gives it, exactly as a plain `SELECT` of the body does.

use std::borrow::Cow;
use std::collections::HashSet;

use nodedb_query::expr::is_relation_row_key;
use nodedb_sql::SqlError;
use nodedb_sql::catalog::{ArrayCatalogView, SqlCatalog, SqlCatalogError};
use nodedb_sql::types::query::EngineType;
use nodedb_sql::types::{CollectionInfo, ColumnInfo, Projection, SqlExpr, SqlPlan};
use nodedb_sql::types_expr::SqlDataType;
use nodedb_types::columnar::{FloatWidth, IntWidth};

use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::star_layout::StarReach;
use crate::control::server::response_shape::types::DdlColType;

use super::build::build_output_schema;

/// A borrowed catalog of any type, held as a sized value.
///
/// Schema derivation recurses through nested CTE plans. Each level reads its
/// catalog as `&dyn SqlCatalog`, so the recursion instantiates a finite set
/// of generic functions. Schema derivation reads relations and arrays, so
/// those lookups are passed through.
pub(super) struct CatalogRef<'a, C: ?Sized>(pub(super) &'a C);

impl<C: SqlCatalog + ?Sized> SqlCatalog for CatalogRef<'_, C> {
    fn get_collection(
        &self,
        database_id: nodedb_types::DatabaseId,
        name: &str,
    ) -> Result<Option<CollectionInfo>, SqlCatalogError> {
        self.0.get_collection(database_id, name)
    }

    fn resolve_relation(
        &self,
        database_id: nodedb_types::DatabaseId,
        name: &str,
    ) -> Result<Option<CollectionInfo>, SqlCatalogError> {
        self.0.resolve_relation(database_id, name)
    }

    fn lookup_array(&self, name: &str) -> Option<ArrayCatalogView> {
        self.0.lookup_array(name)
    }

    fn is_describing(&self) -> bool {
        self.0.is_describing()
    }

    fn crs_context(&self) -> nodedb_crs::CrsContext<'_> {
        self.0.crs_context()
    }

    fn session_context(&self) -> nodedb_sql::SessionEvalContext {
        self.0.session_context()
    }

    fn mark_session_dependent(&self) {
        self.0.mark_session_dependent();
    }
}

/// A catalog that answers for each CTE definition name first.
///
/// A definition name shadows a stored collection of the same name, as it
/// does in SQL. Every other name goes to the stored catalog.
pub(super) struct CteTypesCatalog<'a> {
    inner: &'a dyn SqlCatalog,
    relations: Vec<(String, CollectionInfo)>,
    /// Each definition's body output schema, by definition name.
    bodies: Vec<(String, OutputSchema)>,
    /// Each definition's body as it runs, by definition name.
    plans: Vec<(String, SqlPlan)>,
}

impl<'a> CteTypesCatalog<'a> {
    /// Types each definition from its body's output schema, in order.
    ///
    /// A definition reads the definitions before it, so a later `WITH` entry
    /// that selects from an earlier one carries its types too. A catalog
    /// lookup error is returned.
    pub(super) fn build(
        inner: &'a dyn SqlCatalog,
        definitions: &[(String, SqlPlan)],
        database_id: nodedb_types::DatabaseId,
    ) -> Result<Self, SqlError> {
        let mut overlay = Self {
            inner,
            relations: Vec::with_capacity(definitions.len()),
            bodies: Vec::with_capacity(definitions.len()),
            plans: Vec::with_capacity(definitions.len()),
        };
        for (name, body) in definitions {
            let schema =
                build_output_schema(std::slice::from_ref(body), &overlay, database_id, None)?;
            let schema = overlay.read_through(body, schema);
            let (plan, schema) = match bare_side_star(body, &schema) {
                Some((plan, schema)) => (plan, schema),
                None => (body.clone(), schema),
            };
            overlay.plans.push((name.clone(), plan));
            overlay
                .relations
                .push((name.clone(), relation_from_schema(name, &schema)));
            overlay.bodies.push((name.clone(), schema));
        }
        Ok(overlay)
    }

    /// `schema`, the schema of `plan`, with each column reading the key the
    /// rows carry.
    ///
    /// A plan that reads a definition body unchanged runs as that body, so
    /// its rows are the body's rows. A body column can be announced under its
    /// display name but carried under another lookup key: a join body
    /// carries `o.id` under the qualified `o.id` and announces it as `id`.
    /// Each column that names a body column by display name reads that body
    /// column's lookup key. Any other plan returns `schema` unchanged.
    pub(super) fn read_through(&self, plan: &SqlPlan, mut schema: OutputSchema) -> OutputSchema {
        // A star-only read of a definition returns the body's rows, so it
        // returns the body's columns in the body's order and keys. A body
        // column and a computed one can share a name, which the definition's
        // relation keeps only once.
        if let SqlPlan::Scan {
            collection,
            projection,
            ..
        } = plan
            && !projection.is_empty()
            && projection
                .iter()
                .all(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
            && let Some((_, body)) = self.bodies.iter().find(|(name, _)| name == collection)
        {
            return OutputSchema {
                declared_key: schema.declared_key,
                ..body.clone()
            };
        }
        // A star over a closed definition emits only the columns the body
        // announced, never unlisted fields of the underlying table.
        if schema.is_star
            && let Some(collection) = single_scan_collection(plan)
            && let Some((_, body)) = self.bodies.iter().find(|(name, _)| name == collection)
            && body_is_closed(body)
        {
            if !schema.star.expanded && schema.star.spans.len() == 1 {
                let span = schema.star.spans[0].columns.clone();
                let count = body.columns.len();
                schema
                    .columns
                    .splice(span.clone(), body.columns.iter().cloned());
                schema.star.spans[0].columns = span.start..(span.start + count);
                schema.star.spans[0].reach = StarReach::Sides(Vec::new());
                schema.star.spans[0].sides.clear();
                schema.star.expanded = true;
            } else if schema.star.expanded {
                for span in &mut schema.star.spans {
                    if span.reach == StarReach::WholeRow {
                        span.reach = StarReach::Sides(Vec::new());
                    }
                }
            }
        }
        let Some((name, _)) = self.plans.iter().find(|(name, body)| {
            nodedb_sql::planner::cte::reads_cte_body_unchanged(plan, name, body)
        }) else {
            return schema;
        };
        let Some((_, body)) = self.bodies.iter().find(|(of, _)| of == name) else {
            return schema;
        };
        for column in &mut schema.columns {
            let bare = column
                .lookup_key
                .rsplit('.')
                .next()
                .unwrap_or(column.lookup_key.as_str());
            if let Some(source) = body.columns.iter().find(|c| c.display_name == bare) {
                column.lookup_key = source.lookup_key.clone();
            }
        }
        schema
    }
}

/// The definitions of a `WITH` or derived table as they run, by name. A body
/// that selects a star of one join side runs with the side's columns under
/// their bare names, the names the outer query reads.
pub(in crate::control::planner::sql_plan_convert) fn runnable_definitions(
    catalog: &dyn SqlCatalog,
    definitions: &[(String, SqlPlan)],
    database_id: nodedb_types::DatabaseId,
) -> Result<Vec<(String, SqlPlan)>, SqlError> {
    Ok(CteTypesCatalog::build(catalog, definitions, database_id)?.plans)
}

/// `branch` of a set operation as it runs, and the schema of its rows.
///
/// The operation pairs its branches by position, and rows of a schemaless
/// source by name. A star of one join side therefore emits its bare column
/// names here, as it does in a derived table.
pub(in crate::control::planner::sql_plan_convert) fn runnable_branch<'p>(
    catalog: &dyn SqlCatalog,
    branch: &'p SqlPlan,
    database_id: nodedb_types::DatabaseId,
) -> Result<(Cow<'p, SqlPlan>, OutputSchema), SqlError> {
    let mut schema = build_output_schema(std::slice::from_ref(branch), catalog, database_id, None)?;
    if let Some(collection) = super::set_op_columns::star_source(branch)
        && let Some(info) = catalog.get_collection(database_id, collection)?
        && let Some((field, key)) = info.row_key_field().zip(info.primary_key.as_deref())
    {
        // A `*` over a KV collection reads the stored key bytes, which are
        // text. A branch that names the column reads the typed value, and
        // the operation compares the two.
        for column in &mut schema.columns {
            if column.lookup_key == field && column.display_name == key {
                column.lookup_key = key.to_string();
            }
        }
    }
    Ok(match bare_side_star(branch, &schema) {
        Some((plan, schema)) => (Cow::Owned(plan), schema),
        None => (Cow::Borrowed(branch), schema),
    })
}

/// `body` and its `schema` with the star of one join side read by bare
/// column names. `None` when `body` holds no such star.
///
/// A column named beside the star can share a star column's name. It keeps
/// its qualified row key, so the row holds both values. `None` when two named
/// columns share a name, or when such a column is computed.
fn bare_side_star(body: &SqlPlan, schema: &OutputSchema) -> Option<(SqlPlan, OutputSchema)> {
    let mut plan = nodedb_sql::planner::select::side_star_body(body)?;
    let mut schema = schema.clone();
    let [span] = schema.star.spans.as_slice() else {
        return None;
    };
    let star = span.columns.clone();
    let starred: HashSet<String> = schema.columns[star.clone()]
        .iter()
        .map(|column| column.display_name.clone())
        .collect();
    let mut named = HashSet::with_capacity(schema.columns.len());
    let mut beside = Vec::new();
    for (index, column) in schema.columns.iter_mut().enumerate() {
        if star.contains(&index) {
            column.lookup_key.clone_from(&column.display_name);
            continue;
        }
        if !named.insert(column.display_name.clone()) {
            return None;
        }
        beside.push(column.display_name.clone());
        // A computed entry under an internal key is written under that key,
        // which no star column shares. The value of a scalar subquery is read
        // from such a key, and its entry writes it under the output name.
        if column
            .lookup_key
            .starts_with(nodedb_query::expr::COMPUTED_KEY_MARK)
        {
            if renames_a_column(&mut plan, &column.display_name) {
                column.lookup_key.clone_from(&column.display_name);
            }
            continue;
        }
        column.lookup_key = if starred.contains(&column.display_name) {
            qualify_entry(&mut plan, &column.display_name)?
        } else {
            column.display_name.clone()
        };
    }
    // A star that lists the row's own fields leaves out the named entries.
    schema
        .star
        .computed_keys
        .extend(beside.into_iter().filter(|name| !starred.contains(name)));
    // A closed side lists every column, so its star reaches no other row key.
    let reach = if schema.star.expanded {
        StarReach::Sides(Vec::new())
    } else {
        StarReach::WholeRow
    };
    for span in &mut schema.star.spans {
        span.reach = reach.clone();
        span.sides.clear();
    }
    Some((plan, schema))
}

/// Whether `body`'s SELECT list reads a column and names it `name`.
fn renames_a_column(body: &mut SqlPlan, name: &str) -> bool {
    nodedb_sql::planner::select::side_star_entries(body)
        .iter()
        .any(|entry| {
            matches!(entry, Projection::Computed { expr: SqlExpr::Column { .. }, alias }
                if alias == name)
        })
}

/// Emit the entry of `body`'s SELECT list named `name` under its qualified
/// column, and return that key. `None` for an entry that is no such column.
fn qualify_entry(body: &mut SqlPlan, name: &str) -> Option<String> {
    let entry = nodedb_sql::planner::select::side_star_entries(body)
        .iter_mut()
        .find(|entry| match entry {
            Projection::Column(key) => key.rsplit('.').next() == Some(name),
            Projection::Computed { alias, .. } => alias == name,
            Projection::Star | Projection::QualifiedStar(_) | Projection::CpComputed { .. } => {
                false
            }
        })?;
    let key = match entry {
        Projection::Column(key) if key.contains('.') => return Some(key.clone()),
        Projection::Computed {
            expr:
                SqlExpr::Column {
                    table: Some(table),
                    name,
                },
            ..
        } => nodedb_sql::planner::qualified_name(Some(table), name),
        _ => return None,
    };
    *entry = Projection::Column(key.clone());
    Some(key)
}

impl SqlCatalog for CteTypesCatalog<'_> {
    fn get_collection(
        &self,
        database_id: nodedb_types::DatabaseId,
        name: &str,
    ) -> Result<Option<CollectionInfo>, SqlCatalogError> {
        if let Some((_, info)) = self.relations.iter().find(|(key, _)| key == name) {
            return Ok(Some(info.clone()));
        }
        self.inner.get_collection(database_id, name)
    }

    fn lookup_array(&self, name: &str) -> Option<ArrayCatalogView> {
        self.inner.lookup_array(name)
    }

    fn is_describing(&self) -> bool {
        self.inner.is_describing()
    }

    fn crs_context(&self) -> nodedb_crs::CrsContext<'_> {
        self.inner.crs_context()
    }

    fn session_context(&self) -> nodedb_sql::SessionEvalContext {
        self.inner.session_context()
    }

    fn mark_session_dependent(&self) {
        self.inner.mark_session_dependent();
    }
}

/// Whether `schema` names a fixed set of columns in order: either an explicit
/// SELECT list or an expanded star over closed relations.
fn body_is_closed(schema: &OutputSchema) -> bool {
    !schema.columns.is_empty() && (!schema.is_star || schema.star.expanded)
}

/// The single collection `plan` scans through any enclosing post-processor
/// tails, or `None` for any other plan shape.
fn single_scan_collection(mut plan: &SqlPlan) -> Option<&str> {
    while let SqlPlan::Subquery { input, .. } = plan {
        plan = input;
    }
    match plan {
        SqlPlan::Scan { collection, .. } => Some(collection.as_str()),
        _ => None,
    }
}

/// The relation one definition body exposes: one column per announced output
/// column, named as the body announces it.
///
/// A name the body announces twice keeps its first type. The relation
/// declares no key column, so a row read through it renders its identity
/// under the implicit `id`. A closed body with distinct output names closes
/// the relation (`open_schema: false`), so an outer star keeps the body's
/// column order and never pulls in unlisted fields. A body with an open star
/// or no announced columns stays open, so an outer star reads the rows.
fn relation_from_schema(name: &str, schema: &OutputSchema) -> CollectionInfo {
    let mut columns: Vec<ColumnInfo> = Vec::with_capacity(schema.columns.len());
    for column in &schema.columns {
        if columns.iter().any(|c| c.name == column.display_name) {
            continue;
        }
        columns.push(column_info(&column.display_name, column.ty));
    }
    let closed = body_is_closed(schema) && columns.len() == schema.columns.len();
    // A name that two columns share tells the type of the first alone. A read
    // of either names its row key, so each key gets the type of its column.
    let keyed = schema
        .columns
        .iter()
        .filter(|column| is_relation_row_key(&column.lookup_key))
        .map(|column| column_info(&column.lookup_key, column.ty));
    columns.extend(keyed);
    CollectionInfo {
        name: name.to_string(),
        engine: EngineType::DocumentSchemaless,
        columns,
        primary_key: None,
        has_auto_tier: false,
        indexes: Vec::new(),
        bitemporal: false,
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema: !closed,
        text_indexes: None,
        vector_indexes: None,
    }
}

/// A catalog column that maps back to `ty` on the wire.
///
/// Integer and float widths are recorded, so `Int4` and `Float4` stay
/// narrow. Schema derivation never announces `Varchar`, `Jsonb` or
/// `Float8Array`. Those three map to `String`, `Json` and `Vector`, which
/// announce `Text`, `Json` and `Float4Array`.
fn column_info(name: &str, ty: DdlColType) -> ColumnInfo {
    let (data_type, int_width, float_width) = match ty {
        DdlColType::Int8 => (SqlDataType::Int64, Some(IntWidth::I64), None),
        DdlColType::Int4 => (SqlDataType::Int64, Some(IntWidth::I32), None),
        DdlColType::Int2 => (SqlDataType::Int64, Some(IntWidth::I16), None),
        DdlColType::Float8 => (SqlDataType::Float64, None, Some(FloatWidth::F64)),
        DdlColType::Float4 => (SqlDataType::Float64, None, Some(FloatWidth::F32)),
        DdlColType::Text | DdlColType::Varchar => (SqlDataType::String, None, None),
        DdlColType::Bool => (SqlDataType::Bool, None, None),
        DdlColType::Bytea => (SqlDataType::Bytes, None, None),
        DdlColType::Json | DdlColType::Jsonb => (SqlDataType::Json, None, None),
        DdlColType::Timestamp => (SqlDataType::Timestamp, None, None),
        DdlColType::Timestamptz => (SqlDataType::Timestamptz, None, None),
        DdlColType::Numeric => (SqlDataType::Decimal(None), None, None),
        DdlColType::Uuid => (SqlDataType::Uuid, None, None),
        DdlColType::Float4Array | DdlColType::Float8Array => (SqlDataType::Vector(0), None, None),
    };
    ColumnInfo {
        name: name.to_string(),
        data_type,
        nullable: true,
        is_primary_key: false,
        default: None,
        raw_type: None,
        int_width,
        float_width,
    }
}

#[cfg(test)]
#[path = "cte_types_tests.rs"]
mod tests;
