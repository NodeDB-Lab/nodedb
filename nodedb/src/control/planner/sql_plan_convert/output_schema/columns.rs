// SPDX-License-Identifier: BUSL-1.1

//! Column-level derivation shared by every output-schema rule.
//!
//! One projection entry, one GROUP BY key, or one collection's declared column
//! list maps to [`OutputColumn`]s here. Bare columns carry their real catalog
//! type; computed expressions are typed conservatively via
//! [`output_schema_types`](crate::control::planner::sql_plan_convert::output_schema_types).
//! A wrong non-TEXT OID makes clients fail to parse the text value, so every
//! uncertain case falls back to `DdlColType::Text`, the safe default.

use std::collections::HashMap;

use nodedb_sql::SqlError;
use nodedb_sql::catalog::SqlCatalog;
use nodedb_sql::types::query::Projection;
use nodedb_sql::types_expr::SqlExpr;
use nodedb_types::columnar::schema::{TS_AUDIT_COLUMNS, is_reserved_bitemporal_column};

use crate::control::planner::computed_row_key::computed_display_name;
use crate::control::planner::sql_plan_convert::group_key_name::computed_group_key_name;
use crate::control::planner::sql_plan_convert::output_schema_types::{
    ColumnTypes, infer_computed_expr_type, infer_computed_expr_type_scoped,
};
use crate::control::server::response_shape::schema::{
    CpComputedColumn, OutputColumn, OutputSchema, sql_data_type_to_ddl_col_type_with_width,
};
use crate::control::server::response_shape::star_layout::{StarLayout, StarReach, StarSpan};
use crate::control::server::response_shape::types::DdlColType;

/// Maps one `Projection` entry to an `OutputColumn`, given a map of bare
/// column name -> resolved wire type for the collection in scope.
///
/// This is the authoritative derivation rule (see also [`schema_from_projection`]):
/// for a qualified `table.column` reference, `lookup_key` keeps the full
/// dot-joined form (the join executor prefixes every key with its source
/// collection name) while `display_name` is the last segment. For a bare
/// column both are identical.
///
/// `Projection::Star` / `Projection::QualifiedStar` have no single concrete
/// column and return `None`; the caller sets `is_star` instead.
pub(super) fn projection_to_column(
    p: &Projection,
    types: ColumnTypes<'_>,
    emits_computed_aliases: bool,
) -> Option<OutputColumn> {
    match p {
        Projection::Column(qname) => {
            let display_name = qname
                .rsplit('.')
                .next()
                .map(str::to_string)
                .unwrap_or_else(|| qname.clone());
            let ty = types.resolve_name(qname).unwrap_or(DdlColType::Text);
            Some(OutputColumn {
                display_name,
                lookup_key: qname.clone(),
                ty,
            })
        }
        Projection::Computed { expr, alias } => {
            // Scan paths that run `extract_computed_columns` emit aliased
            // columns under their `alias`; `PointGet` / `Join` / star-expanded
            // paths key by the underlying column.
            let lookup_key = if emits_computed_aliases {
                alias.clone()
            } else {
                match expr {
                    SqlExpr::Column {
                        table: Some(t),
                        name,
                    } => format!("{t}.{name}"),
                    SqlExpr::Column { table: None, name } => name.clone(),
                    _ => alias.clone(),
                }
            };
            // Beside a star the alias is an internal row key. The column
            // shows the alias inside it.
            Some(OutputColumn {
                display_name: computed_display_name(alias).to_string(),
                lookup_key,
                ty: infer_computed_expr_type_scoped(expr, types),
            })
        }
        // The Control Plane writes the evaluated value under the alias. A
        // bare sequence accessor yields a bigint; any wider expression is
        // typed like a computed entry.
        Projection::CpComputed { expr, alias } => {
            let ty = match expr {
                SqlExpr::Function { name, .. }
                    if nodedb_sql::functions::sequence_accessor::is_sequence_accessor(name) =>
                {
                    DdlColType::Int8
                }
                SqlExpr::Function { .. }
                | SqlExpr::Column { .. }
                | SqlExpr::Literal(_)
                | SqlExpr::BinaryOp { .. }
                | SqlExpr::UnaryOp { .. }
                | SqlExpr::Case { .. }
                | SqlExpr::Cast { .. }
                | SqlExpr::Subquery(_)
                | SqlExpr::Wildcard
                | SqlExpr::IsNull { .. }
                | SqlExpr::InList { .. }
                | SqlExpr::QuantifiedCompare { .. }
                | SqlExpr::Between { .. }
                | SqlExpr::Like { .. }
                | SqlExpr::ArrayLiteral(_) => infer_computed_expr_type_scoped(expr, types),
            };
            Some(OutputColumn {
                display_name: computed_display_name(alias).to_string(),
                lookup_key: alias.clone(),
                ty,
            })
        }
        Projection::Star | Projection::QualifiedStar(_) => None,
    }
}

/// The key column `collection` declares, or `None` when its rows key by the
/// implicit `id` or the auto-generated `_rowid`, or the catalog holds no such
/// collection.
///
/// A scan row's identity renders under this column when the row lacks it.
/// The lookup is the one [`column_types_for`] makes, against the catalog the
/// statement was just planned with. A catalog error is returned, never read as
/// "no declared key": that reading renders the identity under the wrong column.
pub(super) fn declared_key_for<C: SqlCatalog + ?Sized>(
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
    collection: &str,
) -> Result<Option<String>, SqlError> {
    let primary_key = catalog
        .get_collection(database_id, collection)?
        .and_then(|info| info.primary_key);
    Ok(nodedb_types::declared_key(primary_key.as_deref()).map(str::to_string))
}

/// Builds a `HashMap` of bare column name -> resolved wire type for
/// `collection`. An unknown collection yields an empty map, and callers then
/// type every column `DdlColType::Text`. A catalog error is returned.
pub(super) fn column_types_for<C: SqlCatalog + ?Sized>(
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
    collection: &str,
) -> Result<HashMap<String, DdlColType>, SqlError> {
    let Some(info) = catalog.get_collection(database_id, collection)? else {
        return Ok(HashMap::new());
    };
    Ok(info
        .columns
        .iter()
        .map(|c| {
            (
                c.name.clone(),
                sql_data_type_to_ddl_col_type_with_width(&c.data_type, c.int_width, c.float_width),
            )
        })
        .collect())
}

/// Derives an `OutputColumn` for one GROUP BY key expression.
///
/// The `display_name` is the SELECT-list output name: the explicit alias when
/// the projection aliased the key (`SELECT k AS label ... GROUP BY k` yields
/// output column `label`, matching Postgres), otherwise the key's own name.
///
/// The aggregate renames an aliased key to its alias in every result row
/// unless another cell of the row ends under that name, so an aliased key
/// reads `final_name`, the key the rename leaves it under. An unaliased key
/// reads its row name: the raw grouped column name, qualified when the key
/// is, or for a computed key the shared index-based `computed_group_key_name`
/// (`group_0`), the exact name the aggregate spec emits the evaluated value
/// under.
///
/// The output type is the grouped column's catalog type when the key is a bare
/// column (resolved from `types`, default `Text`); a computed-expression key is
/// typed conservatively via [`infer_computed_expr_type`], defaulting to `Text`.
pub(super) fn group_by_key_column(
    expr: &SqlExpr,
    index: usize,
    alias: Option<&str>,
    final_name: &str,
    types: &HashMap<String, DdlColType>,
) -> OutputColumn {
    let (row_name, display_name, ty) = match expr {
        SqlExpr::Column { table, name } => (
            match table {
                // Another relation's key shares the name, so the row holds
                // this one under a key of its own.
                _ if final_name != name => final_name.to_string(),
                Some(t) => format!("{t}.{name}"),
                None => name.clone(),
            },
            name.clone(),
            types.get(name).copied().unwrap_or(DdlColType::Text),
        ),
        _ => {
            let row_name = computed_group_key_name(index);
            (
                row_name.clone(),
                row_name,
                infer_computed_expr_type(expr, types),
            )
        }
    };
    match alias {
        Some(alias) => OutputColumn {
            display_name: alias.to_string(),
            lookup_key: final_name.to_string(),
            ty,
        },
        None => OutputColumn {
            display_name,
            lookup_key: row_name,
            ty,
        },
    }
}

/// Returns the collection's columns in declared catalog order, mapped to
/// `OutputColumn`s (`display_name` = `lookup_key` = column name). An unknown
/// collection, or one with no declared columns (a schemaless collection),
/// yields an empty `Vec`, so a schemaless `SELECT *` derives its shape from
/// the rows. A catalog error is returned.
pub(super) fn ordered_columns_for<C: SqlCatalog + ?Sized>(
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
    collection: &str,
) -> Result<Vec<OutputColumn>, SqlError> {
    let Some(info) = catalog.get_collection(database_id, collection)? else {
        return Ok(Vec::new());
    };
    Ok(info
        .columns
        .iter()
        .map(|c| OutputColumn {
            display_name: c.name.clone(),
            lookup_key: c.name.clone(),
            ty: sql_data_type_to_ddl_col_type_with_width(&c.data_type, c.int_width, c.float_width),
        })
        .collect())
}

/// The columns `collection` stores in each row, in storage order, or `None`
/// when the relation accepts undeclared columns or the catalog holds no such
/// relation.
///
/// A bitemporal columnar-family row stores `_ts_system`, `_ts_valid_from`
/// and `_ts_valid_until` at positions 0 to 2. The strict `__*_ms` slots stay
/// hidden, as every read hides them. A catalog error is returned.
pub(super) fn storage_columns_for<C: SqlCatalog + ?Sized>(
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
    collection: &str,
) -> Result<Option<Vec<OutputColumn>>, SqlError> {
    storage_columns_for_scope(catalog, database_id, collection, false)
}

/// Like [`storage_columns_for`], and when `all_versions` is true for a
/// `document_strict` collection, appends `TS_AUDIT_COLUMNS` after the declared
/// columns to match the audit-log rows emitted for `AS OF SYSTEM TIME NULL`.
pub(super) fn storage_columns_for_scope<C: SqlCatalog + ?Sized>(
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
    collection: &str,
    all_versions: bool,
) -> Result<Option<Vec<OutputColumn>>, SqlError> {
    let Some(info) = catalog.get_collection(database_id, collection)? else {
        return Ok(None);
    };
    if info.open_schema {
        return Ok(None);
    }
    let mut columns = Vec::with_capacity(info.columns.len() + TS_AUDIT_COLUMNS.len());
    if info.stores_bitemporal_columns() {
        columns.extend(TS_AUDIT_COLUMNS.iter().map(|name| OutputColumn {
            display_name: (*name).to_string(),
            lookup_key: (*name).to_string(),
            ty: DdlColType::Int8,
        }));
    }
    // A KV row carries the stored key bytes under `key`, whatever the key
    // column is named. The key column reads that field, so it holds the real
    // key. The write path also copies the key into the body under its own
    // name, and a named `SELECT k` reads that copy. Both hold one value.
    let key_field = info
        .row_key_field()
        .zip(info.primary_key.as_deref())
        .filter(|(field, key)| field != key);
    for c in &info.columns {
        if is_reserved_bitemporal_column(&c.name)
            || columns.iter().any(|oc| oc.display_name == c.name)
        {
            continue;
        }
        let lookup_key = match key_field {
            Some((field, key)) if key == c.name => field.to_string(),
            Some(_) | None => c.name.clone(),
        };
        columns.push(OutputColumn {
            display_name: c.name.clone(),
            lookup_key,
            ty: sql_data_type_to_ddl_col_type_with_width(&c.data_type, c.int_width, c.float_width),
        });
    }
    if all_versions
        && !info.stores_bitemporal_columns()
        && matches!(
            info.engine,
            nodedb_sql::types::query::EngineType::DocumentStrict
        )
    {
        for name in TS_AUDIT_COLUMNS {
            if !columns.iter().any(|oc| oc.display_name == name) {
                columns.push(OutputColumn {
                    display_name: name.to_string(),
                    lookup_key: name.to_string(),
                    ty: DdlColType::Int8,
                });
            }
        }
    }
    Ok(Some(columns))
}

/// One relation a `*` in the projection expands into.
pub(super) struct StarSide {
    /// The names a qualified star (`t.*`) reaches this side by. Empty for a
    /// single-relation read, which every star reaches.
    pub names: Vec<String>,
    /// The prefix of every key this side writes into a joined row. `None`
    /// for a single-relation read, whose row is the side's own.
    pub qualifier: Option<String>,
    /// True when a row key under `qualifier` that `columns` does not list
    /// still belongs to the side. False when the side reads fewer fields
    /// than its rows carry, so the star lists `columns` alone.
    pub unlisted_keys: bool,
    /// The columns the star expands into, in order.
    pub columns: Vec<OutputColumn>,
    /// True when `columns` lists every column the side's rows carry.
    pub closed: bool,
}

impl StarSide {
    /// The one side of a single-relation read.
    pub(super) fn single(columns: Vec<OutputColumn>, closed: bool) -> Self {
        Self {
            names: Vec::new(),
            qualifier: None,
            unlisted_keys: true,
            columns,
            closed,
        }
    }

    /// The side of a single-relation read over `collection`: its storage
    /// columns when the relation is closed, else its declared columns.
    pub(super) fn for_collection<C: SqlCatalog + ?Sized>(
        catalog: &C,
        database_id: nodedb_types::DatabaseId,
        collection: &str,
    ) -> Result<Self, SqlError> {
        Self::for_collection_scope(catalog, database_id, collection, false)
    }

    /// Like [`Self::for_collection`], appending `TS_AUDIT_COLUMNS` for
    /// `document_strict` audit-log scans (`AS OF SYSTEM TIME NULL`).
    pub(super) fn for_collection_scope<C: SqlCatalog + ?Sized>(
        catalog: &C,
        database_id: nodedb_types::DatabaseId,
        collection: &str,
        all_versions: bool,
    ) -> Result<Self, SqlError> {
        Ok(
            match storage_columns_for_scope(catalog, database_id, collection, all_versions)? {
                Some(columns) => Self::single(columns, true),
                None => Self::single(
                    ordered_columns_for(catalog, database_id, collection)?,
                    false,
                ),
            },
        )
    }

    fn reached_by(&self, star: &Projection) -> bool {
        match star {
            Projection::QualifiedStar(name) => {
                self.names.is_empty() || self.names.iter().any(|n| n == name)
            }
            Projection::Star
            | Projection::Column(_)
            | Projection::Computed { .. }
            | Projection::CpComputed { .. } => true,
        }
    }
}

/// Maps a projection list to an `OutputSchema` fragment using `types`.
///
/// A `Star` expands into every side in `sides` order. A `QualifiedStar`
/// expands into the sides its qualifier names. A star lists every column of
/// its sides, even one an earlier entry already names, as PostgreSQL does.
/// The shaper keeps the repeated names apart through `cell_keys`. The star
/// layout is expanded when every star reaches at least one side and every
/// side it reaches is closed.
///
/// Each star records its span of `columns` and the row keys it reaches. A
/// star that reaches a join side reaches only that side's keys. A star that
/// reaches no side reaches the keys its qualifier names, or the whole row.
///
/// A `CpComputed` entry is announced under its alias like any other column
/// and also recorded in `cp_computed`, in SELECT-list order, so the response
/// shaper evaluates it on the Control Plane before the projection runs.
pub(super) fn schema_from_star_sides(
    projection: &[Projection],
    types: ColumnTypes<'_>,
    sides: &[StarSide],
    emits_computed_aliases: bool,
) -> OutputSchema {
    let projection = &*nodedb_sql::planner::select::with_side_stars(projection);
    let mut columns = Vec::with_capacity(projection.len());
    let mut cp_computed = Vec::new();
    let mut star = StarLayout::default();
    let mut expanded = true;
    for p in projection {
        let qualifier = match p {
            Projection::Star => None,
            Projection::QualifiedStar(name) => Some(name.as_str()),
            Projection::CpComputed { expr, alias } => {
                cp_computed.push(CpComputedColumn {
                    alias: alias.clone(),
                    expr: super::super::expr::sql_expr_to_bridge_expr(expr),
                });
                star.computed_keys.push(alias.clone());
                columns.extend(projection_to_column(p, types, emits_computed_aliases));
                continue;
            }
            // A renamed column reads its source key when the Data Plane skips
            // evaluating it (beside a star or on duplicate output aliases).
            // Any other computed entry writes its value under its alias.
            Projection::Computed { expr, alias } => {
                let is_col = matches!(expr, SqlExpr::Column { .. });
                if !is_col {
                    star.computed_keys.push(alias.clone());
                }
                let emits_this_alias = emits_computed_aliases
                    && (!is_col
                        || !super::super::aggregate::collides_output_alias(
                            projection, alias, false,
                        ));
                columns.extend(projection_to_column(p, types, emits_this_alias));
                continue;
            }
            Projection::Column(_) => {
                columns.extend(projection_to_column(p, types, emits_computed_aliases));
                continue;
            }
        };
        let start = columns.len();
        let mut qualifiers = Vec::new();
        let mut whole_row = false;
        let mut reached = false;
        for side in sides.iter().filter(|side| side.reached_by(p)) {
            reached = true;
            expanded &= side.closed;
            columns.extend(side.columns.iter().cloned());
            match &side.qualifier {
                Some(q) if side.unlisted_keys => qualifiers.push(q.clone()),
                None if side.unlisted_keys => whole_row = true,
                Some(_) | None => {}
            }
        }
        expanded &= reached;
        let reach = match (whole_row, reached, qualifier) {
            (true, _, _) | (false, false, None) => StarReach::WholeRow,
            (false, true, _) => StarReach::Sides(qualifiers),
            (false, false, Some(q)) => StarReach::Sides(vec![q.to_string()]),
        };
        star.spans.push(StarSpan {
            columns: start..columns.len(),
            reach,
        });
    }
    let is_star = !star.spans.is_empty();
    star.expanded = is_star && expanded;
    OutputSchema {
        columns,
        is_star,
        star,
        cp_computed,
        declared_key: None,
    }
}

#[cfg(test)]
#[path = "columns_tests.rs"]
mod tests;
