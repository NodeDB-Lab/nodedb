// SPDX-License-Identifier: BUSL-1.1

//! The types of window calls in a SELECT list.

use std::collections::HashMap;

use nodedb_sql::types::WindowSpec;
use nodedb_sql::types::query::Projection;

use crate::control::planner::sql_plan_convert::output_schema_types::{
    ColumnTypes, aggregate_call_type, infer_computed_expr_type_scoped,
};
use crate::control::planner::sql_plan_convert::output_schema_types_widen::common_expr_type;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::types::DdlColType;

/// Type each column of `schema` that a window call computes, or that an
/// expression over one computes. `types` holds the input columns. A window
/// value sits in the row under its alias, which no input column declares.
pub(super) fn type_window_columns(
    schema: &mut OutputSchema,
    projection: &[Projection],
    windows: &[WindowSpec],
    mut types: HashMap<String, DdlColType>,
    joined: bool,
) {
    if windows.is_empty() {
        return;
    }
    let calls: Vec<(String, DdlColType)> = windows
        .iter()
        .map(|spec| {
            (
                spec.alias.clone(),
                window_type(spec, scoped(&types, joined)),
            )
        })
        .collect();
    types.extend(calls);
    for entry in projection {
        let (key, ty) = match entry {
            Projection::Computed { alias: name, .. } | Projection::Column(name)
                if windows.iter().any(|w| w.alias == *name) =>
            {
                (name, types.get(name).copied().unwrap_or(DdlColType::Text))
            }
            Projection::Computed { expr, alias } => (
                alias,
                infer_computed_expr_type_scoped(expr, scoped(&types, joined)),
            ),
            Projection::Column(_)
            | Projection::CpComputed { .. }
            | Projection::Star
            | Projection::QualifiedStar(_) => continue,
        };
        for column in &mut schema.columns {
            if column.lookup_key == *key && column.ty == DdlColType::Text {
                column.ty = ty;
            }
        }
    }
}

fn scoped(types: &HashMap<String, DdlColType>, joined: bool) -> ColumnTypes<'_> {
    if joined {
        ColumnTypes::join(types)
    } else {
        ColumnTypes::single(types)
    }
}

/// The type of one window call, as PostgreSQL types it.
fn window_type(spec: &WindowSpec, types: ColumnTypes<'_>) -> DdlColType {
    match spec.function.as_str() {
        "row_number" | "rank" | "dense_rank" => DdlColType::Int8,
        "ntile" => DdlColType::Int4,
        "percent_rank" | "cume_dist" => DdlColType::Float8,
        "first_value" | "last_value" | "nth_value" => {
            common_expr_type(spec.args.iter().take(1), types)
        }
        // The third argument stands in for a row outside the partition.
        "lag" | "lead" => common_expr_type(spec.args.iter().step_by(2), types),
        aggregate => aggregate_call_type(aggregate, &spec.args, types),
    }
}

/// The input columns a tail reads, by row key and by bare name. A bare name
/// two columns share is left out.
pub(super) fn body_types(body: &OutputSchema) -> HashMap<String, DdlColType> {
    let mut types: HashMap<String, DdlColType> = HashMap::new();
    for column in &body.columns {
        let shared = body
            .columns
            .iter()
            .filter(|other| other.display_name == column.display_name)
            .count()
            > 1;
        if !shared {
            types.insert(column.display_name.clone(), column.ty);
        }
    }
    for column in &body.columns {
        types.insert(column.lookup_key.clone(), column.ty);
    }
    types
}
