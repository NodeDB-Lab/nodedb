// SPDX-License-Identifier: BUSL-1.1

//! Conversions between the engine georef and its SQL form.
//!
//! The engine names the X and Y axes by dim index. SQL names them by dim
//! name. Every refusal carries its own SQLSTATE class: `42703` for an
//! unknown dim, `22000` for every other georef error.

use nodedb_array::schema::{ArrayGeoref, ArraySchema, DimSpec, GeoTransform};
use nodedb_sql::types_array::{ArrayGeorefAlter, ArrayGeorefAst};

use super::schema_recode::{decode_schema, reencode_checked, schema_error};

/// The SQL form of `schema`'s georef, axes named by dim.
///
/// `None` when the schema has no georef, or when an axis index names no dim.
/// The schema builder refuses such an index, so a stored schema never holds one.
pub(crate) fn georef_ast(schema: &ArraySchema) -> Option<ArrayGeorefAst> {
    let georef = schema.georef.as_ref()?;
    let dim_name = |index: u32| {
        usize::try_from(index)
            .ok()
            .and_then(|i| schema.dims.get(i))
            .map(|d| d.name.clone())
    };
    Some(ArrayGeorefAst {
        srid: georef.srid.code(),
        x_dim: dim_name(georef.x_dim)?,
        y_dim: dim_name(georef.y_dim)?,
        transform: georef.transform.map(|gt| gt.0),
    })
}

/// The engine georef `ast` names, its axes resolved against `dims`.
pub(crate) fn georef_from_ast(
    array: &str,
    ast: &ArrayGeorefAst,
    dims: &[DimSpec],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<ArrayGeoref> {
    let srid = crs
        .resolve_u32(ast.srid)
        .map_err(|e| crate::Error::DataException {
            detail: format!("array '{array}' GEOREF: {e}"),
        })?;
    let index = |name: &str| {
        dims.iter()
            .position(|d| d.name == name)
            .and_then(|i| u32::try_from(i).ok())
            .ok_or_else(|| crate::Error::UndefinedColumn {
                column: name.to_string(),
            })
    };
    Ok(ArrayGeoref {
        srid,
        x_dim: index(&ast.x_dim)?,
        y_dim: index(&ast.y_dim)?,
        transform: ast.transform.map(GeoTransform),
    })
}

/// The stored schema `stored_msgpack` with `change` applied, re-encoded.
///
/// The content bytes stay equal, so `schema_hash` and every segment stay valid.
pub(crate) fn regeoref_schema(
    statement: &str,
    stored_msgpack: &[u8],
    change: &ArrayGeorefAlter,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<u8>> {
    let schema = decode_schema(statement, stored_msgpack)?;
    let georef = match change {
        ArrayGeorefAlter::Set(ast) => Some(georef_from_ast(&schema.name, ast, &schema.dims, crs)?),
        ArrayGeorefAlter::Drop => None,
    };
    let altered = schema
        .with_georef(georef)
        .map_err(|e| schema_error(statement, e))?;
    reencode_checked(statement, stored_msgpack, &altered)
}

/// The clause body DESCRIBE shows, in the DDL form that recreates it.
pub(crate) fn georef_sql(ast: &ArrayGeorefAst) -> String {
    let mut out = format!("SRID {}, X {}, Y {}", ast.srid, ast.x_dim, ast.y_dim);
    if let Some(gt) = ast.transform {
        let coefficients: Vec<String> = gt.iter().map(|c| format!("{c:?}")).collect();
        out.push_str(&format!(", TRANSFORM ({})", coefficients.join(", ")));
    }
    out
}

#[cfg(test)]
#[path = "georef_tests.rs"]
mod tests;
