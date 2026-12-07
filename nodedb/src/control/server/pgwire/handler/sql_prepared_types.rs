// SPDX-License-Identifier: BUSL-1.1

//! Parameter type name resolution for SQL-level `PREPARE name (types) AS ...`.

use nodedb_types::columnar::ColumnType;
use pgwire::api::Type;
use pgwire::error::PgWireResult;

use crate::control::server::pgwire::types::sqlstate_error;

/// Resolve declared SQL parameter type names from `PREPARE name(types) AS ...`
/// into PostgreSQL wire `Type` descriptors.
pub(super) fn resolve_prepare_param_types(
    type_names: &[String],
) -> PgWireResult<Vec<Option<Type>>> {
    type_names
        .iter()
        .map(|name| resolve_single_param_type(name))
        .collect()
}

fn resolve_single_param_type(raw: &str) -> PgWireResult<Option<Type>> {
    let trimmed = raw.trim();
    if let Some(before_close) = trimmed.strip_suffix(']') {
        let before = before_close.trim_end();
        if let Some(elem) = before.strip_suffix('[') {
            let Some(scalar) = resolve_scalar_pg_type(elem.trim(), raw)? else {
                return Err(sqlstate_error(
                    "42704",
                    &format!("type \"{raw}\" does not exist"),
                ));
            };
            return scalar_to_array_type(&scalar, raw).map(Some);
        }
    }
    resolve_scalar_pg_type(trimmed, raw)
}

fn resolve_scalar_pg_type(raw_scalar: &str, original: &str) -> PgWireResult<Option<Type>> {
    let normalized = raw_scalar
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase();

    let base = normalized
        .find('(')
        .and_then(|idx| normalized.get(..idx).map(str::trim))
        .unwrap_or(normalized.as_str());

    match base {
        "unknown" => Ok(None),
        "int2" | "smallint" => Ok(Some(Type::INT2)),
        "int" | "int4" | "integer" => Ok(Some(Type::INT4)),
        "int8" | "bigint" | "int64" => Ok(Some(Type::INT8)),
        "real" | "float4" | "float32" => Ok(Some(Type::FLOAT4)),
        "float" | "float8" | "float64" | "double" | "double precision" => Ok(Some(Type::FLOAT8)),
        "bool" | "boolean" => Ok(Some(Type::BOOL)),
        "text" | "string" => Ok(Some(Type::TEXT)),
        "varchar" | "character varying" => Ok(Some(Type::VARCHAR)),
        "char" | "character" | "bpchar" => Ok(Some(Type::BPCHAR)),
        "bytea" | "bytes" | "blob" => Ok(Some(Type::BYTEA)),
        "numeric" | "decimal" => Ok(Some(Type::NUMERIC)),
        "timestamp" | "timestamp without time zone" => Ok(Some(Type::TIMESTAMP)),
        "timestamptz" | "timestamp with time zone" => Ok(Some(Type::TIMESTAMPTZ)),
        "date" => Ok(Some(Type::DATE)),
        "time" | "time without time zone" => Ok(Some(Type::TIME)),
        "timetz" | "time with time zone" => Ok(Some(Type::TIMETZ)),
        "uuid" => Ok(Some(Type::UUID)),
        "json" => Ok(Some(Type::JSON)),
        "jsonb" => Ok(Some(Type::JSONB)),
        "interval" | "duration" => Ok(Some(Type::INTERVAL)),
        _ => match raw_scalar.parse::<ColumnType>() {
            Ok(ct) => Ok(Type::from_oid(ct.to_pg_oid())),
            Err(_) => Err(sqlstate_error(
                "42704",
                &format!("type \"{original}\" does not exist"),
            )),
        },
    }
}

fn scalar_to_array_type(scalar: &Type, original: &str) -> PgWireResult<Type> {
    let arr = match *scalar {
        Type::BOOL => Type::BOOL_ARRAY,
        Type::INT2 => Type::INT2_ARRAY,
        Type::INT4 => Type::INT4_ARRAY,
        Type::INT8 => Type::INT8_ARRAY,
        Type::FLOAT4 => Type::FLOAT4_ARRAY,
        Type::FLOAT8 => Type::FLOAT8_ARRAY,
        Type::TEXT => Type::TEXT_ARRAY,
        Type::VARCHAR => Type::VARCHAR_ARRAY,
        Type::BPCHAR => Type::BPCHAR_ARRAY,
        Type::BYTEA => Type::BYTEA_ARRAY,
        Type::NUMERIC => Type::NUMERIC_ARRAY,
        Type::TIMESTAMP => Type::TIMESTAMP_ARRAY,
        Type::TIMESTAMPTZ => Type::TIMESTAMPTZ_ARRAY,
        Type::DATE => Type::DATE_ARRAY,
        Type::TIME => Type::TIME_ARRAY,
        Type::TIMETZ => Type::TIMETZ_ARRAY,
        Type::UUID => Type::UUID_ARRAY,
        Type::JSON => Type::JSON_ARRAY,
        Type::JSONB => Type::JSONB_ARRAY,
        Type::INTERVAL => Type::INTERVAL_ARRAY,
        _ => {
            return Err(sqlstate_error(
                "42704",
                &format!("type \"{original}\" does not exist"),
            ));
        }
    };
    Ok(arr)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_param_types_preserves_pg_widths_and_arrays() {
        let resolved = resolve_prepare_param_types(&[
            "INT".into(),
            "BIGINT".into(),
            "SMALLINT".into(),
            "REAL".into(),
            "DOUBLE PRECISION".into(),
            "INT[]".into(),
            "TEXT[]".into(),
            "NUMERIC(10, 2)".into(),
        ])
        .unwrap();
        assert_eq!(
            resolved,
            vec![
                Some(Type::INT4),
                Some(Type::INT8),
                Some(Type::INT2),
                Some(Type::FLOAT4),
                Some(Type::FLOAT8),
                Some(Type::INT4_ARRAY),
                Some(Type::TEXT_ARRAY),
                Some(Type::NUMERIC),
            ]
        );
    }

    #[test]
    fn unknown_type_fails_with_42704() {
        let Err(pgwire::error::PgWireError::UserError(info)) =
            resolve_prepare_param_types(&["no_such_type".into()])
        else {
            panic!("expected 42704 error");
        };
        assert_eq!(info.code, "42704");
    }
}
