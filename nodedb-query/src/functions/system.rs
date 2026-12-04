// SPDX-License-Identifier: Apache-2.0

//! System/metadata scalar functions (version, ...).

use super::shared::{req_int_arg, req_text_arg};
use crate::expr::EvalError;
use nodedb_types::Value;

/// Evaluate a system scalar function; returns `None` if `name` is not handled.
pub(crate) fn try_eval(name: &str, args: &[Value]) -> Option<Result<Value, EvalError>> {
    match name {
        "version" => Some(Ok(Value::String(nodedb_types::pg_compat::version_string()))),
        "current_user" | "session_user" | "current_role" | "user" => {
            Some(Ok(Value::String("nodedb".into())))
        }
        "current_catalog" => Some(Ok(Value::String("default".into()))),
        "current_schema" => Some(Ok(Value::String("public".into()))),
        "format_type" => Some(format_type(args)),
        "pg_get_expr" => Some(pg_get_expr(args)),
        // NodeDB does not persist per-column comments yet.
        "col_description" => Some(col_description(args)),
        _ => None,
    }
}

fn format_type(args: &[Value]) -> Result<Value, EvalError> {
    let Some(oid) = req_int_arg(args, 0, "format_type")? else {
        return Ok(Value::Null);
    };
    if args.len() >= 2 && !matches!(args[1], Value::Null) {
        req_int_arg(args, 1, "format_type")?;
    }
    let name = match oid {
        16 => "boolean",
        17 => "bytea",
        20 => "bigint",
        21 => "smallint",
        23 => "integer",
        25 => "text",
        26 => "oid",
        114 => "json",
        700 => "real",
        701 => "double precision",
        1042 => "character",
        1043 => "character varying",
        1082 => "date",
        1083 => "time without time zone",
        1114 => "timestamp without time zone",
        1184 => "timestamp with time zone",
        1186 => "interval",
        1700 => "numeric",
        2950 => "uuid",
        3802 => "jsonb",
        _ => return Ok(Value::String("text".into())),
    };
    Ok(Value::String(name.into()))
}

fn pg_get_expr(args: &[Value]) -> Result<Value, EvalError> {
    let Some(expr) = req_text_arg(args, 0, "pg_get_expr")? else {
        return Ok(Value::Null);
    };
    if args.len() >= 2 && req_int_arg(args, 1, "pg_get_expr")?.is_none() {
        return Ok(Value::Null);
    }
    if let Some(pretty) = args.get(2)
        && !matches!(pretty, Value::Null | Value::Bool(_))
    {
        return Err(EvalError::ArgumentType {
            function: "pg_get_expr",
            position: 3,
            expected: "a boolean",
            got: pretty.type_name(),
        });
    }
    Ok(Value::String(expr))
}

fn col_description(args: &[Value]) -> Result<Value, EvalError> {
    req_int_arg(args, 0, "col_description")?;
    req_int_arg(args, 1, "col_description")?;
    Ok(Value::Null)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_catalog_metadata_functions() {
        assert_eq!(
            try_eval("format_type", &[Value::Integer(23), Value::Integer(-1)]),
            Some(Ok(Value::String("integer".into())))
        );
        assert_eq!(
            try_eval(
                "pg_get_expr",
                &[Value::String("'untitled'".into()), Value::Integer(42)]
            ),
            Some(Ok(Value::String("'untitled'".into())))
        );
        assert_eq!(
            try_eval("col_description", &[Value::Integer(42), Value::Integer(1)]),
            Some(Ok(Value::Null))
        );
        for name in ["current_user", "session_user", "current_role", "user"] {
            assert_eq!(
                try_eval(name, &[]),
                Some(Ok(Value::String("nodedb".into())))
            );
        }
        assert_eq!(
            try_eval("current_catalog", &[]),
            Some(Ok(Value::String("default".into())))
        );
        assert_eq!(
            try_eval("current_schema", &[]),
            Some(Ok(Value::String("public".into())))
        );
    }
}
