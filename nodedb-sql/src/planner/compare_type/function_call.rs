// SPDX-License-Identifier: Apache-2.0

//! Plan-time argument typing and untyped literal coercion for SQL function calls.

use nodedb_query::cast::IntWidth;
use nodedb_types::columnar::ColumnType;
use nodedb_types::numeric_cmp::{Numeric, parse_numeric_str};

use super::operand_type::{
    ARRAY, BOOLEAN, BYTEA, CompareClass, FLOAT8, GEOMETRY, INTERVAL, JSONB, NUMERIC, OperandType,
    PG_BOOLEAN, PG_BYTEA, PG_FLOAT8, PG_TIMESTAMPTZ, PgType, TEXT, TIMESTAMP, TIMESTAMPTZ, ULID,
    UUID, integer, operand_type, pg_integer,
};
use super::resolve::{read_untyped, type_comparisons, type_nullif_pair};
use crate::error::{Result, SqlError};
use crate::functions::registry::{ArgTypeSpec, SearchTrigger};
use crate::resolver::ColumnScope;
use crate::types::{SqlExpr, SqlValue};

/// Validate function arity and argument types, coercing untyped string literals
/// into the expected SQL type when the function signature names one.
pub(crate) fn type_function_call(
    name: &str,
    args: &mut [SqlExpr],
    scope: &ColumnScope<'_>,
) -> Result<()> {
    for arg in args.iter_mut() {
        type_comparisons(arg, scope)?;
    }

    let name_lower = name.to_ascii_lowercase();
    if name_lower == "nullif"
        && let [first, second] = args
    {
        return type_nullif_pair(first, second, scope);
    }

    let registry = crate::planner::const_fold::default_registry();
    let Some(meta) = registry.lookup(&name_lower) else {
        return Ok(());
    };
    if args.iter().any(|a| matches!(a, SqlExpr::Wildcard))
        || matches!(
            meta.search_trigger,
            SearchTrigger::VectorSearch
                | SearchTrigger::MultiVectorSearch
                | SearchTrigger::SparseSearch
                | SearchTrigger::TextSearch
                | SearchTrigger::HybridSearch
                | SearchTrigger::TextMatch
                | SearchTrigger::GraphSearch
        )
    {
        return Ok(());
    }

    if args.len() < meta.min_args || args.len() > meta.max_args {
        return Err(undefined_signature(&name_lower, args, scope));
    }

    if matches!(name_lower.as_str(), "greatest" | "least" | "coalesce") {
        return super::resolve::type_common_exprs(args, scope);
    }

    type_positional_args(&name_lower, args, meta.arg_types, scope)
}

fn type_positional_args(
    name_lower: &str,
    args: &mut [SqlExpr],
    arg_types: &[ArgTypeSpec],
    scope: &ColumnScope<'_>,
) -> Result<()> {
    let sig_preview = signature_types(args, scope);
    for (idx, arg) in args.iter_mut().enumerate() {
        let Some(spec) = arg_types
            .get(idx)
            .or_else(|| arg_types.last().filter(|s| s.variadic))
        else {
            continue;
        };
        validate_arg(name_lower, arg, spec.accepted, &sig_preview, scope)?;
    }
    Ok(())
}

fn validate_arg(
    name_lower: &str,
    arg: &mut SqlExpr,
    accepted: &[ColumnType],
    sig_preview: &str,
    scope: &ColumnScope<'_>,
) -> Result<()> {
    if accepted.is_empty() {
        return Ok(());
    }
    match function_arg_type(arg, scope) {
        OperandType::Unknown => Ok(()),
        OperandType::Typed(pg_ty) => {
            if accepted_matches_typed(accepted, pg_ty) {
                Ok(())
            } else {
                Err(SqlError::UndefinedFunctionSignature {
                    detail: format!("function {name_lower}({sig_preview}) does not exist"),
                })
            }
        }
        OperandType::Untyped => coerce_untyped_arg(arg, accepted),
    }
}

/// The plan-time type of `expr`, a function call included.
///
/// `time_bucket` answers in the type of the column it buckets: an integer
/// column of epoch milliseconds gives integers, not instants.
pub(crate) fn function_arg_type(expr: &SqlExpr, scope: &ColumnScope<'_>) -> OperandType {
    if let SqlExpr::Function { name, args, .. } = expr {
        if name.eq_ignore_ascii_case("time_bucket") {
            let mut cols = args.iter().filter(|a| matches!(a, SqlExpr::Column { .. }));
            if let (Some(col), None) = (cols.next(), cols.next()) {
                return match operand_type(col, scope) {
                    OperandType::Typed(pg)
                        if matches!(pg.class, CompareClass::Instant | CompareClass::Numeric) =>
                    {
                        OperandType::Typed(pg)
                    }
                    _ => OperandType::Unknown,
                };
            }
        }
        let registry = crate::planner::const_fold::default_registry();
        if let Some(meta) = registry.lookup(&name.to_ascii_lowercase())
            && let Some(ret) = meta.return_type
        {
            return column_type_to_operand(ret);
        }
    }
    operand_type(expr, scope)
}

fn column_type_to_operand(col_ty: ColumnType) -> OperandType {
    match col_ty {
        ColumnType::Int64 => integer(IntWidth::Int8),
        ColumnType::Float64 => FLOAT8,
        ColumnType::Decimal(_) => NUMERIC,
        ColumnType::String => TEXT,
        ColumnType::Bool => BOOLEAN,
        ColumnType::Bytes => BYTEA,
        ColumnType::Timestamp => TIMESTAMP,
        ColumnType::Timestamptz => TIMESTAMPTZ,
        ColumnType::Uuid => UUID,
        ColumnType::Duration => INTERVAL,
        ColumnType::Ulid => ULID,
        ColumnType::Array => ARRAY,
        ColumnType::Json => JSONB,
        ColumnType::Geometry => GEOMETRY,
        _ => OperandType::Unknown,
    }
}

fn accepted_matches_typed(accepted: &[ColumnType], pg_ty: PgType) -> bool {
    match pg_ty.class {
        CompareClass::Numeric => {
            let allows_wide = accepted
                .iter()
                .any(|t| matches!(t, ColumnType::Float64 | ColumnType::Decimal(_)));
            if allows_wide {
                return true;
            }
            if accepted.contains(&ColumnType::Int64) {
                return matches!(pg_ty.name, "smallint" | "integer" | "bigint");
            }
            false
        }
        CompareClass::Text => accepted.iter().any(|t| {
            matches!(
                t,
                ColumnType::String
                    | ColumnType::Geometry
                    | ColumnType::Vector(_)
                    | ColumnType::SparseVector
                    | ColumnType::Uuid
                    | ColumnType::Ulid
            )
        }),
        CompareClass::Bool => accepted.contains(&ColumnType::Bool),
        CompareClass::Instant => accepted
            .iter()
            .any(|t| matches!(t, ColumnType::Timestamp | ColumnType::Timestamptz)),
        CompareClass::Bytes => accepted.contains(&ColumnType::Bytes),
        CompareClass::Uuid => accepted
            .iter()
            .any(|t| matches!(t, ColumnType::Uuid | ColumnType::String)),
        CompareClass::Interval => accepted.contains(&ColumnType::Duration),
        CompareClass::Ulid => accepted
            .iter()
            .any(|t| matches!(t, ColumnType::Ulid | ColumnType::String)),
        CompareClass::Array => accepted
            .iter()
            .any(|t| matches!(t, ColumnType::Array | ColumnType::Vector(_))),
        CompareClass::Json => accepted.contains(&ColumnType::Json),
        CompareClass::Geometry => accepted.contains(&ColumnType::Geometry),
    }
}

fn coerce_untyped_arg(expr: &mut SqlExpr, accepted: &[ColumnType]) -> Result<()> {
    let SqlExpr::Literal(SqlValue::String(text)) = expr else {
        return Ok(());
    };
    let keeps_text = accepted.iter().any(|t| {
        matches!(
            t,
            ColumnType::String
                | ColumnType::Geometry
                | ColumnType::Vector(_)
                | ColumnType::SparseVector
                | ColumnType::Json
                | ColumnType::Uuid
                | ColumnType::Ulid
        )
    });
    if keeps_text {
        return Ok(());
    }

    if accepted.iter().any(|t| matches!(t, ColumnType::Decimal(_)))
        && accepted.contains(&ColumnType::Int64)
    {
        let trimmed = text.trim();
        let parsed = match parse_numeric_str(trimmed) {
            Some(Numeric::Int(i)) => {
                if let Ok(v) = i64::try_from(i) {
                    SqlValue::Int(v)
                } else {
                    trimmed
                        .parse::<rust_decimal::Decimal>()
                        .map(SqlValue::Decimal)
                        .map_err(|_| SqlError::ConstantOverflow {
                            detail: format!("value \"{text}\" is out of range for numeric"),
                        })?
                }
            }
            Some(Numeric::Decimal(d)) => SqlValue::Decimal(d),
            Some(Numeric::Float(f)) => SqlValue::Float(f),
            None => {
                let lower = trimmed.to_ascii_lowercase();
                if accepted.contains(&ColumnType::Float64)
                    && matches!(
                        lower.as_str(),
                        "nan" | "infinity" | "+infinity" | "-infinity" | "inf" | "+inf" | "-inf"
                    )
                {
                    read_untyped(text, PG_FLOAT8)?
                } else {
                    return Err(SqlError::InvalidTextRepresentation {
                        type_name: "numeric",
                        text: text.clone(),
                    });
                }
            }
        };
        *expr = SqlExpr::Literal(parsed);
        return Ok(());
    }

    if accepted == [ColumnType::Int64] {
        *expr = SqlExpr::Literal(read_untyped(text, pg_integer(IntWidth::Int8))?);
        return Ok(());
    }
    if accepted == [ColumnType::Float64] {
        *expr = SqlExpr::Literal(read_untyped(text, PG_FLOAT8)?);
        return Ok(());
    }
    if accepted == [ColumnType::Bool] {
        *expr = SqlExpr::Literal(read_untyped(text, PG_BOOLEAN)?);
        return Ok(());
    }
    if accepted == [ColumnType::Bytes] {
        *expr = SqlExpr::Literal(read_untyped(text, PG_BYTEA)?);
        return Ok(());
    }
    if accepted
        .iter()
        .any(|t| matches!(t, ColumnType::Timestamp | ColumnType::Timestamptz))
    {
        *expr = SqlExpr::Literal(read_untyped(text, PG_TIMESTAMPTZ)?);
        return Ok(());
    }
    if accepted == [ColumnType::Array] {
        return Err(SqlError::InvalidTextRepresentation {
            type_name: "anyarray",
            text: text.clone(),
        });
    }
    Ok(())
}

fn signature_types(args: &[SqlExpr], scope: &ColumnScope<'_>) -> String {
    args.iter()
        .map(|arg| match function_arg_type(arg, scope) {
            OperandType::Typed(pg) => pg.name,
            OperandType::Untyped | OperandType::Unknown => "unknown",
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn undefined_signature(name: &str, args: &[SqlExpr], scope: &ColumnScope<'_>) -> SqlError {
    SqlError::UndefinedFunctionSignature {
        detail: format!(
            "function {name}({}) does not exist",
            signature_types(args, scope)
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resolver::columns::{ResolvedTable, TableScope};
    use crate::types::{CollectionInfo, ColumnInfo, EngineType, SqlDataType};

    fn column(
        name: &str,
        data_type: SqlDataType,
        is_primary_key: bool,
        raw_type: Option<&str>,
    ) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: true,
            is_primary_key,
            default: None,
            raw_type: raw_type.map(str::to_string),
            int_width: None,
            float_width: None,
        }
    }

    fn strict_scope() -> TableScope {
        let info = CollectionInfo {
            name: "t".into(),
            engine: EngineType::DocumentStrict,
            columns: vec![
                column("n", SqlDataType::Int64, false, None),
                column("name", SqlDataType::String, false, None),
            ],
            primary_key: None,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(EngineType::DocumentStrict),
            text_indexes: None,
            vector_indexes: None,
        };
        TableScope::single(ResolvedTable {
            name: info.name.clone(),
            alias: None,
            info,
        })
        .expect("single-relation scope")
    }

    fn call(name: &str, args: Vec<SqlExpr>) -> SqlExpr {
        SqlExpr::Function {
            name: name.into(),
            args,
            distinct: false,
        }
    }

    #[test]
    fn coerces_untyped_numeric_strings_and_rejects_bad_text() {
        let scope = strict_scope();
        let cs = ColumnScope::Relations(&scope);

        let mut int_call = call("abs", vec![SqlExpr::Literal(SqlValue::String("-5".into()))]);
        type_comparisons(&mut int_call, &cs).expect("abs('-5') coerces");
        assert!(matches!(
            int_call,
            SqlExpr::Function { ref args, .. }
                if matches!(args.as_slice(), [SqlExpr::Literal(v)] if v == &SqlValue::Int(-5))
        ));

        let mut padded_call = call(
            "abs",
            vec![SqlExpr::Literal(SqlValue::String(" 5 ".into()))],
        );
        type_comparisons(&mut padded_call, &cs).expect("abs(' 5 ') coerces");
        assert!(matches!(
            padded_call,
            SqlExpr::Function { ref args, .. }
                if matches!(args.as_slice(), [SqlExpr::Literal(v)] if v == &SqlValue::Int(5))
        ));

        let mut blank_call = call(
            "abs",
            vec![SqlExpr::Literal(SqlValue::String("   ".into()))],
        );
        assert!(matches!(
            type_comparisons(&mut blank_call, &cs),
            Err(SqlError::InvalidTextRepresentation { .. })
        ));

        let mut dec_call = call(
            "abs",
            vec![SqlExpr::Literal(SqlValue::String("-1.50".into()))],
        );
        type_comparisons(&mut dec_call, &cs).expect("abs('-1.50') coerces");
        assert!(matches!(
            dec_call,
            SqlExpr::Function { ref args, .. }
                if matches!(args.first(), Some(SqlExpr::Literal(SqlValue::Decimal(_))))
        ));

        let mut bad = call(
            "abs",
            vec![SqlExpr::Literal(SqlValue::String("abc".into()))],
        );
        assert!(matches!(
            type_comparisons(&mut bad, &cs),
            Err(SqlError::InvalidTextRepresentation { .. })
        ));
    }

    #[test]
    fn rejects_incompatible_typed_args_and_coerces_nullif() {
        let scope = strict_scope();
        let cs = ColumnScope::Relations(&scope);

        for bad in [
            call("abs", vec![SqlExpr::Literal(SqlValue::Bool(true))]),
            call("upper", vec![SqlExpr::Literal(SqlValue::Int(123))]),
            call(
                "sum",
                vec![SqlExpr::Column {
                    table: None,
                    name: "name".into(),
                }],
            ),
        ] {
            let mut expr = bad;
            assert!(matches!(
                type_comparisons(&mut expr, &cs),
                Err(SqlError::UndefinedFunctionSignature { .. })
            ));
        }

        let mut nil = call(
            "nullif",
            vec![
                SqlExpr::Column {
                    table: None,
                    name: "n".into(),
                },
                SqlExpr::Literal(SqlValue::String("1".into())),
            ],
        );
        type_comparisons(&mut nil, &cs).expect("nullif coerces");
        assert!(matches!(
            nil,
            SqlExpr::Function { ref args, .. }
                if matches!(args.get(1), Some(SqlExpr::Literal(v)) if v == &SqlValue::Int(1))
        ));
    }

    #[test]
    fn preserves_schemaless_and_vector_unknown_types() {
        let schemaless = CollectionInfo {
            name: "s".into(),
            engine: EngineType::DocumentSchemaless,
            columns: vec![column("id", SqlDataType::String, true, None)],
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
        };
        let s_scope = TableScope::single(ResolvedTable {
            name: "s".into(),
            alias: None,
            info: schemaless,
        })
        .expect("scope");
        let mut dyn_abs = call(
            "abs",
            vec![SqlExpr::Column {
                table: None,
                name: "v".into(),
            }],
        );
        type_comparisons(&mut dyn_abs, &ColumnScope::Relations(&s_scope))
            .expect("schemaless undeclared field stays Unknown at plan time");

        let columnar = CollectionInfo {
            name: "c".into(),
            engine: EngineType::Columnar,
            columns: vec![column("emb", SqlDataType::String, false, Some("VECTOR(3)"))],
            primary_key: None,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Columnar,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: false,
            text_indexes: None,
            vector_indexes: None,
        };
        let c_scope = TableScope::single(ResolvedTable {
            name: "c".into(),
            alias: None,
            info: columnar,
        })
        .expect("scope");
        let mut vec_call = call(
            "vector_distance",
            vec![
                SqlExpr::Column {
                    table: None,
                    name: "emb".into(),
                },
                SqlExpr::ArrayLiteral(vec![
                    SqlExpr::Literal(SqlValue::Float(1.0)),
                    SqlExpr::Literal(SqlValue::Float(0.0)),
                    SqlExpr::Literal(SqlValue::Float(0.0)),
                ]),
            ],
        );
        type_comparisons(&mut vec_call, &ColumnScope::Relations(&c_scope))
            .expect("VECTOR(3) columnar field stays Unknown at plan time");
    }

    #[test]
    fn rejects_nested_typed_function_calls_and_nullif_mismatches() {
        let scope = strict_scope();
        let cs = ColumnScope::Relations(&scope);

        for bad in [
            call("abs", vec![call("ulid", vec![])]),
            call(
                "abs",
                vec![call(
                    "st_point",
                    vec![
                        SqlExpr::Literal(SqlValue::Int(1)),
                        SqlExpr::Literal(SqlValue::Int(2)),
                    ],
                )],
            ),
            call(
                "upper",
                vec![call(
                    "make_array",
                    vec![
                        SqlExpr::Literal(SqlValue::Int(1)),
                        SqlExpr::Literal(SqlValue::Int(2)),
                    ],
                )],
            ),
            call(
                "abs",
                vec![call("to_jsonb", vec![SqlExpr::Literal(SqlValue::Int(1))])],
            ),
        ] {
            let mut expr = bad;
            assert!(
                matches!(
                    type_comparisons(&mut expr, &cs),
                    Err(SqlError::UndefinedFunctionSignature { .. })
                ),
                "{expr:?}"
            );
        }

        for bad_nullif in [
            call(
                "nullif",
                vec![
                    call(
                        "upper",
                        vec![SqlExpr::Column {
                            table: None,
                            name: "name".into(),
                        }],
                    ),
                    SqlExpr::Column {
                        table: None,
                        name: "n".into(),
                    },
                ],
            ),
            call(
                "nullif",
                vec![call("ulid", vec![]), SqlExpr::Literal(SqlValue::Int(1))],
            ),
            call(
                "nullif",
                vec![
                    call(
                        "st_point",
                        vec![
                            SqlExpr::Literal(SqlValue::Int(1)),
                            SqlExpr::Literal(SqlValue::Int(2)),
                        ],
                    ),
                    SqlExpr::Literal(SqlValue::Int(1)),
                ],
            ),
            call(
                "nullif",
                vec![
                    call("make_array", vec![SqlExpr::Literal(SqlValue::Int(1))]),
                    SqlExpr::Literal(SqlValue::Int(1)),
                ],
            ),
            call(
                "nullif",
                vec![
                    call("to_jsonb", vec![SqlExpr::Literal(SqlValue::Int(1))]),
                    SqlExpr::Literal(SqlValue::Int(1)),
                ],
            ),
        ] {
            let mut expr = bad_nullif;
            assert!(
                matches!(
                    type_comparisons(&mut expr, &cs),
                    Err(SqlError::UndefinedOperator { .. })
                ),
                "{expr:?}"
            );
        }

        let mut bad_nullif_text = call(
            "nullif",
            vec![
                call(
                    "length",
                    vec![SqlExpr::Column {
                        table: None,
                        name: "name".into(),
                    }],
                ),
                SqlExpr::Literal(SqlValue::String("bad".into())),
            ],
        );
        assert!(matches!(
            type_comparisons(&mut bad_nullif_text, &cs),
            Err(SqlError::InvalidTextRepresentation { .. })
        ));

        let mut valid_st = call(
            "st_x",
            vec![call(
                "st_point",
                vec![
                    SqlExpr::Literal(SqlValue::Int(1)),
                    SqlExpr::Literal(SqlValue::Int(2)),
                ],
            )],
        );
        type_comparisons(&mut valid_st, &cs).expect("st_x(st_point(1, 2)) succeeds");
    }
}
