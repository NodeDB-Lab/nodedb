// SPDX-License-Identifier: BUSL-1.1

//! DDL-time gate for declared value-producing clauses.
//!
//! A column `DEFAULT`, a typeguard `DEFAULT` and a typeguard `VALUE` all pass
//! through here, so one registry decides which function names a declaration
//! can name.
//!
//! A `DEFAULT` clause is stored as raw text on the column and is evaluated
//! only when an INSERT omits the column. Without this gate a `CREATE` or a
//! `CONVERT` accepts a call to a function that does not exist, and the author
//! learns about it at the first insert instead of at the declaration.
//!
//! The check runs `nodedb_sql`'s DEFAULT classifier, which consults the same
//! `FunctionRegistry` the resolver's undefined-function gate consults. No
//! second registry and no second name list exist here.
//!
//! A column `DEFAULT` that spells a literal is also checked against the
//! column's declared type, through the same coercion an INSERT applies to
//! the materialized value. `DEFAULT 'not a date'` on a `TIMESTAMP` column
//! and `DEFAULT 999999` on a `SMALLINT` column are refused at the
//! declaration, so no insert can ever materialize a value the column cannot
//! hold.

use nodedb_sql::SqlError;
use nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full;
use nodedb_sql::planner::declared_type_coerce::coerce_write_literal;
use nodedb_sql::planner::defaults::{CompiledDefault, default_value_to_sql};
use nodedb_types::error::sqlstate;

use super::super::result::DdlError;
use crate::control::planner::catalog_adapter::declared_column_info;

/// One declared column as the DDL gate sees it.
pub(super) struct DeclaredColumn<'a> {
    pub name: &'a str,
    /// The declared type text, modifiers included (`SMALLINT NOT NULL`,
    /// `TIMESTAMP TIME_KEY`). The bare type resolves out of it the same way
    /// the catalog adapter resolves a tracked field.
    pub declared_type: &'a str,
    /// Whether the column is the primary key. The key keeps its literal as
    /// written on every write path, so its DEFAULT is not re-typed either.
    pub primary_key: bool,
}

/// Refuse a declared column `DEFAULT` the server cannot evaluate, or that the
/// column's declared type cannot hold.
///
/// Each pair carries a column name and its declared type text, and the
/// `DEFAULT` clause is read out of that text.
pub(super) fn validate_column_defaults(columns: &[(String, String)]) -> Result<(), DdlError> {
    for (column, type_str) in columns {
        let (_, primary_key, _, default_expr) = parse_column_type_str_full(type_str);
        let Some(expr) = default_expr else {
            continue;
        };
        validate_column_default(
            &DeclaredColumn {
                name: column,
                declared_type: type_str,
                primary_key,
            },
            &expr,
        )?;
    }
    Ok(())
}

/// Refuse one declared column `DEFAULT` the server cannot evaluate, that reads
/// a row column, or that the column's declared type cannot hold.
pub(super) fn validate_column_default(
    column: &DeclaredColumn<'_>,
    expr: &str,
) -> Result<(), DdlError> {
    validate_carried_default("DEFAULT", column, expr)
}

/// Refuse a clause that lands on a column `DEFAULT` when the server cannot
/// evaluate it, when it reads a row column, or when the column's declared type
/// cannot hold its literal.
///
/// `clause` names what the author wrote (`DEFAULT`, `typeguard DEFAULT`).
///
/// The expression is classified and parsed, never evaluated, so a
/// `DEFAULT nextval('s')` column never advances its sequence at DDL time. A
/// column `DEFAULT` is evaluated with no row in scope, so an expression that
/// names a column can never produce a value and is refused here. A literal is
/// then coerced to the declared type and range-checked exactly as an INSERT
/// coerces the materialized value. A generator or an expression has no value
/// to check until it is evaluated.
///
/// An unregistered function name raises SQLSTATE `42883`, a column reference
/// `0A000`, a literal the declared type cannot represent `42804`, a literal
/// past the declared numeric width `22003`, and every other rejection `42601`.
pub(super) fn validate_carried_default(
    clause: &str,
    column: &DeclaredColumn<'_>,
    expr: &str,
) -> Result<(), DdlError> {
    let compiled = validate_clause_expr(clause, column.name, expr)?;
    if let Some(referenced) = compiled.referenced_columns().first() {
        return Err(DdlError::new(
            sqlstate::FEATURE_NOT_SUPPORTED,
            format!(
                "{clause} for '{}' references column '{referenced}': a column DEFAULT is \
                 evaluated with no row in scope, so it must be a constant expression",
                column.name
            ),
        ));
    }
    let Some(literal) = compiled.literal() else {
        return Ok(());
    };
    let mut info = declared_column_info(column.name, column.declared_type);
    info.is_primary_key = column.primary_key;
    let value = default_value_to_sql(column.name, literal.clone())
        .map_err(|error| clause_error(clause, column.name, &error))?;
    coerce_write_literal(&info, value)
        .map(|_| ())
        .map_err(|error| clause_error(clause, column.name, &error))
}

/// Evaluate the `DEFAULT` of a column `ALTER ... ADD COLUMN` adds, once,
/// to the value every row stored before the column reads for it.
///
/// The value is coerced and range-checked for the declared type as an INSERT
/// coerces a materialized DEFAULT. `catalog` resolves what the evaluation
/// reads. A DEFAULT that mints a value per row, such as `UUID_V7` or
/// `nextval`, cannot give every old row its own value and is refused with
/// SQLSTATE `0A000`. Every other refusal keeps the SQLSTATE the `CREATE`
/// gate gives it.
pub(super) fn evaluate_added_column_backfill(
    column: &DeclaredColumn<'_>,
    expr: &str,
    catalog: &dyn nodedb_sql::SqlCatalog,
) -> Result<nodedb_types::Value, DdlError> {
    let compiled = validate_clause_expr("DEFAULT", column.name, expr)?;
    let mut info = declared_column_info(column.name, column.declared_type);
    info.is_primary_key = column.primary_key;
    compiled
        .evaluate_backfill(&info, catalog)
        .map_err(|error| clause_error("DEFAULT", column.name, &error))
}

/// Refuse one declared value-producing clause the server cannot evaluate.
///
/// `clause` names the keyword the author wrote and `owner` the column or field
/// carrying it, so a typeguard `VALUE` reports itself rather than borrowing the
/// `DEFAULT` wording.
///
/// The expression is classified and parsed, never evaluated, so a
/// `DEFAULT nextval('s')` column never advances its sequence at DDL time.
///
/// An unregistered function name raises SQLSTATE `42883`, a type error
/// `42804`, a value out of range `22003`, and a statement error `42601`.
pub(super) fn validate_clause_expr(
    clause: &str,
    owner: &str,
    expr: &str,
) -> Result<CompiledDefault, DdlError> {
    CompiledDefault::declare(owner, expr).map_err(|error| clause_error(clause, owner, &error))
}

/// Map a clause validation error onto its SQLSTATE.
fn clause_error(clause: &str, owner: &str, error: &SqlError) -> DdlError {
    let sqlstate = match error {
        SqlError::UndefinedFunction { .. }
        | SqlError::UndefinedOperator { .. }
        | SqlError::UndefinedFunctionSignature { .. } => sqlstate::UNDEFINED_FUNCTION,
        SqlError::TypeMismatch { .. }
        | SqlError::VectorElementNotNumeric { .. }
        | SqlError::DatatypeMismatch { .. } => sqlstate::DATATYPE_MISMATCH,
        SqlError::IntegerOutOfRange { .. }
        | SqlError::FloatOutOfRange { .. }
        | SqlError::DecimalOutOfRange { .. }
        | SqlError::ConstantOverflow { .. }
        | SqlError::NumericLiteralOutOfRange { .. } => sqlstate::NUMERIC_VALUE_OUT_OF_RANGE,
        SqlError::DivisionByZero => sqlstate::DIVISION_BY_ZERO,
        SqlError::DataException { .. } => sqlstate::DATA_EXCEPTION,
        SqlError::MathDomain(fault) => fault.sqlstate(),
        SqlError::InvalidTextRepresentation { .. } => sqlstate::INVALID_TEXT_REPRESENTATION,
        SqlError::InvalidDatetimeFormat { .. } => sqlstate::INVALID_DATETIME_FORMAT,
        SqlError::InvalidLimitValue { .. } => sqlstate::INVALID_LIMIT_VALUE,
        SqlError::UnknownTable { .. } | SqlError::CollectionDeactivated { .. } => {
            sqlstate::UNDEFINED_TABLE
        }
        SqlError::UnknownColumn { .. } => sqlstate::UNDEFINED_COLUMN,
        SqlError::VectorIndexNotFound { .. } => sqlstate::UNDEFINED_OBJECT,
        SqlError::AmbiguousColumn { .. } => sqlstate::AMBIGUOUS_COLUMN,
        SqlError::UngroupedColumn { .. } | SqlError::AggregateInClause { .. } => {
            sqlstate::GROUPING_ERROR
        }
        SqlError::InvalidColumnReference { .. } => sqlstate::INVALID_COLUMN_REFERENCE,
        SqlError::InvalidFromReference { .. } => sqlstate::UNDEFINED_TABLE,
        SqlError::TextColumn { fault, .. } => fault.sqlstate(),
        SqlError::UndefinedObject { .. } => sqlstate::UNDEFINED_OBJECT,
        SqlError::ObjectNotInPrerequisiteState { .. } => sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE,
        SqlError::WrongObjectType { .. } => sqlstate::WRONG_OBJECT_TYPE,
        SqlError::ReadOnlyTransaction { .. } => sqlstate::READ_ONLY_SQL_TRANSACTION,
        SqlError::SequencePerRowUnsupported { .. }
        | SqlError::SearchFunctionOutsideSearch { .. }
        | SqlError::UnsupportedConstraint { .. }
        | SqlError::ConflictingEngineClause { .. }
        | SqlError::FeatureNotSupported { .. } => sqlstate::FEATURE_NOT_SUPPORTED,
        SqlError::RetryableSchemaChanged { .. } => sqlstate::SERIALIZATION_FAILURE,
        SqlError::ValidTimeWrite(fault) => valid_time_write_sqlstate(fault),
        SqlError::RecursionDepthExceeded { .. } => sqlstate::PROGRAM_LIMIT_EXCEEDED,
        SqlError::Parse { .. }
        | SqlError::Arity { .. }
        | SqlError::Unsupported { .. }
        | SqlError::UnevaluableDefault { .. }
        | SqlError::SetvalInColumnDefault { .. }
        | SqlError::InvalidFunction { .. }
        | SqlError::InvalidWindowFrame { .. }
        | SqlError::MissingField { .. }
        | SqlError::InsertColumnArityMismatch { .. }
        | SqlError::PositionalKvInsertUnsupported { .. }
        | SqlError::KvImplicitKeyColumn { .. }
        | SqlError::InvalidIdentifier { .. }
        | SqlError::ReservedIdentifier { .. }
        | SqlError::InvalidRecursiveSetOp { .. }
        | SqlError::InvalidRecursiveSelfRef { .. }
        | SqlError::RecursiveColumnMismatch { .. }
        | SqlError::DuplicateRecursiveColumn { .. } => sqlstate::SYNTAX_ERROR,
    };
    DdlError::new(
        sqlstate,
        format!("{clause} for '{owner}' is invalid: {error}"),
    )
}

/// The SQLSTATE of a refused valid-time write, the class the planner path
/// gives the same refusal.
fn valid_time_write_sqlstate(fault: &nodedb_sql::valid_time::ValidTimeWriteError) -> &'static str {
    use nodedb_sql::valid_time::ValidTimeWriteError as Fault;
    match fault {
        Fault::NotATime { .. } | Fault::ClauseNotATime { .. } => sqlstate::DATATYPE_MISMATCH,
        Fault::BadTimeString { .. } | Fault::ClauseBadTimeString { .. } => {
            sqlstate::INVALID_DATETIME_FORMAT
        }
        Fault::EmptyInterval { .. } | Fault::ClauseEmptyInterval { .. } => sqlstate::DATA_EXCEPTION,
        Fault::UnsupportedTarget { .. } | Fault::TemporalClause { .. } => {
            sqlstate::FEATURE_NOT_SUPPORTED
        }
        Fault::SystemColumn { .. }
        | Fault::NotBitemporal { .. }
        | Fault::UntilWithoutFrom { .. }
        | Fault::ClauseUntilWithoutFrom { .. }
        | Fault::IntervalCountMismatch { .. } => sqlstate::SYNTAX_ERROR,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn declared(name: &str, declared_type: &str) -> (String, String) {
        (name.to_string(), declared_type.to_string())
    }

    /// Text that spells no instant is refused on a TIMESTAMP column, naming
    /// the column, with the datatype-mismatch SQLSTATE.
    #[test]
    fn a_text_default_with_no_instant_is_refused_on_a_timestamp_column() {
        let error = validate_column_defaults(&[declared("at", "TIMESTAMP DEFAULT 'not a date'")])
            .expect_err("'not a date' is not an instant");
        assert_eq!(error.sqlstate, sqlstate::DATATYPE_MISMATCH);
        assert!(error.message.contains("'at'"), "{}", error.message);
    }

    /// An integer past the declared SMALLINT width is refused with the
    /// out-of-range SQLSTATE, naming the column.
    #[test]
    fn an_out_of_range_default_is_refused_on_a_smallint_column() {
        let error = validate_column_defaults(&[declared("s", "SMALLINT DEFAULT 999999")])
            .expect_err("999999 does not fit SMALLINT");
        assert_eq!(error.sqlstate, sqlstate::NUMERIC_VALUE_OUT_OF_RANGE);
        assert!(error.message.contains("'s'"), "{}", error.message);
    }

    /// A literal the column can hold is accepted, in every spelling the
    /// INSERT coercion accepts: epoch milliseconds and ISO text on a
    /// TIMESTAMP column, an in-range integer on SMALLINT, numeric text on a
    /// FLOAT column, and a TIME_KEY modifier before the clause.
    #[test]
    fn a_representable_default_is_accepted() {
        validate_column_defaults(&[
            declared("at", "TIMESTAMP DEFAULT 1583402400000"),
            declared("at2", "TIMESTAMP DEFAULT '2020-03-05 10:00:00'"),
            declared("ts", "TIMESTAMP TIME_KEY DEFAULT 1583402400000"),
            declared("s", "SMALLINT DEFAULT 7"),
            declared("r", "FLOAT DEFAULT '1.5'"),
            declared("name", "TEXT DEFAULT 'h0'"),
        ])
        .expect("every default is representable");
    }

    /// The primary key keeps its literal as written, so its DEFAULT is not
    /// re-typed; a generator has no value to check at declaration.
    #[test]
    fn primary_key_and_generator_defaults_pass_the_type_gate() {
        validate_column_defaults(&[
            declared("id", "INT PRIMARY KEY DEFAULT 'k'"),
            declared("u", "TEXT DEFAULT UUID_V7"),
            declared("n", "INT DEFAULT nextval('s')"),
        ])
        .expect("no literal reaches the type gate");
    }

    /// An unregistered function name keeps its own SQLSTATE.
    #[test]
    fn an_unregistered_function_keeps_undefined_function() {
        let error = validate_column_defaults(&[declared("a", "TEXT DEFAULT no_such_fn('x')")])
            .expect_err("unknown function refused");
        assert_eq!(error.sqlstate, sqlstate::UNDEFINED_FUNCTION);
    }

    /// A column DEFAULT that reads another column can never produce a value,
    /// so it is refused at the declaration, naming the column it reads.
    #[test]
    fn a_default_reading_another_column_is_refused() {
        let error = validate_column_defaults(&[declared("lowered", "TEXT DEFAULT LOWER(status)")])
            .expect_err("a column reference is refused");
        assert_eq!(error.sqlstate, sqlstate::FEATURE_NOT_SUPPORTED);
        assert!(error.message.contains("'status'"), "{}", error.message);
        assert!(error.message.contains("'lowered'"), "{}", error.message);
    }
}
