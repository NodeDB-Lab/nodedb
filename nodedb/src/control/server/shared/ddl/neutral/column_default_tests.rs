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
