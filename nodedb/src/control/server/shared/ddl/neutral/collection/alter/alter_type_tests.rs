use nodedb_types::columnar::{ColumnDef, ColumnType};

use super::narrows_declared_width;

fn int(declared: &str) -> ColumnDef {
    ColumnDef::nullable("n", ColumnType::Int64).with_declared_width(declared)
}

fn float(declared: &str) -> ColumnDef {
    ColumnDef::nullable("f", ColumnType::Float64).with_declared_width(declared)
}

#[test]
fn only_a_narrower_width_is_a_narrowing() {
    assert!(narrows_declared_width(&int("BIGINT"), &int("SMALLINT")));
    assert!(narrows_declared_width(&int("INT"), &int("INT2")));
    assert!(narrows_declared_width(&float("DOUBLE"), &float("REAL")));
    assert!(!narrows_declared_width(&int("SMALLINT"), &int("BIGINT")));
    assert!(!narrows_declared_width(&int("INT"), &int("INTEGER")));
    assert!(!narrows_declared_width(&float("REAL"), &float("FLOAT8")));
}
