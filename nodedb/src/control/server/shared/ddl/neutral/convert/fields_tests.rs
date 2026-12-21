use nodedb_types::columnar::ColumnType;

use super::*;

/// Each clause a column carries lands in its declared text.
#[test]
fn every_clause_reaches_the_declared_text() {
    let id = ColumnDef::required("id", ColumnType::String).with_primary_key();
    let status = ColumnDef::nullable("status", ColumnType::String).with_default("'new'");
    let mut lowered = ColumnDef::nullable("lowered", ColumnType::String);
    lowered.generated_expr = Some("{}".to_string());
    let fields = converted_fields(
        &[id, status, lowered],
        &[("lowered".to_string(), "LOWER(status)".to_string())],
    );
    assert_eq!(fields[0].1, "TEXT NOT NULL PRIMARY KEY");
    assert_eq!(fields[1].1, "TEXT DEFAULT 'new'");
    assert_eq!(fields[2].1, "TEXT GENERATED ALWAYS AS (LOWER(status))");
}
