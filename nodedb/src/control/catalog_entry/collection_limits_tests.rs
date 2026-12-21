use nodedb_types::columnar::{ColumnDef, ColumnType};

use super::*;
use crate::control::server::shared::ddl::sqlstate::error_code_to_sqlstate;

fn assert_refused(stored: StoredCollection) {
    let error = check_collection_limits(&CatalogEntry::PutCollection(Box::new(stored)))
        .expect_err("refused");
    let crate::Error::DataPlane(code) = &error else {
        panic!("expected a program limit refusal, got {error:?}");
    };
    assert!(
        matches!(code, ErrorCode::ProgramLimitExceeded { .. }),
        "{code:?}"
    );
    assert_eq!(error_code_to_sqlstate(code).1, "54000");
}

fn strict(columns: Vec<ColumnDef>) -> StrictSchema {
    StrictSchema::new(columns).expect("strict schema")
}

#[test]
fn a_name_at_the_limit_passes_and_one_past_it_refuses() {
    let at = StoredCollection::new(1, &"n".repeat(MAX_COLLECTION_NAME_BYTES), "admin");
    check_stored_collection(&at).expect("a name at the limit");
    assert_refused(StoredCollection::new(
        1,
        &"n".repeat(MAX_COLLECTION_NAME_BYTES + 1),
        "admin",
    ));
}

#[test]
fn a_strict_schema_whose_witness_is_over_the_limit_refuses() {
    let name_bytes = 64 * 1024;
    let columns = (0..MAX_SCHEMA_WITNESS_BYTES / name_bytes + 1)
        .map(|index| {
            ColumnDef::nullable(
                format!("{index:08}{}", "c".repeat(name_bytes)),
                ColumnType::String,
            )
        })
        .collect();
    let mut stored = StoredCollection::new(1, "wide", "admin");
    stored.collection_type = CollectionType::strict(strict(columns));
    assert_refused(stored);
}

#[test]
fn added_columns_past_their_image_limit_refuse() {
    let mut schema = strict(vec![ColumnDef::required("id", ColumnType::Int64)]);
    let mut added = ColumnDef::nullable("note", ColumnType::String);
    let text = "d".repeat(MAX_ADDED_COLUMN_IMAGE_BYTES);
    added.default = Some(format!("'{text}'"));
    added.backfill = Some(
        nodedb_types::columnar::ColumnBackfill::from_value(&nodedb_types::Value::String(text))
            .expect("encodes"),
    );
    added.added_at_version = 2;
    schema.columns.push(added);
    schema.version = 2;
    let mut stored = StoredCollection::new(1, "grown", "admin");
    stored.collection_type = CollectionType::strict(schema.clone());
    assert_refused(stored);

    // The same default on an original column renders in every stored row
    // already, so it adds nothing to an older row.
    schema.columns[1].added_at_version = 1;
    schema.version = 1;
    let mut original = StoredCollection::new(1, "original", "admin");
    original.collection_type = CollectionType::strict(schema);
    check_stored_collection(&original).expect("an original column");
}
