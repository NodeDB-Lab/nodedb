use super::*;
use nodedb_physical::physical_plan::{StorageConversion, StorageMode};
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{CollectionType, Hlc};

fn guard(field: &str, check: Option<&str>) -> TypeGuardFieldDef {
    TypeGuardFieldDef {
        field: field.to_string(),
        type_expr: "FLOAT".to_string(),
        required: false,
        check_expr: check.map(str::to_string),
        default_expr: None,
        value_expr: None,
    }
}

fn conversion(generation: u64) -> Option<StorageConversion> {
    Some(StorageConversion {
        generation,
        incarnation: Hlc::ZERO,
        source: StorageMode::Schemaless,
    })
}

/// A guarded schemaless collection, and its conversion to a strict schema.
fn planned() -> (StoredCollection, StoredCollection) {
    let mut seen = StoredCollection::new(1, "docs", "owner");
    seen.type_guards = vec![guard("price", Some("price > 0"))];
    let mut converted = seen.clone();
    converted.collection_type = CollectionType::strict(
        StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("price", ColumnType::Float64),
        ])
        .expect("schema"),
    );
    converted.fields = vec![("price".to_string(), "FLOAT".to_string())];
    converted.storage_conversion = conversion(1);
    (seen, converted)
}

/// The rows are strict by now. A guard added meanwhile keeps its CHECK, the
/// record takes the strict type, and the client learns of the guard.
#[test]
fn a_guard_added_during_the_conversion_does_not_stop_it() {
    let (seen, converted) = planned();
    let mut row = seen.clone();
    row.type_guards.push(guard("score", Some("score >= 0")));

    let changed = finish_conversion(&mut row, &seen, converted.clone());

    assert_eq!(changed, ["the type guard on 'score'"]);
    assert_eq!(row.collection_type, converted.collection_type);
    assert_eq!(row.storage_conversion, conversion(1));
    assert!(row.type_guards.is_empty());
    let checks: Vec<&str> = row
        .check_constraints
        .iter()
        .map(|check| check.name.as_str())
        .collect();
    assert_eq!(checks, ["_guard_price", "_guard_score"]);
}

/// A change the conversion does not decide stays and is not reported.
#[test]
fn a_change_the_conversion_does_not_read_stays() {
    let (seen, converted) = planned();
    let mut row = seen.clone();
    row.retention_period = Some("7 days".to_string());
    row.descriptor_version = seen.descriptor_version + 1;

    let changed = finish_conversion(&mut row, &seen, converted.clone());

    assert!(changed.is_empty(), "{changed:?}");
    assert_eq!(row.retention_period.as_deref(), Some("7 days"));
    assert_eq!(row.fields, converted.fields);
}

/// A later conversion finished first. This one does not write over it.
#[test]
fn a_later_conversion_of_the_record_stays() {
    let (seen, converted) = planned();
    let mut row = seen.clone();
    row.storage_conversion = conversion(2);

    let changed = finish_conversion(&mut row, &seen, converted);

    assert!(changed.is_empty(), "{changed:?}");
    assert_eq!(row.collection_type, seen.collection_type);
    assert_eq!(row.storage_conversion, conversion(2));
    assert_eq!(row.type_guards, seen.type_guards);
}

/// A guard dropped meanwhile leaves no CHECK behind.
#[test]
fn a_guard_dropped_during_the_conversion_leaves_no_check() {
    let (seen, converted) = planned();
    let mut row = seen.clone();
    row.type_guards.clear();

    let changed = finish_conversion(&mut row, &seen, converted);

    assert_eq!(changed, ["the type guard on 'price'"]);
    assert!(row.check_constraints.is_empty());
}

/// The converted schema does not hold a column added meanwhile, so the client
/// learns of it.
#[test]
fn a_column_added_during_the_conversion_is_reported() {
    let (seen, converted) = planned();
    let mut row = seen.clone();
    row.fields.push(("rank".to_string(), "INT".to_string()));

    let changed = finish_conversion(&mut row, &seen, converted.clone());

    assert_eq!(changed, ["the column 'rank'"]);
    assert_eq!(row.fields, converted.fields);
}
