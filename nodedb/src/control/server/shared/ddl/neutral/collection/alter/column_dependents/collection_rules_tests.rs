// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{DatabaseId, TypeGuardFieldDef, VectorPrimaryConfig};

use super::super::guard::ColumnOperation;
use super::*;
use crate::control::security::catalog::{BalancedConstraintDef, EventDefinition, StoredCollection};

fn collection() -> StoredCollection {
    StoredCollection::new(1, "items", "owner")
}

fn schema() -> StrictSchema {
    StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("code", ColumnType::String),
        ColumnDef::nullable("free", ColumnType::String),
    ])
    .expect("schema")
}

/// Run `rule` for a change of `column` on `coll`.
fn held(
    coll: &StoredCollection,
    column: &str,
    rule: fn(&ColumnChange<'_>) -> Option<Dependent>,
) -> Option<String> {
    let schema = schema();
    let change = ColumnChange {
        database_id: DatabaseId::new(1),
        tenant_id: 1,
        coll,
        schema: &schema,
        column,
        operation: ColumnOperation::Drop,
    };
    rule(&change).map(|dependent| dependent.what)
}

fn field_def(name: &str) -> FieldDefinition {
    FieldDefinition {
        name: name.into(),
        field_type: String::new(),
        default_expr: String::new(),
        value_expr: String::new(),
        assert_expr: String::new(),
        readonly: false,
        sequence_name: None,
        is_generated: false,
        generated_deps: Vec::new(),
    }
}

#[test]
fn a_field_definition_holds_its_column_only_through_a_clause() {
    let mut coll = collection();
    coll.field_defs = vec![field_def("code")];
    assert_eq!(held(&coll, "code", computed_dependent), None);

    coll.field_defs[0].readonly = true;
    assert_eq!(
        held(&coll, "code", computed_dependent).as_deref(),
        Some("field definition 'code'")
    );
}

#[test]
fn another_field_definition_holds_a_column_it_reads() {
    let mut coll = collection();
    let mut def = field_def("label");
    def.assert_expr = "code <> ''".into();
    coll.field_defs = vec![def];
    assert!(held(&coll, "code", computed_dependent).is_some());
    assert_eq!(held(&coll, "free", computed_dependent), None);
}

#[test]
fn a_type_guard_holds_its_field_and_the_columns_it_reads() {
    let mut coll = collection();
    coll.type_guards = vec![TypeGuardFieldDef {
        field: "label".into(),
        type_expr: "STRING".into(),
        required: false,
        check_expr: Some("code <> ''".into()),
        default_expr: None,
        value_expr: None,
    }];
    assert!(held(&coll, "code", computed_dependent).is_some());
    assert!(held(&coll, "label", computed_dependent).is_some());
    assert_eq!(held(&coll, "free", computed_dependent), None);
}

#[test]
fn an_event_holds_a_column_its_text_names() {
    let mut coll = collection();
    coll.event_defs = vec![EventDefinition {
        name: "ev".into(),
        collection: "items".into(),
        when_condition: "INSERT".into(),
        then_action: "UPDATE items SET code = 'seen' WHERE id = $document_id".into(),
    }];
    assert_eq!(
        held(&coll, "code", computed_dependent).as_deref(),
        Some("event 'ev'")
    );
    assert_eq!(held(&coll, "free", computed_dependent), None);
}

#[test]
fn a_balanced_declaration_holds_its_columns() {
    let mut coll = collection();
    coll.balanced = Some(BalancedConstraintDef {
        group_key_column: "code".into(),
        debit_value: "DEBIT".into(),
        credit_value: "CREDIT".into(),
        amount_column: "amount".into(),
        entry_type_column: "entry_type".into(),
    });
    for column in ["code", "amount", "entry_type"] {
        assert!(held(&coll, column, declaration_dependent).is_some());
    }
    assert_eq!(held(&coll, "free", declaration_dependent), None);
}

#[test]
fn a_vector_primary_configuration_holds_its_vector_field() {
    let mut coll = collection();
    coll.vector_primary = Some(VectorPrimaryConfig {
        vector_field: "code".into(),
        ..VectorPrimaryConfig::default()
    });
    assert!(held(&coll, "code", declaration_dependent).is_some());
    assert_eq!(held(&coll, "free", declaration_dependent), None);
}
