use super::*;
use crate::control::security::catalog::collection_constraints::{
    CheckConstraintDef, FieldDefinition,
};

const CODE: u32 = 910_042;

fn field(name: &str, value_expr: &str, generated: bool) -> FieldDefinition {
    FieldDefinition {
        name: name.into(),
        field_type: String::new(),
        default_expr: String::new(),
        value_expr: value_expr.into(),
        assert_expr: String::new(),
        readonly: false,
        sequence_name: None,
        is_generated: generated,
        generated_deps: Vec::new(),
    }
}

fn check(name: &str, sql: &str) -> CheckConstraintDef {
    CheckConstraintDef {
        name: name.into(),
        check_sql: sql.into(),
        has_subquery: false,
    }
}

#[test]
fn every_srid_role_is_reported() {
    let (tree, _) = nodedb_query::expr_parse::parse_generated_expr("ST_Transform(geom, 910042)")
        .expect("parses");
    let mut coll = StoredCollection::new(1, "parcels", "admin");
    coll.fields = vec![("site".into(), "GEOMETRY(Point, 910042)".into())];
    coll.field_defs = vec![
        field(
            "geom_local",
            &sonic_rs::to_string(&tree).expect("encodes"),
            true,
        ),
        field("label", "'parcel'", false),
    ];
    coll.check_constraints = vec![check("in_zone", "ST_SRID(ST_SetSRID(NEW.g, 910042)) > 0")];
    coll.type_guards = vec![nodedb_types::TypeGuardFieldDef {
        field: "origin".into(),
        type_expr: "GEOMETRY".into(),
        required: false,
        check_expr: None,
        default_expr: Some("'SRID=910042;POINT(0 0)'".into()),
        value_expr: None,
    }];
    assert_eq!(
        collection_parts_naming(&coll, CODE),
        vec![
            "field 'site' type".to_string(),
            "field 'geom_local' generated column".to_string(),
            "type guard 'origin' DEFAULT".to_string(),
            "CHECK constraint 'in_zone'".to_string(),
        ]
    );
    assert!(collection_parts_naming(&coll, 910_043).is_empty());
}

/// The code as a plain number holds nothing: the drop proceeds.
#[test]
fn the_same_number_in_another_role_is_not_a_reference() {
    let mut coll = StoredCollection::new(1, "ledger", "admin");
    coll.check_constraints = vec![
        check("small", "NEW.amount < 910042"),
        check("srid_is", "ST_SRID(NEW.g) = 910042"),
    ];
    coll.field_defs = vec![field("limit", "910042", false)];
    assert!(collection_parts_naming(&coll, CODE).is_empty());
}
