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

/// A columnar `ALTER ... ADD COLUMN` stores its column apart from the schema.
#[test]
fn an_added_column_default_is_reported() {
    let mut column = ColumnDef::nullable("wkt", nodedb_types::columnar::ColumnType::String);
    column.default = Some("ST_AsText(ST_SetSRID(ST_Point(0, 0), 910042))".into());
    let mut coll = StoredCollection::new(1, "parcels", "admin");
    coll.added_columns = vec![column];
    assert_eq!(
        collection_parts_naming(&coll, CODE),
        vec!["column 'wkt' DEFAULT"]
    );
    assert!(collection_parts_naming(&coll, 910_043).is_empty());
}

#[test]
fn trigger_function_and_procedure_srid_refs_are_reported() {
    use crate::control::security::catalog::function_types::{
        FunctionLanguage, FunctionParam, FunctionSecurity, FunctionVolatility,
    };
    use crate::control::security::catalog::procedure_types::{
        ParamDirection, ProcedureParam, ProcedureRoutability,
    };
    use crate::control::security::catalog::trigger_types::{
        TriggerBatchMode, TriggerEvents, TriggerExecutionMode, TriggerGranularity, TriggerSecurity,
        TriggerTiming,
    };
    use nodedb_types::DatabaseId;

    let trigger = StoredTrigger {
        tenant_id: 1,
        database_id: DatabaseId::DEFAULT,
        name: "trg_zone".into(),
        collection: "parcels".into(),
        timing: TriggerTiming::After,
        events: TriggerEvents {
            on_insert: true,
            on_update: false,
            on_delete: false,
        },
        granularity: TriggerGranularity::Row,
        when_condition: Some("ST_SRID(ST_SetSRID(NEW.g, 910042)) > 0".into()),
        body_sql: "BEGIN INSERT INTO logs (g) VALUES ('SRID=910042;POINT(0 0)'); END".into(),
        priority: 0,
        enabled: true,
        execution_mode: TriggerExecutionMode::Async,
        security: TriggerSecurity::Definer,
        batch_mode: TriggerBatchMode::RowAtATime,
        owner: "admin".into(),
        created_at: 0,
        descriptor_version: 1,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };
    assert_eq!(trigger_parts_naming(&trigger, CODE), vec!["WHEN", "body"]);

    // A stored body that is no block holds the drop of every code, and the
    // report says why.
    let broken = StoredTrigger {
        when_condition: None,
        body_sql: "INSERT INTO logs (n) VALUES (1)".into(),
        ..trigger
    };
    assert_eq!(
        trigger_parts_naming(&broken, CODE),
        vec!["body (the scan cannot read it, so it counts as a reference)"]
    );

    let mut func = StoredFunction {
        tenant_id: 1,
        database_id: DatabaseId::DEFAULT,
        name: "fn_proj".into(),
        parameters: vec![FunctionParam {
            name: "g".into(),
            data_type: "GEOMETRY(Point, 910042)".into(),
        }],
        return_type: "GEOMETRY(Point, 910042)".into(),
        body_sql: "ST_Transform(g, 910042)".into(),
        compiled_body_sql: Some("ST_SetSRID(g, 910042)".into()),
        volatility: FunctionVolatility::Immutable,
        security: FunctionSecurity::Invoker,
        language: FunctionLanguage::Sql,
        owner: "admin".into(),
        created_at: 0,
        wasm_module: None,
        wasm_hash: None,
        wasm_fuel: 0,
        wasm_memory: 0,
        dependencies: Vec::new(),
        descriptor_version: 1,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };
    assert_eq!(
        function_parts_naming(&func, CODE),
        vec!["parameter 'g' type", "return type", "body", "compiled body",]
    );

    func.parameters.clear();
    func.return_type = "TEXT".into();
    func.compiled_body_sql = None;
    func.body_sql =
        "BEGIN IF g IS NULL THEN RETURN g; END IF; RETURN ST_Transform(g, 910042); END".into();
    assert_eq!(function_parts_naming(&func, CODE), vec!["body"]);
    assert!(function_parts_naming(&func, 910_043).is_empty());

    // A WASM function stores no SQL body.
    func.language = FunctionLanguage::Wasm;
    func.body_sql = String::new();
    assert!(function_parts_naming(&func, CODE).is_empty());

    let proc = StoredProcedure {
        tenant_id: 1,
        database_id: DatabaseId::DEFAULT,
        name: "sp_log".into(),
        parameters: vec![ProcedureParam {
            name: "p".into(),
            data_type: "GEOMETRY(Point, 910042)".into(),
            direction: ParamDirection::In,
        }],
        body_sql: "BEGIN INSERT INTO logs (g) VALUES ('SRID=910042;POINT(1 2)'); END".into(),
        max_iterations: 10,
        timeout_secs: 5,
        routability: ProcedureRoutability::MultiCollection,
        owner: "admin".into(),
        created_at: 0,
        descriptor_version: 1,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };
    assert_eq!(
        procedure_parts_naming(&proc, CODE),
        vec!["parameter 'p' type", "body"]
    );
}
