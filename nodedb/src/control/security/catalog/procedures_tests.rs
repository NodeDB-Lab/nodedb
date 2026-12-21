use super::*;
use crate::control::security::catalog::procedure_types::{
    ParamDirection, ProcedureParam, ProcedureRoutability,
};

fn catalog() -> SystemCatalog {
    let dir = tempfile::tempdir().unwrap();
    SystemCatalog::open(&dir.path().join("system.redb")).unwrap()
}

fn procedure(database_id: DatabaseId, body_sql: &str) -> StoredProcedure {
    StoredProcedure {
        tenant_id: 1,
        database_id,
        name: "same_name".into(),
        parameters: vec![ProcedureParam {
            name: "x".into(),
            data_type: "INT".into(),
            direction: ParamDirection::In,
        }],
        body_sql: body_sql.into(),
        max_iterations: 1_000_000,
        timeout_secs: 60,
        routability: ProcedureRoutability::MultiCollection,
        owner: "admin".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: Default::default(),
    }
}

#[test]
fn procedures_are_isolated_by_database() {
    let catalog = catalog();
    let db1 = DatabaseId::new(1);
    let db2 = DatabaseId::new(2);
    catalog
        .put_procedure(&procedure(db1, "BEGIN SELECT 1; END"))
        .unwrap();
    catalog
        .put_procedure(&procedure(db2, "BEGIN SELECT 2; END"))
        .unwrap();

    assert_eq!(
        catalog
            .get_procedure_in_database(db1, 1, "same_name")
            .unwrap()
            .unwrap()
            .body_sql,
        "BEGIN SELECT 1; END"
    );
    assert_eq!(
        catalog
            .get_procedure_in_database(db2, 1, "same_name")
            .unwrap()
            .unwrap()
            .body_sql,
        "BEGIN SELECT 2; END"
    );
    assert_eq!(
        catalog.load_procedures_in_database(db1, 1).unwrap().len(),
        1
    );
    assert_eq!(
        catalog.load_procedures_in_database(db2, 1).unwrap().len(),
        1
    );
    assert!(
        catalog
            .delete_procedure_in_database(db1, 1, "same_name")
            .unwrap()
    );
    assert!(
        catalog
            .get_procedure_in_database(db1, 1, "same_name")
            .unwrap()
            .is_none()
    );
    assert!(
        catalog
            .get_procedure_in_database(db2, 1, "same_name")
            .unwrap()
            .is_some()
    );
}
