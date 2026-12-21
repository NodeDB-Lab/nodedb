use super::*;
use crate::control::security::catalog::procedure_types::ProcedureRoutability;
use crate::control::security::catalog::trigger_types::{
    TriggerBatchMode, TriggerEvents, TriggerExecutionMode, TriggerGranularity, TriggerSecurity,
    TriggerTiming,
};
use crate::control::security::catalog::{
    FunctionLanguage, FunctionSecurity, FunctionVolatility, StoredCollection, StoredFunction,
    StoredProcedure, StoredTrigger,
};

fn function(database_id: DatabaseId) -> StoredFunction {
    StoredFunction {
        tenant_id: 41,
        database_id,
        name: "same_name".into(),
        parameters: vec![],
        return_type: "INT".into(),
        body_sql: "1".into(),
        compiled_body_sql: None,
        volatility: FunctionVolatility::Immutable,
        security: FunctionSecurity::Invoker,
        language: FunctionLanguage::Sql,
        wasm_hash: None,
        wasm_module: None,
        dependencies: vec![],
        wasm_fuel: 1_000_000,
        wasm_memory: 16 * 1024 * 1024,
        owner: "tester".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

fn procedure(database_id: DatabaseId) -> StoredProcedure {
    StoredProcedure {
        tenant_id: 41,
        database_id,
        name: "same_name".into(),
        parameters: vec![],
        body_sql: "BEGIN END".into(),
        max_iterations: 1_000_000,
        timeout_secs: 60,
        routability: ProcedureRoutability::MultiCollection,
        owner: "tester".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

fn trigger(database_id: DatabaseId) -> StoredTrigger {
    StoredTrigger {
        tenant_id: 41,
        database_id,
        name: "same_name".into(),
        collection: "orders".into(),
        timing: TriggerTiming::After,
        events: TriggerEvents {
            on_insert: true,
            on_update: false,
            on_delete: false,
        },
        granularity: TriggerGranularity::Row,
        when_condition: None,
        body_sql: "BEGIN END".into(),
        priority: 0,
        enabled: true,
        execution_mode: TriggerExecutionMode::Async,
        security: TriggerSecurity::Invoker,
        batch_mode: TriggerBatchMode::BatchSafe,
        owner: "tester".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

#[test]
fn routine_descriptor_ids_preserve_selected_database() {
    let database_id = DatabaseId::new(73);
    let entries = [
        CatalogEntry::PutFunction(Box::new(function(database_id))),
        CatalogEntry::PutProcedure(Box::new(procedure(database_id))),
        CatalogEntry::PutTrigger(Box::new(trigger(database_id))),
    ];

    for entry in entries {
        let id = descriptor_id_for_implicit_clear(&entry).expect("routine descriptor id");
        assert_eq!(id.database_id, database_id.as_u64());
        assert_eq!(id.tenant_id, 41);
        assert_eq!(id.name, "same_name");
    }
}

#[test]
fn implicit_clear_collection_id_preserves_non_default_database() {
    let mut stored = StoredCollection::new(41, "orders", "owner");
    stored.database_id = DatabaseId::new(73);
    let entry = CatalogEntry::PutCollection(Box::new(stored));

    let id = descriptor_id_for_implicit_clear(&entry).expect("collection descriptor id");
    assert_eq!(id.database_id, 73);
    assert_eq!(id.tenant_id, 41);
    assert_eq!(id.kind, DescriptorKind::Collection);
    assert_eq!(id.name, "orders");
}
