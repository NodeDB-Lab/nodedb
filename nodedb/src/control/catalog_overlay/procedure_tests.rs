use super::*;
use crate::control::security::catalog::procedure_types::{
    ParamDirection, ProcedureParam, ProcedureRoutability,
};
use crate::control::server::shared::session::{conn_scope, ddl_buffer};

fn stored(name: &str) -> StoredProcedure {
    StoredProcedure {
        tenant_id: 1,
        database_id: DatabaseId::DEFAULT,
        name: name.to_owned(),
        parameters: vec![ProcedureParam {
            name: "x".into(),
            data_type: "INT".into(),
            direction: ParamDirection::In,
        }],
        body_sql: "BEGIN SELECT 1; END".into(),
        max_iterations: 1_000_000,
        timeout_secs: 60,
        routability: ProcedureRoutability::MultiCollection,
        owner: "alice".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: Default::default(),
    }
}

fn put(name: &str) -> CatalogEntry {
    CatalogEntry::PutProcedure(Box::new(stored(name)))
}

fn delete(name: &str) -> CatalogEntry {
    CatalogEntry::DeleteProcedure {
        database_id: DatabaseId::DEFAULT,
        tenant_id: 1,
        name: name.to_owned(),
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    }
}

fn resolve(name: &str, committed: Option<StoredProcedure>) -> Option<StoredProcedure> {
    resolve_procedure(DatabaseId::DEFAULT, 1, name, committed)
}

#[tokio::test]
async fn a_buffered_create_is_visible_to_the_same_transaction() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(ddl_buffer::try_buffer(put("proc_a")));
        let resolved = resolve("proc_a", None).expect("buffered create resolves");
        assert_eq!(resolved.name, "proc_a");
    })
    .await;
}

#[tokio::test]
async fn create_then_drop_in_one_transaction_resolves_to_nothing() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        ddl_buffer::try_buffer(put("proc_a"));
        ddl_buffer::try_buffer(delete("proc_a"));
        assert!(resolve("proc_a", None).is_none());
    })
    .await;
}
