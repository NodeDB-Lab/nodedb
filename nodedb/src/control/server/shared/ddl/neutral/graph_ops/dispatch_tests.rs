use std::sync::Arc;

use nodedb_sql::ddl_ast::{GraphEdgeId, GraphEdgeSpec, GraphProperties};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::control::server::shared::session::DetachedTxnScope;
use crate::types::TenantId;
use crate::wal::WalManager;

fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("dispatch-authz.wal")).expect("wal"),
    );
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (dir, state)
}

fn readonly_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        10,
        "reader",
        TenantId::new(1),
        AuthMethod::Trust,
        vec![Role::ReadOnly],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    )
}

#[tokio::test]
async fn insert_edge_authorizes_before_parsing_properties() {
    let (_dir, state) = test_state();
    let identity = readonly_identity();
    let txn_scope = DetachedTxnScope::new();
    let txn_ctx = txn_scope.ctx();

    for properties in [
        GraphProperties::Object("{ invalid: ".to_owned()),
        GraphProperties::Quoted("{not-json".to_owned()),
    ] {
        let stmt = NodedbStatement::Graph(GraphStmt::GraphInsertEdge {
            collection: "g".to_owned(),
            edges: vec![GraphEdgeSpec {
                src: "a".to_owned(),
                dst: "b".to_owned(),
                label: "KNOWS".to_owned(),
                id: GraphEdgeId::Default,
                weight: None,
                properties,
                valid_from_ms: None,
                valid_until_ms: None,
            }],
        });
        let err = dispatch_graph(&state, &identity, DatabaseId::DEFAULT, stmt, &txn_ctx)
            .await
            .expect("GraphInsertEdge must be handled")
            .expect_err("readonly caller must be refused before PROPERTIES parsing");
        assert_eq!(err.sqlstate, "42501", "got error: {}", err.message);
    }
}
