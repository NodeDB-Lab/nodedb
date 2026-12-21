use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthenticatedIdentity, DatabaseSet};
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::sequence::SessionSequenceAccess;
use crate::control::server::response_shape::schema::{OutputColumn, OutputSchema};
use crate::control::server::response_shape::types::DdlColType;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};
use crate::wal::WalManager;
use nodedb_physical::physical_plan::DocumentOp;
use nodedb_types::{QualifiedCollection, SystemTimeScope};

fn strict_projection() -> OutputSchema {
    OutputSchema {
        columns: vec![
            OutputColumn {
                display_name: "id".to_string(),
                lookup_key: "id".to_string(),
                ty: DdlColType::Text,
            },
            OutputColumn {
                display_name: "val".to_string(),
                lookup_key: "val".to_string(),
                ty: DdlColType::Int8,
            },
        ],
        is_star: false,
        star: Default::default(),
        cp_computed: Vec::new(),
        declared_key: None,
    }
}

fn point_get_plan(db_id: DatabaseId) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointGet {
        collection: QualifiedCollection::new(db_id, "hdr_tbl"),
        document_id: "missing".to_string(),
        surrogate: None,
        pk_bytes: b"missing".to_vec(),
        rls_filters: Vec::new(),
        system_time: SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    })
}

#[tokio::test]
async fn fold_answer_preserves_columns_for_empty_point_get_with_projection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("fold-answer.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 8);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let identity = AuthenticatedIdentity::new_internal_service(
        1,
        "system",
        TenantId::new(1),
        Vec::new(),
        true,
        None,
        DatabaseSet::All,
    );
    let scope = RequestAuthScope::for_database(&identity, state.auth_stores(), DatabaseId::DEFAULT)
        .expect("scope");
    let sequences =
        SessionSequenceAccess::for_session(&state, None, DatabaseId::DEFAULT, identity.tenant_id);
    let plan = point_get_plan(DatabaseId::DEFAULT);
    let projection = strict_projection();

    let exec_with_cols = StatementExec {
        state: &state,
        identity: &identity,
        scope: &scope,
        output_schema: Some(&projection),
        database_id: DatabaseId::DEFAULT,
        sequences: &sequences,
    };
    let mut fold_with_cols = StatementFold::for_tasks(&[]);
    let counted = fold_with_cols
        .fold_answer(&exec_with_cols, &plan, &[], false)
        .await
        .expect("empty projected point get succeeds");
    assert_eq!(counted, Some(0));
    let answer = fold_with_cols.finish();
    assert_eq!(answer.rows.len(), 1);
    assert_eq!(answer.rows[0].columns, vec!["id", "val"]);
    assert!(answer.rows[0].rows.is_empty());

    let exec_without_cols = StatementExec {
        output_schema: None,
        ..exec_with_cols
    };
    let mut fold_without_cols = StatementFold::for_tasks(&[]);
    let unprojected = fold_without_cols
        .fold_answer(&exec_without_cols, &plan, &[], false)
        .await
        .expect("empty unprojected point get succeeds");
    assert_eq!(unprojected, None);
    let unprojected_answer = fold_without_cols.finish();
    assert!(unprojected_answer.rows.is_empty());
    assert_eq!(unprojected_answer.tag, Some(FoldedTag::Opaque));
}
