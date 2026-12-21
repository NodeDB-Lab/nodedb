use std::sync::Arc;

use nodedb_physical::physical_plan::CrdtOp;
use nodedb_types::{CloneOrigin, CloneStatus, Lsn, TenantId};

use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::control::state::SharedState;
use crate::wal::WalManager;

use super::*;

const CLONE: &str = "widgets";
const SOURCE: &str = "widgets_source";

/// State whose catalog holds `CLONE` as a `Shadowed` clone of `SOURCE`.
///
/// `clone_created_at` is `ZERO` so any query LSN the resolver derives is at
/// or after it — otherwise the read will resolve as pre-dating the clone
/// and never reach the rewrite this test is about.
fn shadowed_clone_fixture(tenant_id: TenantId) -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");

    let mut clone = StoredCollection::stamped_for_test(tenant_id.as_u64(), CLONE, "owner");
    clone.cloned_from = Some(CloneOrigin {
        source_database: DatabaseId::DEFAULT,
        source_collection: SOURCE.to_string(),
        as_of_lsn: Lsn::new(u64::MAX),
        clone_created_at: Lsn::ZERO,
        kv_surrogate_ceiling: None,
    });
    clone.clone_status = CloneStatus::Shadowed;
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &clone)
        .expect("store the shadowed clone descriptor");

    (state, dir)
}

/// The door reaches the clone-read hook.
///
/// A CRDT document read over a `Shadowed` clone has no sound source-side
/// rewrite, so the hook refuses it by name rather than answering out of the
/// target — which holds post-clone writes alone. No fake responder is registered: reaching a dispatch at all
/// will fail the assertion below.
#[tokio::test]
async fn a_shadowed_clone_read_is_refused_by_the_clone_read_hook() {
    let tenant_id = TenantId::new(1);
    let (state, _dir) = shadowed_clone_fixture(tenant_id);
    let identity = AuthenticatedIdentity::new_regular(
        1,
        "alice",
        tenant_id,
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    );

    let plan = PhysicalPlan::Crdt(CrdtOp::Read {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, CLONE),
        document_id: "doc-1".to_string(),
    });
    let error = dispatch_authorized_read(&state, &identity, DatabaseId::DEFAULT, CLONE, plan)
        .await
        .expect_err("a shadowed-clone read with no source rewrite must be refused");

    assert!(
        error
            .message
            .contains("cannot be read through an unmaterialized clone"),
        "the refusal must come from the clone-read hook, got: {}",
        error.message
    );
}
