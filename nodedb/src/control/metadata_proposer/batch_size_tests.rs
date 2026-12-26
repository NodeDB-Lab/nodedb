// SPDX-License-Identifier: BUSL-1.1

use super::*;

#[test]
fn a_batch_at_the_limit_passes_and_one_byte_over_is_refused() {
    check_batch_len(0).expect("an empty batch passes");
    check_batch_len(MAX_METADATA_BATCH_BYTES).expect("a batch at the limit passes");
    let err = check_batch_len(MAX_METADATA_BATCH_BYTES + 1).expect_err("over the limit");
    assert!(
        matches!(err, crate::Error::ExecutionLimitExceeded { .. }),
        "{err:?}"
    );
    let message = err.to_string();
    assert!(
        message.contains(&(MAX_METADATA_BATCH_BYTES + 1).to_string()),
        "{message}"
    );
    assert!(
        message.contains(&MAX_METADATA_BATCH_BYTES.to_string()),
        "{message}"
    );
    assert!(message.contains("smaller statements"), "{message}");
}

/// The check measures the encoded entry, framing included.
#[test]
fn an_encoded_batch_over_the_limit_is_refused() {
    let small = MetadataEntry::Batch {
        entries: vec![MetadataEntry::CatalogDdl {
            payload: vec![0; 1024],
        }],
    };
    refuse_oversized_batch(&small).expect("a small batch passes");

    let large = MetadataEntry::Batch {
        entries: vec![MetadataEntry::CatalogDdl {
            payload: vec![0; MAX_METADATA_BATCH_BYTES],
        }],
    };
    let err = refuse_oversized_batch(&large).expect_err("the framing passes the limit");
    assert!(
        matches!(err, crate::Error::ExecutionLimitExceeded { .. }),
        "{err:?}"
    );
}

/// A service account whose name alone passes the limit.
fn oversized_user(
    state: &crate::control::state::SharedState,
) -> crate::control::catalog_entry::CatalogEntry {
    let name = "u".repeat(MAX_METADATA_BATCH_BYTES + 1);
    let user = state
        .credentials
        .prepare_new_service_account(
            &name,
            crate::types::TenantId::new(1),
            vec![crate::control::security::identity::Role::ReadOnly],
            Vec::new(),
        )
        .expect("build the user");
    crate::control::catalog_entry::CatalogEntry::PutUser(Box::new(user))
}

/// The refusal names the batch cap, and the user never reached the catalog.
fn assert_refused_unproposed(state: &crate::control::state::SharedState, err: crate::Error) {
    assert!(
        matches!(err, crate::Error::ExecutionLimitExceeded { .. }),
        "{err:?}"
    );
    assert!(err.to_string().contains("metadata batch"), "{err}");
    let name = "u".repeat(MAX_METADATA_BATCH_BYTES + 1);
    assert!(
        state
            .credentials
            .catalog()
            .get_user(&name)
            .expect("read the catalog")
            .is_none(),
        "nothing was proposed"
    );
}

/// A statement's batch over the limit is refused before it proposes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_batch_over_the_limit_proposes_nothing() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = std::sync::Arc::clone(&cluster.state);
    let entry = oversized_user(&state);

    let refused = super::super::propose_catalog_batch_async(&state, |_| Ok(vec![entry]))
        .await
        .err()
        .expect("the batch passes the limit");

    assert_refused_unproposed(&state, refused);
    cluster.shutdown().await;
}

/// A transaction's buffered DDL over the limit is refused at COMMIT before it
/// reserves anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_batch_over_the_limit_proposes_nothing() {
    use crate::control::server::shared::session::commit_test_support::commit_buffered_ddl;
    use crate::control::server::shared::session::{conn_scope, ddl_buffer};

    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = std::sync::Arc::clone(&cluster.state);
    let entry = oversized_user(&state);

    let committed = conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(ddl_buffer::try_buffer(entry), "the transaction buffers");
        commit_buffered_ddl(&state).await
    })
    .await;

    assert_refused_unproposed(&state, committed.expect_err("the batch passes the limit"));
    cluster.shutdown().await;
}
