use super::*;

use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::control::security::metering::quota::QuotaManager;
use crate::control::security::risk::{RiskConfig, RiskScorer};
use crate::control::security::scope::grant::ScopeGrantStore;
use crate::types::TenantId;

fn identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        42,
        "alice",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    )
}

/// The whole point of the type: the address the gate reads and the
/// address the scope was scored against are the same string.
#[test]
fn the_bound_address_is_the_one_the_scope_was_scored_against() {
    let identity = identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::new(RiskConfig {
        enabled: true,
        allow_threshold: 1.0,
        deny_threshold: 2.0,
        ..Default::default()
    });
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let request =
        ClientRequestScope::for_database(&identity, stores, DatabaseId::new(4), "10.0.0.1:5432")
            .expect("resolve client request scope");

    assert_eq!(request.peer_addr(), "10.0.0.1:5432");
    assert!(
        request.scope().auth().risk_score.is_some(),
        "the bound address must have reached the risk scorer"
    );
    assert_eq!(request.scope().database_id(), DatabaseId::new(4));
    assert_eq!(
        request.scope().auth().database_id,
        Some(DatabaseId::new(4)),
        "for_database must still stamp both database fields in lockstep"
    );
}

#[test]
fn into_resolved_scope_keeps_the_resolved_scope() {
    let identity = identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let scope =
        ClientRequestScope::for_database(&identity, stores, DatabaseId::new(9), "10.0.0.1:5432")
            .expect("resolve client request scope")
            .into_resolved_scope();

    assert_eq!(scope.database_id(), DatabaseId::new(9));
}
