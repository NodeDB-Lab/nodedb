use nodedb_physical::physical_plan::{TextOp, TextScoreSpec};
use nodedb_types::{DatabaseId, QualifiedCollection};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::redaction::{
    RedactionMode, RedactionPolicy, RedactionRule, RedactionStore,
};
use crate::types::TenantId;

const TENANT: u64 = 1;

fn store_with_rule(collection: &str, role: &str, field: &str) -> RedactionStore {
    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: format!("{collection}_{role}_{field}"),
        tenant_id: TENANT,
        collection: collection.into(),
        display_collection: collection.into(),
        for_role: role.into(),
        rules: vec![RedactionRule {
            field: field.into(),
            mode: RedactionMode::Mask("***".into()),
        }],
    });
    store
}

fn auth_with_role(role: &str) -> AuthContext {
    use crate::control::security::identity::{
        AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
    };
    let identity = AuthenticatedIdentity::new_regular(
        42,
        "alice",
        TenantId::new(TENANT),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );
    let mut auth = AuthContext::from_identity(&identity, "s_test".into());
    auth.roles = vec![role.to_string()];
    auth
}

fn check(plan: &PhysicalPlan, store: &RedactionStore) -> crate::Result<()> {
    super::super::refuse_unredactable_plan(
        plan,
        TenantId::new(TENANT),
        DatabaseId::DEFAULT,
        &auth_with_role("support"),
        store,
    )
}

fn users() -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, "users")
}

fn search(field: Option<&str>, scores: Vec<TextScoreSpec>) -> PhysicalPlan {
    PhysicalPlan::Text(TextOp::Search {
        collection: users(),
        field: field.map(str::to_string),
        query: "123".into(),
        top_k: 10,
        mode: nodedb_types::text_search::QueryMode::And,
        fuzzy: false,
        prefilter: None,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        scores,
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

fn score(field: Option<&str>) -> TextScoreSpec {
    TextScoreSpec {
        field: field.map(str::to_string),
        query: "123".into(),
        mode: nodedb_types::text_search::QueryMode::And,
        fuzzy: false,
        alias: "s".into(),
    }
}

fn assert_refused(result: crate::Result<()>) {
    assert!(
        matches!(result, Err(crate::Error::RejectedAuthz { .. })),
        "expected a RejectedAuthz refusal, got {result:?}"
    );
}

/// `WHERE text_match(ssn, …)` selects rows by the stored `ssn`.
#[test]
fn text_match_on_a_redacted_column_is_refused() {
    let store = store_with_rule("users", "support", "ssn");
    assert_refused(check(&search(Some("ssn"), Vec::new()), &store));
    assert!(check(&search(Some("bio"), Vec::new()), &store).is_ok());
}

/// `bm25_score(ssn, …)` derives a number from the stored `ssn`, in a
/// search and in a score scan.
#[test]
fn bm25_score_on_a_redacted_column_is_refused() {
    let store = store_with_rule("users", "support", "ssn");
    assert_refused(check(
        &search(Some("bio"), vec![score(Some("ssn"))]),
        &store,
    ));
    let scan = PhysicalPlan::Text(TextOp::BM25ScoreScan {
        collection: users(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        scores: vec![score(Some("ssn"))],
        bound: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert_refused(check(&scan, &store));
}

/// The whole-document index reads every text column.
#[test]
fn whole_document_match_is_refused_under_any_rule() {
    let store = store_with_rule("users", "support", "ssn");
    assert_refused(check(&search(None, Vec::new()), &store));
    let phrase = PhysicalPlan::Text(TextOp::PhraseSearch {
        collection: users(),
        field: None,
        terms: vec!["a".into(), "b".into()],
        top_k: 10,
        prefilter: None,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        scores: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert_refused(check(&phrase, &store));
}

/// A role the policy does not name reads the column.
#[test]
fn a_role_without_the_rule_is_not_refused() {
    let store = store_with_rule("users", "analyst", "ssn");
    assert!(check(&search(Some("ssn"), vec![score(None)]), &store).is_ok());
}
