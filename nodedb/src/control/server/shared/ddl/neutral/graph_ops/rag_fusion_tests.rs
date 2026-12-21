use super::*;
use crate::control::security::catalog::{IndexKind, IndexRecordState, StoredIndexRecord};
use crate::control::security::credential::CredentialStore;

const TENANT: u64 = 1;

fn seed(catalog: &SystemCatalog, name: &str, field: &str, state: IndexRecordState) {
    catalog
        .put_index_record(&StoredIndexRecord {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant_id: TENANT,
            name: name.to_string(),
            kind: IndexKind::FullText,
            collection: "docs".to_string(),
            fields: vec![field.to_string()],
            is_active: true,
            state,
            analyzer: None,
            fuzzy_default: None,
        })
        .expect("seed index record");
}

fn bm25_on(field: &str) -> FusionParams {
    FusionParams {
        bm25_query: Some("rust".to_string()),
        bm25_field: Some(field.to_string()),
        rrf_k_triple: Some((60.0, 60.0, 60.0)),
        ..FusionParams::default()
    }
}

fn check(catalog: &SystemCatalog, params: &FusionParams) -> Result<(), DdlError> {
    let resolved = resolve_rrf_and_bm25(params)?;
    check_bm25_leg(
        catalog,
        DatabaseId::DEFAULT,
        TENANT,
        "docs",
        params,
        resolved.triple,
    )
}

/// The BM25 leg reads only a field a ready full-text index serves.
#[test]
fn the_bm25_leg_needs_a_ready_index_on_its_field() {
    let store = CredentialStore::new().expect("credential store");
    let catalog = store.catalog();
    seed(catalog, "ft_title", "title", IndexRecordState::Ready);
    seed(catalog, "ft_body", "body", IndexRecordState::Building);

    assert!(check(catalog, &bm25_on("title")).is_ok());
    let building = check(catalog, &bm25_on("body")).expect_err("a Building index");
    assert_eq!(building.sqlstate, "55000", "{}", building.message);
    let undeclared = check(catalog, &bm25_on("ghost")).expect_err("no index");
    assert_eq!(undeclared.sqlstate, "42703", "{}", undeclared.message);
}

/// Omitting RRF_K with BM25 defaults to three-source constants and still checks the index.
#[test]
fn bm25_without_rrf_k_defaults_triple_and_checks_index() {
    let store = CredentialStore::new().expect("credential store");
    let catalog = store.catalog();
    seed(catalog, "ft_title", "title", IndexRecordState::Ready);

    let mut ok_params = bm25_on("title");
    ok_params.rrf_k_triple = None;
    let resolved = resolve_rrf_and_bm25(&ok_params).expect("default triple");
    assert_eq!(resolved.triple, Some((60.0, 60.0, 60.0)));
    assert!(check(catalog, &ok_params).is_ok());

    let mut bad_field = bm25_on("ghost");
    bad_field.rrf_k_triple = None;
    let err = check(catalog, &bad_field).expect_err("missing index refused");
    assert_eq!(err.sqlstate, "42703", "{}", err.message);
    assert!(check(catalog, &FusionParams::default()).is_ok());
}

/// Partial BM25 clauses and non-positive RRF_K values are refused.
#[test]
fn partial_bm25_and_invalid_rrf_k_are_refused() {
    let missing_on = FusionParams {
        bm25_query: Some("rust".to_string()),
        ..FusionParams::default()
    };
    assert_eq!(
        resolve_rrf_and_bm25(&missing_on).unwrap_err().sqlstate,
        "42601"
    );

    let two_k_with_bm25 = FusionParams {
        bm25_query: Some("rust".to_string()),
        bm25_field: Some("title".to_string()),
        rrf_k: Some((60.0, 35.0)),
        ..FusionParams::default()
    };
    assert_eq!(
        resolve_rrf_and_bm25(&two_k_with_bm25).unwrap_err().sqlstate,
        "22023"
    );

    for bad in [
        FusionParams {
            rrf_k: Some((-1.0, 35.0)),
            ..FusionParams::default()
        },
        FusionParams {
            rrf_k: Some((0.0, 35.0)),
            ..FusionParams::default()
        },
        FusionParams {
            rrf_k: Some((f64::NAN, 35.0)),
            ..FusionParams::default()
        },
        FusionParams {
            rrf_k_triple: Some((60.0, f64::INFINITY, 35.0)),
            ..FusionParams::default()
        },
    ] {
        assert_eq!(resolve_rrf_and_bm25(&bad).unwrap_err().sqlstate, "22023");
    }
}
