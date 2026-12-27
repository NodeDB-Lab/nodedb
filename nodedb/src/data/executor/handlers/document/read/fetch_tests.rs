use std::collections::HashMap;

use nodedb_physical::physical_plan::{EnforcementOptions, StorageMode};
use nodedb_types::{Surrogate, Value, VectorPrimaryConfig};

use super::*;
use crate::bridge::envelope::Status;
use crate::bridge::scan_filter::FilterOp;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::document::write::RegisterDocumentCollectionParams;
use crate::data::executor::handlers::vector_direct_test_rows::{COLLECTION, FIELD, TID, seed};

/// Register `COLLECTION` as `primary='vector'` on `FIELD`, then store one
/// row with `owner = 'a'` and the vector `[1, 0, 0]`.
fn register_and_seed(core: &mut CoreLoop) {
    let task = make_default_task();
    let config = VectorPrimaryConfig {
        vector_field: FIELD.to_string(),
        dim: 3,
        ..VectorPrimaryConfig::default()
    };
    let resp = core.execute_register_document_collection(
        &task,
        RegisterDocumentCollectionParams {
            tid: TID,
            collection: COLLECTION,
            indexes: &[],
            crdt_enabled: false,
            storage_mode: &StorageMode::Schemaless,
            enforcement: &EnforcementOptions::default(),
            bitemporal: false,
            conflict_policy: None,
            timeseries: None,
            vector_primary: Some(&config),
            vector_fields: &[],
            declared_columns: &[],
            declared_key: None,
            text_fields: &nodedb_physical::physical_plan::TextFieldSet::default(),
            incarnation: nodedb_types::Hlc::ZERO,
            digest: 0,
            added_columns: &[],
            pending: None,
        },
    );
    assert_eq!(resp.status, Status::Ok, "register: {:?}", resp.error_code);
    seed(core, Surrogate::new(7));
}

fn owner_is(owner: &str) -> Vec<ScanFilter> {
    vec![ScanFilter {
        field: "owner".into(),
        op: FilterOp::Eq,
        value: Value::String(owner.into()),
        clauses: Vec::new(),
        expr: None,
    }]
}

fn fetch(core: &mut CoreLoop, mode: &DocScanMode, filters: &[ScanFilter]) -> FetchedRows {
    let task = make_default_task();
    core.document_scan_fetch(
        &task,
        TID,
        DocFetchParams {
            collection: COLLECTION,
            mode,
            limit: usize::MAX,
            offset: 0,
            rls_predicates: &[],
            filter_predicates: filters,
            strict_schema: None,
            full_fetch: false,
            prefilter: None,
        },
    )
    .expect("fetch")
}

fn fields(body: &[u8]) -> HashMap<String, Value> {
    match nodedb_types::decode_object(body).expect("decode row") {
        Value::Object(map) => map,
        other => panic!("a row is a map: {other:?}"),
    }
}

/// A read at a cut (`AS OF`, a pinned cut, a transaction snapshot)
/// renders a sidecar row as the current read does: values,
/// never `[tag, payload]` arrays, with the row's vector under its field.
/// A filter on a sidecar column matches at the cut as it does currently.
#[test]
fn a_cut_read_renders_sidecar_rows_as_the_current_read_does() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_and_seed(&mut core);

    let current = fetch(&mut core, &DocScanMode::Current, &owner_is("a"));
    assert_eq!(current.rows.len(), 1);
    assert!(current.effective_schema.is_none());
    let row = fields(&current.rows[0].1);
    assert_eq!(row.get("owner"), Some(&Value::String("a".into())));
    assert!(
        matches!(row.get(FIELD), Some(Value::Array(v)) if v.len() == 3),
        "the row reads with its vector: {row:?}"
    );

    for merge_overlay in [false, true] {
        let cut = DocScanMode::AsOf {
            system_as_of: Some(i64::MAX),
            valid_at_ms: None,
            merge_overlay,
        };
        let at_cut = fetch(&mut core, &cut, &owner_is("a"));
        assert!(at_cut.effective_schema.is_none());
        assert_eq!(at_cut.rows.len(), 1);
        assert_eq!(at_cut.rows[0].0, current.rows[0].0);
        assert_eq!(
            fields(&at_cut.rows[0].1),
            row,
            "a cut read returns the current read's row"
        );
        assert!(fetch(&mut core, &cut, &owner_is("b")).rows.is_empty());
    }
}

/// An all-versions read renders each sidecar version to its values and
/// adds the synthetic system-time column.
#[test]
fn an_all_versions_read_renders_sidecar_versions() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_and_seed(&mut core);

    let audit = fetch(
        &mut core,
        &DocScanMode::AllVersions { valid_at_ms: None },
        &owner_is("a"),
    );
    assert_eq!(audit.rows.len(), 1);
    let row = fields(&audit.rows[0].1);
    assert_eq!(row.get("owner"), Some(&Value::String("a".into())));
    assert!(row.contains_key("_ts_system"), "{row:?}");
}

#[test]
fn an_all_versions_scan_over_the_byte_budget_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_and_seed(&mut core);
    core.query_tuning.max_scan_result_bytes = 1;

    let task = make_default_task();
    let err = core
        .document_scan_fetch(
            &task,
            TID,
            DocFetchParams {
                collection: COLLECTION,
                mode: &DocScanMode::AllVersions { valid_at_ms: None },
                limit: usize::MAX,
                offset: 0,
                rls_predicates: &[],
                filter_predicates: &[],
                strict_schema: None,
                full_fetch: false,
                prefilter: None,
            },
        )
        .err()
        .expect("1-byte budget must fail AllVersions scan");
    assert!(
        matches!(
            err,
            crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::ResourcesExhausted)
        ),
        "expected ResourcesExhausted, got {err:?}"
    );
}
