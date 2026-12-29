use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use nodedb_types::{StorageKey, Surrogate};

const TID: u64 = 1;
const COLL: &str = "codes";

const DB: u64 = 0;

/// A core whose `codes` collection declares a UNIQUE index on `code`,
/// with its bridge ends kept alive.
fn unique_core(
    dir: &std::path::Path,
) -> (CoreLoop, Box<dyn std::any::Any>, Box<dyn std::any::Any>) {
    let (mut core, req, resp) = make_core_with_dir(dir);
    let mut config = CollectionConfig::new(COLL);
    config.index_paths.push(IndexPath {
        unique: true,
        ..IndexPath::new("code")
    });
    core.doc_configs.insert(
        (DatabaseId::new(DB), TenantId::new(TID), COLL.to_string()),
        config,
    );
    core.maintain_registered_paths_for_test();
    (core, Box::new(req), Box::new(resp))
}

/// Commit row `surrogate` holding `code` into the unique index.
fn seed(core: &mut CoreLoop, surrogate: u32, code: &str) {
    let key = StorageKey::for_surrogate(Surrogate::new(surrogate));
    let encoded = crate::engine::sparse::btree_versioned::value_codec::encode_text(code);
    let txn = core.sparse.begin_write().expect("begin");
    core.sparse
        .versioned_index_put_in_txn(
            &txn,
            crate::engine::sparse::btree_versioned::VersionedIndexEntry {
                database_id: DB,
                tenant: TID,
                coll: COLL,
                field: "code",
                value: &encoded,
                doc_id: &key,
                sys_from: 1,
            },
        )
        .expect("index put");
    txn.commit().expect("commit");
}

fn doc(code: &str) -> nodedb_types::Value {
    nodedb_types::Value::from(serde_json::json!({ "code": code }))
}

fn judge(core: &CoreLoop, rows: &[PostImage<'_>]) -> crate::Result<()> {
    core.check_unit_unique(DB, TID, COLL, rows)
}

fn is_unique_violation(result: crate::Result<()>) -> bool {
    matches!(
        result,
        Err(crate::Error::RejectedConstraint { ref constraint, .. }) if constraint == "unique"
    )
}

#[test]
fn a_swap_is_legal_in_either_write_order() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = unique_core(dir.path());
    seed(&mut core, 1, "A");
    seed(&mut core, 2, "B");
    let (a, b) = (doc("A"), doc("B"));
    for rows in [[(1, &b), (2, &a)], [(2, &a), (1, &b)]] {
        let rows: Vec<PostImage<'_>> = rows
            .iter()
            .map(|(surrogate, doc)| PostImage {
                surrogate: *surrogate,
                doc: Some(*doc),
                judged: true,
            })
            .collect();
        judge(&core, &rows).expect("a swap leaves each value one owner");
    }
}

#[test]
fn a_value_released_by_a_later_write_is_free() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = unique_core(dir.path());
    seed(&mut core, 1, "A");
    let (a, x) = (doc("A"), doc("X"));
    let claim_first = [
        PostImage {
            surrogate: 2,
            doc: Some(&a),
            judged: true,
        },
        PostImage {
            surrogate: 1,
            doc: Some(&x),
            judged: true,
        },
    ];
    judge(&core, &claim_first).expect("row 1 releases A in the same unit");
    let delete_after = [
        PostImage {
            surrogate: 2,
            doc: Some(&a),
            judged: true,
        },
        PostImage {
            surrogate: 1,
            doc: None,
            judged: true,
        },
    ];
    judge(&core, &delete_after).expect("row 1 is removed in the same unit");
}

#[test]
fn two_rows_claiming_one_value_are_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (core, _req, _resp) = unique_core(dir.path());
    let z = doc("Z");
    let rows = [
        PostImage {
            surrogate: 1,
            doc: Some(&z),
            judged: true,
        },
        PostImage {
            surrogate: 2,
            doc: Some(&z),
            judged: true,
        },
    ];
    assert!(is_unique_violation(judge(&core, &rows)));
}

#[test]
fn a_value_an_untouched_row_holds_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = unique_core(dir.path());
    seed(&mut core, 3, "C");
    let c = doc("C");
    let rows = [PostImage {
        surrogate: 1,
        doc: Some(&c),
        judged: true,
    }];
    assert!(is_unique_violation(judge(&core, &rows)));
}

#[test]
fn a_rows_own_committed_value_is_not_a_conflict() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = unique_core(dir.path());
    seed(&mut core, 1, "A");
    let a = doc("A");
    let rows = [PostImage {
        surrogate: 1,
        doc: Some(&a),
        judged: true,
    }];
    judge(&core, &rows).expect("a re-put keeps its own value");
}

#[test]
fn unjudged_rows_block_a_judged_claim_but_are_not_judged_themselves() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = unique_core(dir.path());
    seed(&mut core, 9, "Q");
    let (q, z) = (doc("Q"), doc("Z"));
    // Two unjudged rows share Z and one holds a committed foreign value:
    // nothing is judged, so nothing is refused.
    let unjudged = [
        PostImage {
            surrogate: 1,
            doc: Some(&z),
            judged: false,
        },
        PostImage {
            surrogate: 2,
            doc: Some(&z),
            judged: false,
        },
        PostImage {
            surrogate: 3,
            doc: Some(&q),
            judged: false,
        },
    ];
    judge(&core, &unjudged).expect("unjudged rows are not judged");
    let judged_claim = [
        PostImage {
            surrogate: 1,
            doc: Some(&z),
            judged: false,
        },
        PostImage {
            surrogate: 4,
            doc: Some(&z),
            judged: true,
        },
    ];
    assert!(is_unique_violation(judge(&core, &judged_claim)));
}

#[test]
fn a_truncating_unit_ignores_committed_owners() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = unique_core(dir.path());
    seed(&mut core, 3, "C");
    let config = core.unique_config(DB, TID, COLL).expect("unique config");
    let c = doc("C");
    let rows = [PostImage {
        surrogate: 1,
        doc: Some(&c),
        judged: true,
    }];
    check_unique_post_state(
        &UniqueScope {
            sparse: &core.sparse,
            maintained: &core.maintained_indexes,
            database_id: DB,
            tid: TID,
            collection: COLL,
            paths: &config.index_paths,
            base_visible: false,
            crs: &nodedb_crs::CrsContext::builtin_only(),
        },
        &rows,
    )
    .expect("no committed row survives a truncate");
}
