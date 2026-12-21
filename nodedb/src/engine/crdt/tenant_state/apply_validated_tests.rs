use loro::LoroValue;
use nodedb_crdt::constraint::ConstraintSet;
use nodedb_crdt::policy::CollectionPolicy;
use nodedb_crdt::state::CrdtState;

use super::*;
use crate::types::TenantId;

fn unique_engine() -> TenantCrdtEngine {
    let mut cs = ConstraintSet::new();
    cs.add_unique("users_email_unique", "users", "email");
    let mut engine = TenantCrdtEngine::new(TenantId::new(1), 0, cs).unwrap();
    // Strict policy so a UNIQUE clash escalates to a rejection rather than
    // auto-resolving.
    engine.set_collection_policy_typed("users", CollectionPolicy::strict());
    engine
}

/// Build a delta that writes a single row with the given fields.
fn row_delta(peer: u64, row_id: &str, email: &str, name: &str) -> Vec<u8> {
    let state = CrdtState::new(peer).unwrap();
    state
        .upsert(
            "users",
            row_id,
            &[
                ("email", LoroValue::String(email.into())),
                ("name", LoroValue::String(name.into())),
            ],
        )
        .unwrap();
    state.export_snapshot().unwrap()
}

/// A raw Loro snapshot built by `write` on a fresh document.
fn raw_delta(peer: u64, write: impl FnOnce(&loro::LoroDoc)) -> Vec<u8> {
    let doc = loro::LoroDoc::new();
    doc.set_peer_id(peer).unwrap();
    write(&doc);
    doc.export(loro::ExportMode::Snapshot).unwrap()
}

/// A client's delta names the bare collection, in any database. The engine
/// stores it under the qualified name, and reads it back there.
#[test]
fn a_named_database_applies_a_delta_that_names_the_bare_collection() {
    const STORED: &str = "7/users";
    let mut engine = TenantCrdtEngine::new(TenantId::new(1), 0, ConstraintSet::new()).unwrap();
    let delta = row_delta(5, "u1", "a@x", "A");

    let preview = engine.preview_delta(STORED, "u1", &delta).unwrap();
    assert!(preview.imported_ops > 0);
    let outcome = engine.apply_committed_delta_validated(
        STORED,
        &delta,
        ApplyTarget::Collection,
        5,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    match outcome {
        ValidatedApplyOutcome::Clean { write_set, .. } => {
            assert_eq!(write_set, vec![(STORED.to_string(), "u1".to_string())]);
        }
        other => panic!("expected Clean, got {other:?}"),
    }
    assert!(engine.row_exists(STORED, "u1"));
    assert!(engine.read_row(STORED, "u1").is_some());
}

/// A collection that requires signed deltas refuses an unsigned one, and
/// nothing applies.
#[test]
fn required_signing_refuses_an_unsigned_delta() {
    let mut engine = TenantCrdtEngine::new(TenantId::new(1), 0, ConstraintSet::new()).unwrap();
    let delta = row_delta(5, "u1", "a@x", "A");

    let outcome = engine.apply_committed_delta_authenticated(
        "users",
        &delta,
        ApplyTarget::Collection,
        5,
        DeltaSigningAdmission {
            auth: nodedb_crdt::CrdtAuthContext::default(),
            required: true,
            preverified: false,
        },
        &nodedb_crs::CrsContext::builtin_only(),
    );

    assert!(
        matches!(outcome, ValidatedApplyOutcome::Malformed),
        "expected Malformed, got {outcome:?}"
    );
    assert!(!engine.row_exists("users", "u1"));
}

/// A delta that names the qualified form writes another root. A client
/// never needs that form, and the engine refuses it.
#[test]
fn a_named_database_refuses_a_delta_that_names_the_qualified_collection() {
    const STORED: &str = "7/users";
    let engine = TenantCrdtEngine::new(TenantId::new(1), 0, ConstraintSet::new()).unwrap();
    let delta = raw_delta(5, |doc| {
        let row = doc
            .get_map(STORED)
            .insert_container("u1", loro::LoroMap::new())
            .unwrap();
        row.insert("email", "a@x").unwrap();
    });
    let error = engine
        .preview_delta(STORED, "u1", &delta)
        .expect_err("the delta writes a root other than the collection's");
    assert!(
        matches!(
            error,
            crate::Error::Crdt(nodedb_crdt::CrdtError::PreviewTargetMismatch { .. })
        ),
        "{error:?}"
    );
}

/// The catalog derives a constraint under the stored name. It holds a
/// named database's writes, and a server-built row shares the delta's root.
#[test]
fn a_named_database_enforces_the_constraints_it_installed() {
    const STORED: &str = "7/users";
    let mut engine = TenantCrdtEngine::new(TenantId::new(1), 0, ConstraintSet::new()).unwrap();
    engine.set_collection_policy_typed(STORED, CollectionPolicy::strict());
    assert!(
        engine
            .set_collection_constraints(
                STORED,
                1,
                vec![nodedb_crdt::Constraint {
                    name: "users_email_unique".into(),
                    collection: STORED.into(),
                    field: "email".into(),
                    kind: nodedb_crdt::ConstraintKind::Unique,
                }],
            )
            .unwrap()
    );
    assert_eq!(engine.constraints_for_collection(STORED).len(), 1);
    engine
        .doc_upsert(STORED, "u1", &[("email", LoroValue::String("a@x".into()))])
        .unwrap();

    let outcome = engine.apply_committed_delta_validated(
        STORED,
        &row_delta(5, "u2", "a@x", "B"),
        ApplyTarget::Collection,
        5,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(
        matches!(outcome, ValidatedApplyOutcome::Rejected(_)),
        "{outcome:?}"
    );
    assert!(!engine.row_exists(STORED, "u2"));
    assert!(engine.row_exists(STORED, "u1"));
}

/// A foreign key in a named database references the stored name of its
/// referent, and the row lookup finds the referent's rows there.
#[test]
fn a_named_database_enforces_a_foreign_key_between_its_collections() {
    const ORDERS: &str = "7/orders";
    const USERS: &str = "7/users";
    let mut engine = TenantCrdtEngine::new(TenantId::new(1), 0, ConstraintSet::new()).unwrap();
    engine.set_collection_policy_typed(ORDERS, CollectionPolicy::strict());
    assert!(
        engine
            .set_collection_constraints(
                ORDERS,
                1,
                vec![nodedb_crdt::Constraint {
                    name: "orders_user_fk".into(),
                    collection: ORDERS.into(),
                    field: "user_id".into(),
                    kind: nodedb_crdt::ConstraintKind::ForeignKey {
                        ref_collection: USERS.into(),
                        ref_key: "id".into(),
                    },
                }],
            )
            .unwrap()
    );
    engine
        .doc_upsert(USERS, "u1", &[("email", LoroValue::String("a@x".into()))])
        .unwrap();

    let order = |peer: u64, row_id: &str, user_id: &str| {
        raw_delta(peer, |doc| {
            let row = doc
                .get_map("orders")
                .insert_container(row_id, loro::LoroMap::new())
                .unwrap();
            row.insert("user_id", user_id).unwrap();
        })
    };

    let outcome = engine.apply_committed_delta_validated(
        ORDERS,
        &order(5, "o1", "u1"),
        ApplyTarget::Collection,
        5,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(
        matches!(outcome, ValidatedApplyOutcome::Clean { .. }),
        "{outcome:?}"
    );
    assert!(engine.row_exists(ORDERS, "o1"));

    let outcome = engine.apply_committed_delta_validated(
        ORDERS,
        &order(6, "o2", "u9"),
        ApplyTarget::Collection,
        6,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    match outcome {
        ValidatedApplyOutcome::Rejected(ViolationType::ForeignKeyMissing { referenced_id }) => {
            assert_eq!(referenced_id, "u9");
        }
        other => panic!("expected ForeignKeyMissing, got {other:?}"),
    }
    assert!(!engine.row_exists(ORDERS, "o2"));
}

#[test]
fn a_scalar_row_is_rejected_as_a_schema_violation() {
    let mut engine = unique_engine();
    let delta = raw_delta(5, |doc| {
        doc.get_map("users").insert("s1", 5).unwrap();
    });
    let outcome = engine.apply_committed_delta_validated(
        "users",
        &delta,
        ApplyTarget::Collection,
        5,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    match outcome {
        ValidatedApplyOutcome::Rejected(ViolationType::SchemaViolation { field, reason }) => {
            assert_eq!(field, "users/s1");
            assert!(reason.contains("s1"), "{reason}");
        }
        other => panic!("expected SchemaViolation, got {other:?}"),
    }
    assert_eq!(engine.dlq_len(), 1);
    assert!(!engine.row_exists("users", "s1"));
}

#[test]
fn a_root_text_delta_is_rejected_as_a_schema_violation() {
    let mut engine = unique_engine();
    let delta = raw_delta(6, |doc| {
        doc.get_text("notes").insert(0, "hi").unwrap();
    });
    let outcome = engine.apply_committed_delta_validated(
        "users",
        &delta,
        ApplyTarget::Collection,
        6,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    match outcome {
        ValidatedApplyOutcome::Rejected(ViolationType::SchemaViolation { field, .. }) => {
            assert_eq!(field, "notes");
        }
        other => panic!("expected SchemaViolation, got {other:?}"),
    }
}

#[test]
fn valid_delta_is_clean() {
    let mut engine = unique_engine();
    let delta = row_delta(2, "a", "x@y.com", "A");
    let outcome = engine.apply_committed_delta_validated(
        "users",
        &delta,
        ApplyTarget::Document {
            document_id: "a",
            surrogate: nodedb_types::Surrogate::new(1),
        },
        2,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(matches!(outcome, ValidatedApplyOutcome::Clean { .. }));
    assert!(engine.row_exists("users", "a"));
    assert_eq!(engine.dlq_len(), 0);
}

/// A snapshot import targets the collection: it writes every row it
/// carries, where a document target refuses the same bytes.
#[test]
fn a_collection_target_imports_every_row_a_document_target_refuses() {
    let state = CrdtState::new(9).unwrap();
    for (row, email) in [("a", "a@y.com"), ("b", "b@y.com")] {
        state
            .upsert("users", row, &[("email", LoroValue::String(email.into()))])
            .unwrap();
    }
    let snapshot = state.export_snapshot().unwrap();

    let mut engine = unique_engine();
    let refused = engine.apply_committed_delta_validated(
        "users",
        &snapshot,
        ApplyTarget::Document {
            document_id: "a",
            surrogate: nodedb_types::Surrogate::new(1),
        },
        9,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(matches!(refused, ValidatedApplyOutcome::Malformed));
    assert!(!engine.row_exists("users", "a"));

    let imported = engine.apply_committed_delta_validated(
        "users",
        &snapshot,
        ApplyTarget::Collection,
        9,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(matches!(imported, ValidatedApplyOutcome::Clean { .. }));
    assert!(engine.row_exists("users", "a") && engine.row_exists("users", "b"));
}

/// A delta whose row holds a binary that is not a tagged value is refused
/// before it installs, naming the value, and the row stays absent.
#[test]
fn an_undecodable_value_is_refused_before_install() {
    let mut engine = unique_engine();
    let state = CrdtState::new(7).unwrap();
    state
        .upsert(
            "users",
            "a",
            &[
                ("email", LoroValue::String("a@y.com".into())),
                ("raw", LoroValue::Binary(vec![0xc1].into())),
            ],
        )
        .unwrap();
    let delta = state.export_snapshot().unwrap();
    let outcome = engine.apply_committed_delta_validated(
        "users",
        &delta,
        ApplyTarget::Document {
            document_id: "a",
            surrogate: nodedb_types::Surrogate::new(2),
        },
        7,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(
        matches!(
            outcome,
            ValidatedApplyOutcome::UndecodableValue {
                error: nodedb_crdt::CrdtError::TypedValueMalformed { .. }
            }
        ),
        "{outcome:?}"
    );
    assert!(!engine.row_exists("users", "a"));
}

/// A multi-row frame is rejected before its detached candidate can replace
/// authoritative state.
#[test]
fn multi_doc_delta_does_not_mutate_authoritative_state() {
    let mut engine = unique_engine();
    // One Loro delta that writes two distinct rows.
    let state = CrdtState::new(7).unwrap();
    state
        .upsert(
            "users",
            "a",
            &[("email", LoroValue::String("a@y.com".into()))],
        )
        .unwrap();
    state
        .upsert(
            "users",
            "b",
            &[("email", LoroValue::String("b@y.com".into()))],
        )
        .unwrap();
    let delta = state.export_snapshot().unwrap();

    // Frame claims only row "a".
    let outcome = engine.apply_committed_delta_validated(
        "users",
        &delta,
        ApplyTarget::Document {
            document_id: "a",
            surrogate: nodedb_types::Surrogate::new(2),
        },
        7,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(matches!(outcome, ValidatedApplyOutcome::Malformed));
    assert!(!engine.row_exists("users", "a"));
    assert!(!engine.row_exists("users", "b"));
}

/// A peer whose local CRDT document spans several collections exports each
/// delta as an incremental slice of ONE shared oplog. Origin keeps one Loro
/// document PER COLLECTION, so a delta for collection `probe` can causally
/// depend on operations that were routed into a different collection's
/// document and are therefore absent here.
///
/// Loro accepts such a delta and buffers its operations as causally
/// pending: the import returns success, but the applied state never
/// advances and the row is never written. That MUST NOT be reported as a
/// clean apply — a clean apply means the caller may advance the
/// high-water-mark and acknowledge the write as durable, which turns a
/// deferred operation into permanent, silent data loss.
#[test]
fn causally_pending_delta_is_not_clean() {
    let mut engine = unique_engine();

    // Peer-local document spanning two collections, exporting one
    // incremental delta per write — the shape every multi-collection
    // embedded client produces.
    let peer = CrdtState::new(11).unwrap();

    let v0 = peer.oplog_version_vector();
    peer.upsert(
        "users",
        "u1",
        &[("email", LoroValue::String("u1@y.com".into()))],
    )
    .unwrap();
    let delta_u1 = peer.export_updates_since(&v0).unwrap();

    let v1 = peer.oplog_version_vector();
    peer.upsert("signals", "s1", &[("value", LoroValue::String("v".into()))])
        .unwrap();
    let _delta_s1 = peer.export_updates_since(&v1).unwrap();

    let v2 = peer.oplog_version_vector();
    peer.upsert(
        "users",
        "u2",
        &[("email", LoroValue::String("u2@y.com".into()))],
    )
    .unwrap();
    let delta_u2 = peer.export_updates_since(&v2).unwrap();

    // The first `users` delta has no missing predecessor and applies.
    let first = engine.apply_committed_delta_validated(
        "users",
        &delta_u1,
        ApplyTarget::Document {
            document_id: "u1",
            surrogate: nodedb_types::Surrogate::new(3),
        },
        11,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(matches!(first, ValidatedApplyOutcome::Clean { .. }));
    assert!(engine.row_exists("users", "u1"));

    // The second `users` delta depends on the intervening `signals`
    // operation, which lives in a different document on this side.
    let second = engine.apply_committed_delta_validated(
        "users",
        &delta_u2,
        ApplyTarget::Document {
            document_id: "u2",
            surrogate: nodedb_types::Surrogate::new(4),
        },
        11,
        &nodedb_crs::CrsContext::builtin_only(),
    );

    // The load-bearing assertion: an apply that did not actually write the
    // row must not be indistinguishable from one that did.
    assert!(
        !matches!(second, ValidatedApplyOutcome::Clean { .. }),
        "a delta whose operations stayed causally pending must not report a \
         clean apply; got {second:?}"
    );

    // Guard against the specific silent-loss shape: reporting
    // `Clean { write_set: [] }` passes every downstream contract check
    // (an empty write-set is a legal no-op delete) while dropping the row.
    if let ValidatedApplyOutcome::Clean { write_set, .. } = &second {
        assert!(
            !write_set.is_empty(),
            "clean apply with an empty write-set silently drops the row"
        );
    }
}

/// A delta must never be reported `Clean` while the row it claimed to
/// write is absent. Paired with [`causally_pending_delta_is_not_clean`],
/// this pins the observable consequence rather than only the outcome enum:
/// whatever remedy the apply path chooses, "reported clean" and "row
/// readable" must agree.
///
/// This models a peer that keeps ONE document for several collections and
/// therefore emits deltas that are not self-contained. Such a delta cannot
/// be materialized here — its predecessors live in another document — so
/// the correct outcome is a loud refusal, not a clean apply over a missing
/// row. A peer that keeps one document per collection emits self-contained
/// deltas and is covered end to end on the client side.
#[test]
fn causally_pending_delta_does_not_lose_its_row() {
    let mut engine = unique_engine();
    let peer = CrdtState::new(12).unwrap();

    let v0 = peer.oplog_version_vector();
    peer.upsert(
        "users",
        "a",
        &[("email", LoroValue::String("a@y.com".into()))],
    )
    .unwrap();
    let delta_a = peer.export_updates_since(&v0).unwrap();

    let v1 = peer.oplog_version_vector();
    peer.upsert("audit", "e1", &[("op", LoroValue::String("w".into()))])
        .unwrap();

    let v2 = peer.oplog_version_vector();
    peer.upsert(
        "users",
        "b",
        &[("email", LoroValue::String("b@y.com".into()))],
    )
    .unwrap();
    let delta_b = peer.export_updates_since(&v2).unwrap();
    let _ = v1;

    engine.apply_committed_delta_validated(
        "users",
        &delta_a,
        ApplyTarget::Document {
            document_id: "a",
            surrogate: nodedb_types::Surrogate::new(5),
        },
        12,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    let outcome = engine.apply_committed_delta_validated(
        "users",
        &delta_b,
        ApplyTarget::Document {
            document_id: "b",
            surrogate: nodedb_types::Surrogate::new(6),
        },
        12,
        &nodedb_crs::CrsContext::builtin_only(),
    );

    let reported_clean = matches!(outcome, ValidatedApplyOutcome::Clean { .. });
    assert_eq!(
        reported_clean,
        engine.row_exists("users", "b"),
        "apply reported clean={reported_clean} but row_exists={}; a clean \
         apply must leave its row readable and an unreadable row must not \
         be reported clean",
        engine.row_exists("users", "b")
    );
}

/// Two replicas claiming the same Loro peer id write into overlapping
/// `(peer, counter)` ranges for different rows. Loro 1.19 refuses the
/// colliding import with `DeltaApplyFailed`, so validated apply rejects it
/// as `Malformed` rather than reporting a clean apply.
#[test]
fn a_delta_from_a_colliding_peer_is_refused() {
    let mut engine = unique_engine();

    let delta_a = row_delta(1, "a", "a@y.com", "A");
    let first = engine.apply_committed_delta_validated(
        "users",
        &delta_a,
        ApplyTarget::Document {
            document_id: "a",
            surrogate: nodedb_types::Surrogate::new(7),
        },
        1,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    match first {
        ValidatedApplyOutcome::Clean { imported_ops, .. } => {
            assert!(imported_ops > 0, "the first delta genuinely applied")
        }
        other => panic!("expected a clean apply, got {other:?}"),
    }

    // A fresh replica reusing peer id 1 restarts its counters at 0.
    let delta_b = row_delta(1, "b", "b@y.com", "B");
    let second = engine.apply_committed_delta_validated(
        "users",
        &delta_b,
        ApplyTarget::Document {
            document_id: "b",
            surrogate: nodedb_types::Surrogate::new(8),
        },
        1,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(
        matches!(second, ValidatedApplyOutcome::Malformed),
        "expected colliding peer delta to be refused as Malformed, got {second:?}"
    );
    assert!(
        !engine.row_exists("users", "b"),
        "refused colliding write must not appear in state"
    );
}

/// The counterpart that keeps the zero-import signal honest: a delta that
/// really does write its row must report a non-zero import, so
/// `imported_ops == 0` never fires on a healthy apply.
#[test]
fn a_delta_that_writes_its_row_reports_imported_operations() {
    let mut engine = unique_engine();
    let delta = row_delta(4, "solo", "solo@y.com", "S");
    match engine.apply_committed_delta_validated(
        "users",
        &delta,
        ApplyTarget::Document {
            document_id: "solo",
            surrogate: nodedb_types::Surrogate::new(9),
        },
        4,
        &nodedb_crs::CrsContext::builtin_only(),
    ) {
        ValidatedApplyOutcome::Clean {
            write_set,
            imported_ops,
        } => {
            assert!(imported_ops > 0);
            assert_eq!(write_set, vec![("users".into(), "solo".into())]);
        }
        other => panic!("expected a clean apply, got {other:?}"),
    }
    assert!(engine.row_exists("users", "solo"));
}

#[test]
fn unique_dup_is_rejected_and_dlqd() {
    let mut engine = unique_engine();
    // Seed row A.
    let delta_a = row_delta(2, "a", "x@y.com", "A");
    let clean = engine.apply_committed_delta_validated(
        "users",
        &delta_a,
        ApplyTarget::Document {
            document_id: "a",
            surrogate: nodedb_types::Surrogate::new(10),
        },
        2,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(matches!(clean, ValidatedApplyOutcome::Clean { .. }));

    // Row B reuses A's email — UNIQUE violation.
    let delta_b = row_delta(3, "b", "x@y.com", "B");
    let outcome = engine.apply_committed_delta_validated(
        "users",
        &delta_b,
        ApplyTarget::Document {
            document_id: "b",
            surrogate: nodedb_types::Surrogate::new(11),
        },
        3,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    match outcome {
        ValidatedApplyOutcome::Rejected(ViolationType::UniqueViolation { field, value }) => {
            assert_eq!(field, "email");
            assert_eq!(value, "x@y.com");
        }
        other => panic!("expected UniqueViolation, got {other:?}"),
    }
    assert_eq!(engine.dlq_len(), 1);
    assert!(
        engine.read_row("users", "b").is_none(),
        "constraint-rejected delta must not mutate authoritative state"
    );
}

/// A rejected delta the full DLQ refuses surfaces as an error carrying
/// the DLQ failure. Nothing applies and nothing is left to bind.
#[test]
fn a_rejection_the_full_dlq_refuses_surfaces_as_an_error() {
    let mut engine = unique_engine();
    let seed = row_delta(2, "a", "x@y.com", "A");
    let seeded = engine.apply_committed_delta_validated(
        "users",
        &seed,
        ApplyTarget::Document {
            document_id: "a",
            surrogate: nodedb_types::Surrogate::new(10),
        },
        2,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(matches!(seeded, ValidatedApplyOutcome::Clean { .. }));
    let capacity = engine.fill_dead_letter_queue_for_test();
    assert!(capacity > 0);

    let duplicate = row_delta(3, "b", "x@y.com", "B");
    let outcome = engine.apply_committed_delta_validated(
        "users",
        &duplicate,
        ApplyTarget::Document {
            document_id: "b",
            surrogate: nodedb_types::Surrogate::new(11),
        },
        3,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    match outcome {
        ValidatedApplyOutcome::DeadLetterRefused {
            violation: ViolationType::UniqueViolation { field, .. },
            error: nodedb_crdt::CrdtError::DlqFull { .. },
        } => assert_eq!(field, "email"),
        other => panic!("expected DeadLetterRefused(DlqFull), got {other:?}"),
    }
    assert_eq!(
        engine.dlq_len(),
        capacity,
        "the refused entry is not queued"
    );
    assert!(engine.read_row("users", "b").is_none());
    assert!(
        engine.bind_dead_letter_source(12).is_none(),
        "a refused apply leaves no entry to bind"
    );
}

/// The load-bearing safety property of retaining a candidate across
/// applies: the candidate becomes authoritative on a clean apply, so a
/// candidate that missed a local write would silently erase it.
///
/// Nothing tells the candidate a local write happened — `doc_upsert` goes
/// straight to `state_mut`. It is caught by the candidate no longer
/// matching the state it was cloned from.
#[test]
fn a_local_write_between_applies_is_not_erased_by_the_candidate() {
    let mut engine = unique_engine();

    // The first apply creates the collection, so there is no displaced
    // document to keep; the second leaves a candidate behind.
    let delta_a = row_delta(2, "a", "a@y.com", "A");
    engine.apply_committed_delta_validated(
        "users",
        &delta_a,
        ApplyTarget::Document {
            document_id: "a",
            surrogate: nodedb_types::Surrogate::new(12),
        },
        2,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    let delta_seed = row_delta(9, "seed", "seed@y.com", "S");
    engine.apply_committed_delta_validated(
        "users",
        &delta_seed,
        ApplyTarget::Document {
            document_id: "seed",
            surrogate: nodedb_types::Surrogate::new(13),
        },
        9,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert_eq!(engine.apply_candidate_count(), 1, "candidate is retained");

    // A local write the candidate knows nothing about.
    engine
        .doc_upsert(
            "users",
            "local",
            &[("email", LoroValue::String("local@y.com".into()))],
        )
        .expect("local write");

    // Second apply must not install a candidate that predates it.
    let delta_b = row_delta(3, "b", "b@y.com", "B");
    let outcome = engine.apply_committed_delta_validated(
        "users",
        &delta_b,
        ApplyTarget::Document {
            document_id: "b",
            surrogate: nodedb_types::Surrogate::new(14),
        },
        3,
        &nodedb_crs::CrsContext::builtin_only(),
    );

    assert!(matches!(outcome, ValidatedApplyOutcome::Clean { .. }));
    assert!(
        engine.row_exists("users", "local"),
        "the local write was erased by a stale validation candidate"
    );
    assert!(engine.row_exists("users", "a"));
    assert!(engine.row_exists("users", "b"));
}

/// A refused delta leaves its operations inside the candidate — Loro
/// buffers even causally-pending ones — so the candidate must be discarded
/// rather than handed to the next delta.
#[test]
fn a_rejected_delta_does_not_poison_the_next_apply() {
    let mut engine = unique_engine();
    let seed = row_delta(2, "a", "x@y.com", "A");
    engine.apply_committed_delta_validated(
        "users",
        &seed,
        ApplyTarget::Document {
            document_id: "a",
            surrogate: nodedb_types::Surrogate::new(15),
        },
        2,
        &nodedb_crs::CrsContext::builtin_only(),
    );

    // Rejected: reuses row a's email under a strict UNIQUE policy.
    let dup = row_delta(3, "b", "x@y.com", "B");
    let rejected = engine.apply_committed_delta_validated(
        "users",
        &dup,
        ApplyTarget::Document {
            document_id: "b",
            surrogate: nodedb_types::Surrogate::new(16),
        },
        3,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(matches!(rejected, ValidatedApplyOutcome::Rejected(_)));
    assert_eq!(
        engine.apply_candidate_count(),
        0,
        "a candidate holding refused operations must not be kept"
    );

    // The next delta must see a clean base: neither row b nor its email.
    let next = row_delta(4, "c", "c@y.com", "C");
    let outcome = engine.apply_committed_delta_validated(
        "users",
        &next,
        ApplyTarget::Document {
            document_id: "c",
            surrogate: nodedb_types::Surrogate::new(17),
        },
        4,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(matches!(outcome, ValidatedApplyOutcome::Clean { .. }));
    assert!(engine.row_exists("users", "c"));
    assert!(
        !engine.row_exists("users", "b"),
        "the refused row resurfaced through a reused candidate"
    );
}

/// A run of applies reuses one candidate rather than copying the
/// collection per delta, and releasing it is what stops the second
/// document outliving the run.
#[test]
fn a_run_of_applies_reuses_one_candidate() {
    let mut engine = unique_engine();
    for i in 0..8 {
        let delta = row_delta(
            10 + i,
            &format!("r{i}"),
            &format!("r{i}@y.com"),
            &format!("R{i}"),
        );
        let outcome = engine.apply_committed_delta_validated(
            "users",
            &delta,
            ApplyTarget::Document {
                document_id: &format!("r{i}"),
                surrogate: nodedb_types::Surrogate::new(18),
            },
            10 + i,
            &nodedb_crs::CrsContext::builtin_only(),
        );
        assert!(
            matches!(outcome, ValidatedApplyOutcome::Clean { .. }),
            "delta {i} should apply cleanly, got {outcome:?}"
        );
    }
    for i in 0..8 {
        assert!(engine.row_exists("users", &format!("r{i}")));
    }
    assert_eq!(
        engine.apply_candidate_count(),
        1,
        "one candidate serves the whole run"
    );

    engine.clear_apply_candidates();
    assert_eq!(engine.apply_candidate_count(), 0);
}

/// A collection first created by a delta apply must get the same derived
/// peer id `state_mut` would have given it. The node's base peer id mints
/// operation identities that collide across collections, which is the
/// silent row-drop `collection_peer_id` exists to prevent.
#[test]
fn a_collection_created_by_apply_gets_the_derived_peer_id() {
    let mut engine = unique_engine();
    let delta = row_delta(5, "a", "a@y.com", "A");
    engine.apply_committed_delta_validated(
        "users",
        &delta,
        ApplyTarget::Document {
            document_id: "a",
            surrogate: nodedb_types::Surrogate::new(19),
        },
        5,
        &nodedb_crs::CrsContext::builtin_only(),
    );

    let expected =
        TenantCrdtEngine::collection_peer_id(engine.peer_id(), "users", nodedb_types::Hlc::ZERO);
    assert_eq!(
        engine.collection_peer_id_for_test("users"),
        Some(expected),
        "a collection born from a delta apply must carry the derived peer \
         id, not the node's base id"
    );
}

#[test]
fn corrupt_delta_is_malformed() {
    let mut engine = unique_engine();
    let outcome = engine.apply_committed_delta_validated(
        "users",
        b"not a valid loro snapshot",
        ApplyTarget::Document {
            document_id: "z",
            surrogate: nodedb_types::Surrogate::new(20),
        },
        9,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(matches!(outcome, ValidatedApplyOutcome::Malformed));
    assert_eq!(engine.dlq_len(), 0);
}

/// Contract guard: the peer-delta apply modules stay deterministic.
///
/// The Raft-committed apply path (`apply_committed_delta_validated` →
/// pure `Validator::validate`) must never reach for the local write
/// path's signed/seq-gated check (the `validate` + `or_reject` helper on
/// `core.rs`), which is nondeterministic per replica (SystemTime + HMAC
/// signature + seq monotonicity). Pinning this to the source stops a
/// future edit from silently diverging replicas at identical log indices.
#[test]
fn apply_module_stays_deterministic() {
    const SOURCES: [(&str, &str); 3] = [
        ("apply_validated.rs", include_str!("apply_validated.rs")),
        ("apply_candidate.rs", include_str!("apply_candidate.rs")),
        ("apply_rejection.rs", include_str!("apply_rejection.rs")),
    ];
    // Concatenated so this test's own source carries no contiguous token
    // that would self-match the guard.
    let forbidden = concat!("validate", "_or_", "reject");
    for (file, src) in SOURCES {
        assert!(
            !src.contains(forbidden),
            "{file} must not reference the local write path's \
             signed/seq-gated check — the Raft-applied peer-delta path must \
             stay deterministic (pure Validator::validate only)"
        );
    }
}
