// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::TenantId;

use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};
use crate::data::executor::response_codec::{
    StampedRow, encode_raw_document_rows, encode_stamped_document_rows, scan_stamped_rows,
};

use super::*;

/// The stored interval every test row carries.
const VALID: (i64, i64) = (100, 200);

fn store_with_mask(collection: &str, role: &str, field: &str) -> RedactionStore {
    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: format!("{collection}_{role}_{field}"),
        tenant_id: 1,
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

fn redaction_for(collection: &str, role: &str) -> QueryRedaction {
    QueryRedaction::new(
        TenantId::new(1),
        vec![role.to_string()],
        vec![(String::new(), collection.to_string())],
    )
}

/// A Data-Plane stamped scan payload: the envelope array the snapshot
/// path ships to the device verbatim.
fn scan_payload(rows: &[(&str, serde_json::Value)]) -> Vec<u8> {
    let encoded: Vec<StampedRow> = rows
        .iter()
        .map(|(id, body)| StampedRow {
            id: (*id).to_string(),
            data: nodedb_types::json_to_msgpack(body).expect("encode stored row"),
            valid_from_ms: VALID.0,
            valid_until_ms: VALID.1,
            crdt_bytes: Vec::new(),
        })
        .collect();
    encode_stamped_document_rows(&encoded)
}

fn rows_of(snapshot: &ShapeSnapshotData) -> Vec<(String, serde_json::Value)> {
    scan_stamped_rows(&snapshot.data)
        .expect("snapshot rows split")
        .into_iter()
        .map(|row| {
            assert_eq!(
                (row.valid_from_ms, row.valid_until_ms),
                VALID,
                "every delivered row keeps its stored interval"
            );
            (
                row.id,
                nodedb_types::json_from_msgpack(&row.data).expect("decode delivered row"),
            )
        })
        .collect()
}

fn finalize(
    payload: Vec<u8>,
    predicate: &[u8],
    redaction: &QueryRedaction,
    store: &RedactionStore,
) -> Result<ShapeSnapshotData, SnapshotFailure> {
    finalize_snapshot(SnapshotPayload {
        payload,
        predicates: &[predicate],
        shape_id: "sh1",
        redaction,
        store,
    })
}

/// The leak this module exists to close: a device-sync snapshot of a
/// collection carrying a `Mask` rule for the subscriber's role shipped
/// every column in the clear, and the device then PERSISTED them. The
/// delivered payload must carry the mask.
#[test]
fn snapshot_of_a_ruled_collection_is_masked() {
    let store = store_with_mask("users", "support", "email");
    let payload = scan_payload(&[
        ("u1", serde_json::json!({"id": "u1", "email": "a@b.c"})),
        ("u2", serde_json::json!({"id": "u2", "email": "d@e.f"})),
    ]);

    let snapshot = finalize(payload, &[], &redaction_for("users", "support"), &store)
        .expect("snapshot is deliverable");

    let rows = rows_of(&snapshot);
    assert_eq!(snapshot.doc_count, 2);
    assert_eq!(rows[0].1["email"], "***");
    assert_eq!(rows[1].1["email"], "***");
    // The envelope shape itself is untouched — only the ruled cell.
    assert_eq!(rows[0].0, "u1");
    assert_eq!(rows[0].1["id"], "u1");
}

/// A role no policy names reads the stored value.
#[test]
fn snapshot_for_an_unruled_role_carries_the_stored_value() {
    let store = store_with_mask("users", "support", "email");
    let payload = scan_payload(&[("u1", serde_json::json!({"email": "a@b.c"}))]);

    let snapshot = finalize(payload, &[], &redaction_for("users", "analyst"), &store)
        .expect("snapshot is deliverable");

    assert_eq!(rows_of(&snapshot)[0].1["email"], "a@b.c");
}

/// No policy at all: the payload is handed on byte-identical, so an
/// installation with no redaction configured sends exactly the bytes it
/// sent before.
#[test]
fn snapshot_without_any_policy_is_byte_identical() {
    let payload = scan_payload(&[("u1", serde_json::json!({"email": "a@b.c"}))]);
    let original = payload.clone();

    let snapshot = finalize(
        payload,
        &[],
        &redaction_for("users", "support"),
        &RedactionStore::new(),
    )
    .expect("snapshot is deliverable");

    assert_eq!(snapshot.data, original);
    assert_eq!(snapshot.doc_count, 1);
}

/// A predicate over an unprotected column still filters, and the surviving
/// rows are still masked.
#[test]
fn predicate_over_an_unruled_column_filters_and_still_masks() {
    let store = store_with_mask("users", "support", "email");
    let payload = scan_payload(&[
        (
            "u1",
            serde_json::json!({"status": "active", "email": "a@b.c"}),
        ),
        (
            "u2",
            serde_json::json!({"status": "closed", "email": "d@e.f"}),
        ),
    ]);
    let predicate =
        zerompk::to_msgpack_vec(&MetadataFilter::eq("status", "active")).expect("encode predicate");

    let snapshot = finalize(
        payload,
        &predicate,
        &redaction_for("users", "support"),
        &store,
    )
    .expect("snapshot is deliverable");

    let rows = rows_of(&snapshot);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "u1");
    assert_eq!(rows[0].1["email"], "***");
}

/// Row presence is itself a disclosure: a predicate naming a redacted
/// column is refused, so a subscriber cannot binary-search a masked value
/// by watching which snapshots come back empty.
#[test]
fn predicate_naming_a_redacted_column_is_refused() {
    let store = store_with_mask("users", "support", "email");
    let redaction = redaction_for("users", "support");
    let predicate = zerompk::to_msgpack_vec(&MetadataFilter::eq("email", "a@b.c")).expect("encode");

    assert_eq!(
        predicate_redacted_field(&predicate, &redaction, &store),
        Some("email".to_string())
    );
}

/// The refusal reaches a redacted column nested under boolean structure —
/// the shape an actual probe would take.
#[test]
fn nested_predicate_naming_a_redacted_column_is_refused() {
    let store = store_with_mask("users", "support", "email");
    let redaction = redaction_for("users", "support");
    let predicate = zerompk::to_msgpack_vec(&MetadataFilter::and(vec![
        MetadataFilter::eq("status", "active"),
        MetadataFilter::Not(Box::new(MetadataFilter::eq("email", "a@b.c"))),
    ]))
    .expect("encode");

    assert_eq!(
        predicate_redacted_field(&predicate, &redaction, &store),
        Some("email".to_string())
    );
}

/// A predicate over unprotected columns, an unruled role, and an empty
/// predicate must all pass the gate — the refusal must not over-reach.
#[test]
fn predicate_gate_passes_when_no_redacted_column_is_named() {
    let store = store_with_mask("users", "support", "email");
    let predicate =
        zerompk::to_msgpack_vec(&MetadataFilter::eq("status", "active")).expect("encode");

    assert_eq!(
        predicate_redacted_field(&predicate, &redaction_for("users", "support"), &store),
        None
    );
    assert_eq!(
        predicate_redacted_field(&predicate, &redaction_for("users", "analyst"), &store),
        None
    );
    assert_eq!(
        predicate_redacted_field(&[], &redaction_for("users", "support"), &store),
        None
    );
}

/// A row a rule covers but whose stored bytes cannot be read must not be
/// delivered, and must not be delivered as an empty snapshot either.
#[test]
fn unreadable_row_under_a_policy_sends_no_snapshot() {
    let store = store_with_mask("users", "support", "email");
    // Well-formed msgpack, but not the field map a stored row must be —
    // so the rules have nothing to match and the row cannot be cleared.
    let not_a_row = nodedb_types::json_to_msgpack(&serde_json::json!("not-a-row")).expect("encode");
    let payload = encode_stamped_document_rows(&[StampedRow {
        id: "u1".to_string(),
        data: not_a_row,
        valid_from_ms: VALID.0,
        valid_until_ms: VALID.1,
        crdt_bytes: Vec::new(),
    }]);

    assert_eq!(
        finalize(payload, &[], &redaction_for("users", "support"), &store)
            .expect_err("an unredactable row must send no snapshot")
            .refusal,
        ShapeSnapshotRefusal::MalformedRows
    );
}

/// A scan payload that does not split into `{id, data}` rows is a typed
/// failure the subscriber receives as a `ShapeSnapshotReject` frame,
/// never a skipped or empty snapshot. This holds on the byte-identical
/// path too, with no policy and no predicate.
#[test]
fn a_malformed_payload_is_a_snapshot_reject() {
    use crate::control::server::sync::wire::{SyncFrame, SyncMessageType};
    use nodedb_types::sync::wire::ShapeSnapshotRejectMsg;

    let empty = encode_stamped_document_rows(&[]);
    let store = RedactionStore::new();
    assert!(finalize(empty, &[], &redaction_for("users", "support"), &store).is_ok());

    // An envelope that names no interval is refused, never read as all
    // time.
    let unstamped = encode_raw_document_rows(&[(
        "u1".to_string(),
        nodedb_types::json_to_msgpack(&serde_json::json!({"k": 1})).expect("encode row"),
    )])
    .expect("encode payload");
    assert_eq!(
        finalize(unstamped, &[], &redaction_for("users", "support"), &store)
            .expect_err("an unstamped envelope is refused")
            .refusal,
        ShapeSnapshotRefusal::MalformedRows
    );

    let not_envelopes =
        nodedb_types::json_to_msgpack(&serde_json::json!([{"k": 1}])).expect("encode rows");
    let failure = finalize(
        not_envelopes,
        &[],
        &redaction_for("users", "support"),
        &RedactionStore::new(),
    )
    .expect_err("rows with no envelope are refused");
    assert_eq!(failure.refusal, ShapeSnapshotRefusal::MalformedRows);

    let frame = failure.reject_frame("sh1").expect("reject frame encodes");
    assert_eq!(frame.msg_type, SyncMessageType::ShapeSnapshotReject);
    let reject: ShapeSnapshotRejectMsg = SyncFrame::from_bytes(&frame.to_bytes())
        .expect("frame decodes")
        .decode_body()
        .expect("reject decodes");
    assert_eq!(reject.shape_id, "sh1");
    assert_eq!(reject.refusal, ShapeSnapshotRefusal::MalformedRows);
}

/// An undecodable shape predicate is refused, never answered with an
/// empty snapshot that claims the shape matches nothing.
#[test]
fn an_undecodable_predicate_is_a_snapshot_reject() {
    let payload = scan_payload(&[("u1", serde_json::json!({"status": "active"}))]);
    let failure = finalize(
        payload,
        &[0xc1],
        &redaction_for("users", "support"),
        &RedactionStore::new(),
    )
    .expect_err("an undecodable predicate is refused");
    assert_eq!(failure.refusal, ShapeSnapshotRefusal::InvalidPredicate);
}
