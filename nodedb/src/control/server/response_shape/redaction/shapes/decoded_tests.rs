use super::super::test_support::{redaction_for, store_with_mask};
use super::*;

/// `UPDATE ... FROM <source> RETURNING <col>` (autocommit, orchestrated
/// via `update_from_join_orchestrator`) encodes its response as exactly
/// this `{"columns": [...], "rows": [[...]]}` shape — see
/// `data::executor::handlers::returning_rows::build_rows_payload`. Before
/// wiring `redact_decoded_value` into the WS-RPC dispatch loop, this shape
/// shipped over WS-RPC untouched: `redact_envelope_row` alone cannot reach
/// it, since its cells are positional rather than name-keyed. This is the
/// regression guard for that leak.
#[test]
fn redact_rows_payload_masks_the_ruled_column_by_position() {
    let store = store_with_mask("users", "support", "email", "***");
    let redaction = redaction_for("users", "support");
    let mut value = serde_json::json!({
        "columns": ["id", "email"],
        "rows": [["1", "a@b.c"], ["2", "d@e.f"]],
    });

    redact_rows_payload(Some(&redaction), &store, &mut value);

    assert_eq!(value["rows"][0][0], "1");
    assert_eq!(value["rows"][0][1], "***");
    assert_eq!(value["rows"][1][0], "2");
    assert_eq!(value["rows"][1][1], "***");
    // The wire shape itself — column list, row count, cell positions —
    // must be untouched, only the ruled cell's value.
    assert_eq!(value["columns"], serde_json::json!(["id", "email"]));
}

/// A role with no matching policy must see the RETURNING cells in the
/// clear — the fix must not over-redact.
#[test]
fn redact_rows_payload_leaves_unruled_role_untouched() {
    let store = store_with_mask("users", "support", "email", "***");
    let redaction = redaction_for("users", "analyst");
    let mut value = serde_json::json!({
        "columns": ["id", "email"],
        "rows": [["1", "a@b.c"]],
    });

    redact_rows_payload(Some(&redaction), &store, &mut value);

    assert_eq!(value["rows"][0][1], "a@b.c");
}

/// The dispatcher `redact_decoded_value` — the entry point wired into
/// every WS-RPC result-decode site and into the `COPY ... TO` export —
/// must route the `RowsPayload` shape to `redact_rows_payload` rather than
/// treating it as a plain object (which would be a silent no-op, since it
/// has no `email` key to match).
#[test]
fn redact_decoded_value_routes_rows_payload_shape_correctly() {
    let store = store_with_mask("users", "support", "email", "***");
    let redaction = redaction_for("users", "support");
    let mut value = serde_json::json!({
        "columns": ["id", "email"],
        "rows": [["1", "a@b.c"]],
    });

    redact_decoded_value(Some(&redaction), &store, RowContext::Flat, &mut value);

    assert_eq!(value["rows"][0][1], "***");
}

/// A plain multi-row scan array — the shape a generic (non-RETURNING)
/// WS-RPC dispatch or a `COPY ... TO` document export decodes into — must
/// still be redacted per-element via `redact_envelope_row`, unwrapping
/// each element's `{id, data}` wrapper.
#[test]
fn redact_decoded_value_routes_array_of_envelope_rows_correctly() {
    let store = store_with_mask("users", "support", "email", "***");
    let redaction = redaction_for("users", "support");
    let mut value = serde_json::json!([
        {"id": "1", "data": {"email": "a@b.c"}},
        {"id": "2", "data": {"email": "d@e.f"}},
    ]);

    redact_decoded_value(
        Some(&redaction),
        &store,
        RowContext::ScanEnvelope,
        &mut value,
    );

    assert_eq!(value[0]["data"]["email"], "***");
    assert_eq!(value[1]["data"]["email"], "***");
}

/// A KV or columnar scan decodes into flat column maps instead of
/// envelopes; the same dispatcher must reach those without a wrapper to
/// unwrap.
#[test]
fn redact_decoded_value_routes_array_of_flat_rows_correctly() {
    let store = store_with_mask("users", "support", "email", "***");
    let redaction = redaction_for("users", "support");
    let mut value = serde_json::json!([{"key": "k1", "email": "a@b.c"}]);

    redact_decoded_value(Some(&redaction), &store, RowContext::Flat, &mut value);

    assert_eq!(value[0]["email"], "***");
    assert_eq!(value[0]["key"], "k1");
}

/// A scalar command-tag object (`{"affected": N}` / `{"inserted": N}`,
/// the shape non-RETURNING orchestrated statements return) must survive
/// `redact_decoded_value` unchanged — it has no ruled field to match.
#[test]
fn redact_decoded_value_leaves_scalar_count_object_untouched() {
    let store = store_with_mask("users", "support", "email", "***");
    let redaction = redaction_for("users", "support");
    let mut value = serde_json::json!({ "affected": 3 });

    redact_decoded_value(Some(&redaction), &store, RowContext::Flat, &mut value);

    assert_eq!(value, serde_json::json!({ "affected": 3 }));
}

/// `None` redaction (no policy could possibly apply) must be a hard
/// no-op, never a panic, across every shape.
#[test]
fn redact_decoded_value_is_a_no_op_without_a_resolved_redaction() {
    let store = RedactionStore::new();
    let mut rows_payload = serde_json::json!({
        "columns": ["id", "email"],
        "rows": [["1", "a@b.c"]],
    });
    let mut array = serde_json::json!([{"id": "1", "data": {"email": "a@b.c"}}]);

    redact_decoded_value(None, &store, RowContext::Flat, &mut rows_payload);
    redact_decoded_value(None, &store, RowContext::ScanEnvelope, &mut array);

    assert_eq!(rows_payload["rows"][0][1], "a@b.c");
    assert_eq!(array[0]["data"]["email"], "a@b.c");
}

/// A flat user row whose columns are `id` and `data` is redacted as a
/// flat row: its `data` column is never unwrapped.
#[test]
fn a_flat_id_data_row_is_redacted_as_a_flat_row() {
    let store = store_with_mask("users", "support", "email", "***");
    let redaction = redaction_for("users", "support");
    let mut value = serde_json::json!([{"id": "1", "data": {"email": "a@b.c"}, "email": "d@e.f"}]);

    redact_decoded_value(Some(&redaction), &store, RowContext::Flat, &mut value);

    assert_eq!(value[0]["email"], "***");
    assert_eq!(value[0]["data"]["email"], "a@b.c");
}
