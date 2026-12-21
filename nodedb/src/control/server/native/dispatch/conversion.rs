// SPDX-License-Identifier: BUSL-1.1

//! Shared conversion helpers for native protocol dispatch.

use nodedb_types::Value;
use nodedb_types::protocol::NativeResponse;

use crate::bridge::envelope::Response;
use crate::control::server::native::sqlstate_code::sqlstate_error;
use crate::control::server::response_shape::types::{
    DmlFoldError, DmlOutcome, FoldedTag, ShapedRows,
};
use crate::control::server::shared::ddl::sqlstate::error_code_to_sqlstate;
use crate::control::server::shared::ddl::{DdlError, DdlResult};

/// The SQLSTATE, message and numeric code a native error frame carries for
/// one Control-Plane error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NativeErrorFields {
    pub(crate) sqlstate: &'static str,
    pub(crate) message: String,
    pub(crate) code: nodedb_types::error::ErrorCode,
}

/// Convert a Control-Plane error into a native error frame.
///
/// The stable numeric NodeDB code travels alongside the SQLSTATE, taken from
/// the one internal-to-public mapping table the crate owns. Without it the
/// frame reaches the client with `ndb_code == 0`, which the client can only
/// rebuild as a generic internal failure — so a planner's "collection does not
/// exist", an authorization refusal and a rate-limit rejection would all
/// answer `false` to `is_not_found()` / `is_auth_denied()` / `is_rate_exceeded()`.
/// The SQLSTATE is chosen here because it is a protocol-level rendering, while
/// the numeric code is the classification itself.
pub(crate) fn error_to_native(seq: u64, e: &crate::Error) -> NativeResponse {
    let fields = native_error_fields(e);
    with_detail_line(
        NativeResponse::error_with_code(seq, fields.sqlstate, fields.message, fields.code.0),
        e,
    )
}

/// `frame` with the DETAIL line `e` carries, when it carries one.
fn with_detail_line(frame: NativeResponse, e: &crate::Error) -> NativeResponse {
    match e.detail_line() {
        Some(detail) => frame.with_error_detail(detail.to_string()),
        None => frame,
    }
}

/// The fields [`error_to_native`] puts on the frame. The one native mapping:
/// every native rendering of an `Error` reads it.
pub(crate) fn native_error_fields(e: &crate::Error) -> NativeErrorFields {
    let (sqlstate, message) = match e {
        crate::Error::BadRequest { detail } => ("42601", detail.clone()),
        crate::Error::RejectedAuthz { resource, .. } => ("42501", resource.clone()),
        crate::Error::RateExceeded { .. } => (
            nodedb_types::error::sqlstate::TOO_MANY_CONNECTIONS,
            format!("{e}"),
        ),
        crate::Error::DeadlineExceeded { .. } => ("57014", "query cancelled due to timeout".into()),
        crate::Error::CollectionNotFound { collection, .. } => {
            ("42P01", format!("collection '{collection}' not found"))
        }
        // The SQLSTATE pgwire renders, and the one the "not authenticated"
        // responses in `session::request` carry. The client's stored bearer
        // token expired mid-connection and it must re-authenticate with a
        // fresh Auth frame. The message names the native Auth frame.
        crate::Error::SessionTokenExpired => (
            nodedb_types::error::sqlstate::AUTH_TOKEN_EXPIRED.0,
            "OIDC bearer token expired; re-authenticate with a fresh Auth request".into(),
        ),
        crate::Error::SessionTokenRevoked => (
            nodedb_types::error::sqlstate::AUTH_TOKEN_EXPIRED.0,
            "OIDC bearer token revoked; re-authenticate with a fresh Auth request".into(),
        ),
        // A cross-shard Calvin OCC abort is a serialization failure (40001) —
        // the client should retry the whole transaction.
        crate::Error::CalvinSerializationConflict => (
            nodedb_types::error::sqlstate::SERIALIZATION_FAILURE,
            format!("{e}"),
        ),
        // A block whose snapshot outlived the age limit retries at a fresh
        // snapshot (40001).
        crate::Error::TxnSnapshotTooOld { .. } => (
            nodedb_types::error::sqlstate::SERIALIZATION_FAILURE,
            format!("{e}"),
        ),
        // A participant error aborted the txn before any read-set was validated:
        // retryable class 40, but never 40001.
        crate::Error::CalvinParticipantError => (
            nodedb_types::error::sqlstate::TRANSACTION_ROLLBACK,
            format!("{e}"),
        ),
        // A shard verdict that rode back as a typed code keeps the exact
        // SQLSTATE and message the response-frame path would have given, from
        // the same protocol-neutral table pgwire reads. Rendering `XX000` here
        // made one condition answer two SQLSTATEs depending on whether its
        // response was inspected in place or collapsed into a typed `Err`.
        crate::Error::DataPlane(code) => {
            let (_severity, sqlstate, message) = error_code_to_sqlstate(code);
            (sqlstate, message)
        }
        crate::Error::Shaping(e) => (
            crate::control::server::pgwire::types::error_map::numeric_code_to_sqlstate(e.code()),
            e.message().to_string(),
        ),
        // Every other variant takes the protocol-neutral SQLSTATE pgwire
        // renders for it. `XX000` is only for a variant that table leaves
        // unclassified.
        other => {
            let (_severity, sqlstate, message) =
                crate::control::server::pgwire::types::error_map::error_to_sqlstate(other);
            (sqlstate, message)
        }
    };
    NativeErrorFields {
        sqlstate,
        // A computed entry's internal row key shows as its alias.
        message: crate::control::planner::computed_row_key::decode_text(&message),
        code: crate::error_classify::classify(e).code(),
    }
}

/// Convert a Control-Plane error into a native error frame with `context`
/// before its message. The SQLSTATE and code stay the error's own.
pub(crate) fn error_to_native_in_context(
    seq: u64,
    context: &str,
    e: &crate::Error,
) -> NativeResponse {
    let fields = native_error_fields(e);
    with_detail_line(
        NativeResponse::error_with_code(
            seq,
            fields.sqlstate,
            format!("{context}: {}", fields.message),
            fields.code.0,
        ),
        e,
    )
}

/// Convert a Control-Plane error into a native error frame under a SQLSTATE
/// the call site chooses, when the error names no class of its own.
///
/// Same classification as [`error_to_native`]: the numeric code comes from
/// the one `Error` mapping table. A guard names the class its refusal means:
/// `53400` for a spent quota, `42501` for an RLS injection failure. The
/// error behind it can be a generic one, whose own SQLSTATE is `42601` or
/// `XX000`. Only then does the site's SQLSTATE apply. An error with a class
/// of its own keeps it, as pgwire renders it: an `InvalidColumnReference`
/// stays `42P10` whatever the guard.
pub(crate) fn error_to_native_with_sqlstate(
    seq: u64,
    sqlstate: impl Into<String>,
    e: &crate::Error,
) -> NativeResponse {
    let fields = native_error_fields(e);
    let generic = matches!(
        fields.sqlstate,
        nodedb_types::error::sqlstate::SYNTAX_ERROR | nodedb_types::error::sqlstate::INTERNAL_ERROR
    );
    if !generic {
        return error_to_native(seq, e);
    }
    with_detail_line(
        NativeResponse::error_with_code(
            seq,
            sqlstate,
            e.to_string(),
            crate::error_classify::classify(e).code().0,
        ),
        e,
    )
}

/// Convert a `NodeDbError` produced while shaping a response into a
/// NativeResponse error frame.
///
/// The numeric code travels alongside the SQLSTATE its code maps to, the same
/// SQLSTATE pgwire's `shape_error_to_pg` renders.
pub(crate) fn shape_error_to_native(seq: u64, e: &nodedb_types::NodeDbError) -> NativeResponse {
    NativeResponse::error_with_code(
        seq,
        crate::control::server::pgwire::types::error_map::numeric_code_to_sqlstate(e.code()),
        e.message().to_string(),
        e.code().0,
    )
}

/// Render a statement-tag fold refusal as a native error frame. Two tasks of
/// one statement disagreeing on their verb is a planner bug, so it is an
/// internal error, the same class pgwire's `dml_fold_error_to_pg` renders.
pub(crate) fn dml_fold_error_to_native(seq: u64, e: &DmlFoldError) -> NativeResponse {
    sqlstate_error(
        seq,
        nodedb_types::error::sqlstate::INTERNAL_ERROR,
        e.to_string(),
    )
}

/// Render an error [`Response`] from the Data Plane as a native error frame.
///
/// The Data Plane already classified the failure into a deterministic
/// `ErrorCode`; both the SQLSTATE and the message come from the same
/// protocol-neutral mapping pgwire uses (`error_code_to_sqlstate`), and the
/// stable numeric code comes from the one `ErrorCode` → `NodeDbError`
/// conversion the crate owns. Formatting the code with `{:?}` and stamping
/// `XX000` instead would discard that classification, leaving a native
/// client unable to tell a duplicate key from a crashed database.
pub(crate) fn error_response_to_native(seq: u64, response: &Response) -> NativeResponse {
    let mut native = error_code_to_native(seq, response.error_code.as_deref());
    // A non-empty payload on an error response is a handler-rendered message
    // and is more specific than the mapping's generic rendering.
    if !response.payload.is_empty()
        && let Some(payload) = native.error.as_mut()
    {
        payload.message = String::from_utf8_lossy(&response.payload).into_owned();
    }
    native
}

/// Render a bare Data-Plane `ErrorCode` as a native error frame, for the
/// paths that carry the code without a full [`Response`] (a staging-gate
/// rejection). `None` means the Data Plane refused without classifying, which
/// is the only case that legitimately reaches the client as `XX000`.
pub(crate) fn error_code_to_native(
    seq: u64,
    code: Option<&crate::bridge::envelope::ErrorCode>,
) -> NativeResponse {
    let Some(code) = code else {
        return sqlstate_error(
            seq,
            nodedb_types::error::sqlstate::INTERNAL_ERROR,
            "unknown data plane error",
        );
    };
    let (_, sqlstate, message) = error_code_to_sqlstate(code);
    let public = nodedb_types::NodeDbError::from(crate::Error::DataPlane(code.clone()));
    NativeResponse::error_with_code(seq, sqlstate, message, public.code().0)
        .with_error_details(public.details().clone())
}

/// Encode a protocol-neutral DDL dispatch result into a single
/// `NativeResponse`.
///
/// Reduction mirrors the pgwire→native bridge: on error, an error
/// frame carrying the neutral SQLSTATE + message; otherwise the first
/// row-returning / status / empty result determines the response (a status tag
/// becomes a single-column status row, a row result becomes a columns+rows
/// frame, an empty result or an empty vec becomes a bare OK).
///
/// `DdlError` carries its own numeric `code` (see
/// `crate::control::server::shared::ddl::result`), so the frame's `ndb_code`
/// comes directly from it rather than a bare-SQLSTATE re-derivation. Without
/// it every DDL refusal — a `DROP TABLE` naming a collection that does not
/// exist, a denied `GRANT` — reaches the client as a generic internal
/// failure.
pub(crate) fn ddl_result_to_native(
    seq: u64,
    result: Result<Vec<DdlResult>, DdlError>,
) -> NativeResponse {
    match result {
        Err(DdlError {
            sqlstate,
            code,
            message,
            details,
            cause,
        }) => {
            let frame = NativeResponse::error_with_code(seq, sqlstate, message, code.0);
            let frame = match details {
                Some(details) => frame.with_error_details(*details),
                None => frame,
            };
            match cause {
                Some(cause) => frame.with_error_cause(
                    nodedb_types::protocol::ErrorCausePayload::from(cause.as_ref()),
                ),
                None => frame,
            }
        }
        // Unknown pgwire response variants are dropped during translation, so
        // the first element is the first meaningful result — the bridge
        // returns on the first known variant.
        Ok(results) => match results.into_iter().next() {
            Some(DdlResult::Status {
                command,
                rows_affected,
            }) => match rows_affected {
                // A count-bearing status is a DML answer (the `{ ... }`
                // document INSERT / UPSERT, the graph edge and label DSL):
                // its verb and count, rendered by the same rule the dispatch
                // loop's folded tag renders with. pgwire renders it as the
                // `<verb> <n>` command tag.
                Some(affected) => {
                    let mut r = NativeResponse::ok(seq);
                    apply_dml_status(&mut r, &command, affected);
                    r
                }
                // A count-less DDL keeps the status row, whose `Some(1)`
                // `rows_affected` sentinel means "one command ran".
                None => NativeResponse::status_row(seq, command),
            },
            Some(DdlResult::Rows(shaped)) | Some(DdlResult::Returning { rows: shaped, .. }) => {
                let (columns, rows) = to_native_columns_rows(&shaped);
                NativeResponse {
                    seq,
                    status: nodedb_types::protocol::ResponseStatus::Ok,
                    columns: Some(columns),
                    rows: Some(rows),
                    rows_affected: None,
                    command: None,
                    watermark_lsn: 0,
                    error: None,
                    auth: None,
                    warnings: Vec::new(),
                    version: None,
                }
            }
            Some(DdlResult::Empty) | None => NativeResponse::ok(seq),
        },
    }
}

/// Build the native response for a completed Calvin transaction: its
/// RETURNING rows, when a task carried them, and the statement's one folded
/// tag as `(rows_affected, command)`.
///
/// `apply_result` is the applied Data-Plane response drained from the sidecar
/// and `plans` is the completed batch's plans, in dispatch order. `fold_ctx`
/// carries the session that takes the sequence values the frozen RETURNING
/// rows drew. The fold is the protocol-neutral `response_shape::calvin_fold`
/// pgwire renders too, so a three-row implicit-edge insert answers
/// `(3, INSERT)` here and `INSERT 0 3` there.
///
/// There is deliberately no per-statement fallback count. The number of
/// dispatched tasks is not the number of affected rows — a single-row delete
/// dual-homed with its implicit edge cleanup dispatches two tasks and may affect
/// zero rows — so a batch whose count-bearing write reported nothing surfaces an
/// error rather than a plausible number.
pub(crate) fn calvin_native_response(
    seq: u64,
    apply_result: Option<crate::bridge::envelope::Response>,
    plans: &[crate::bridge::envelope::PhysicalPlan],
    fold_ctx: &crate::control::server::response_shape::calvin_fold::CalvinFoldCtx<'_>,
) -> NativeResponse {
    use crate::control::server::response_shape::calvin_fold::{CalvinFoldError, fold_calvin_batch};

    let plan_refs: Vec<&crate::bridge::envelope::PhysicalPlan> = plans.iter().collect();
    let fold = match fold_calvin_batch(&plan_refs, apply_result.as_ref(), fold_ctx) {
        Ok(fold) => fold,
        Err(CalvinFoldError::Verb(e)) => return dml_fold_error_to_native(seq, &e),
        Err(CalvinFoldError::Shape(e)) => return error_to_native(seq, &e),
    };

    let mut r = NativeResponse::ok(seq);
    if let Some(resp) = &apply_result {
        r.watermark_lsn = resp.watermark_lsn.as_u64();
    }
    // One result set per RETURNING plan, read as the per-task answer reads
    // its tasks' sets: the columns of the first set that names any, and
    // every set's rows in order.
    if !fold.rows.is_empty() {
        let mut columns = None;
        let mut rows = Vec::new();
        for shaped in fold.rows {
            let (set_columns, set_rows) = to_native_columns_rows(&shaped);
            if !set_columns.is_empty() && columns.is_none() {
                columns = Some(set_columns);
            }
            rows.extend(set_rows);
            r.warnings.extend(shaped.notice);
        }
        r.columns = columns;
        r.rows = Some(rows);
    }
    // A batch with no count-bearing plan (vector / DDL work) has no row count
    // or verb to report, and says so by leaving both unset rather than
    // inventing a count from the task count.
    match fold.tag {
        Some(FoldedTag::Dml(outcome)) => apply_dml_outcome(&mut r, outcome),
        Some(FoldedTag::Opaque) | None => {}
    }
    r
}

/// Write a statement's count-bearing outcome onto a native response: the
/// verb always, the count only when the verb carries one (`TRUNCATE` does
/// not, matching the bare tag pgwire answers with).
pub(crate) fn apply_dml_outcome(r: &mut NativeResponse, outcome: DmlOutcome) {
    apply_dml_status(r, outcome.verb, outcome.affected);
}

/// The one rendering rule behind [`apply_dml_outcome`], for a verb that is
/// not a `'static` tag name (a DDL-router `DdlResult::Status` command).
fn apply_dml_status(r: &mut NativeResponse, verb: &str, affected: u64) {
    r.rows_affected = DmlOutcome::verb_carries_count(verb).then_some(affected);
    r.command = Some(verb.to_owned());
}

/// Convert protocol-neutral `ShapedRows` (produced by
/// `response_shape::compose::shape_response_materialized`) into native wire
/// columns/rows: each typed cell is carried as-is; a column absent from a
/// given row's map becomes `Value::Null`.
///
/// Structure is preserved all the way down, including nested objects and
/// arrays. The native protocol is MessagePack and `Value` has `Object` and
/// `Array` variants, so there is no format-level reason to render a nested
/// value as text — and doing so is lossy in a way the client cannot undo
/// reliably: a document field holding an object comes back as a `String` of
/// its JSON, so deserializing the row into the struct it was written from
/// fails with a type error, while a field that genuinely holds a JSON string
/// is indistinguishable from one that was flattened. Text rendering belongs
/// to pgwire, whose wire format is textual and which converts each cell to
/// JSON at its own edge for exactly that.
pub(crate) fn to_native_columns_rows(shaped: &ShapedRows) -> (Vec<String>, Vec<Vec<Value>>) {
    // Cells live in the row maps under per-column keys (display names may
    // repeat across columns, e.g. `SELECT w.id, b.id`), so read through the
    // shared accessor rather than by display name.
    let cell_keys = shaped.cell_keys();
    let rows = shaped
        .rows
        .iter()
        .map(|row| {
            cell_keys
                .iter()
                .map(|key| row.get(key.as_str()).cloned().unwrap_or(Value::Null))
                .collect()
        })
        .collect();
    (shaped.columns.clone(), rows)
}

#[cfg(test)]
#[path = "conversion_tests.rs"]
mod tests;
