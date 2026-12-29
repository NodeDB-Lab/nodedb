// SPDX-License-Identifier: BUSL-1.1

//! Data Plane enforcement of the row-level-security WRITE policy.
//!
//! The Control Plane compiles a collection's write policy into the plan's
//! `rls_write_check` slot. For a write whose row image is produced where it is
//! persisted — an update's post-image, a delete's pre-image, an upsert's merged
//! body — that image does not exist at plan time, so the predicate travels with
//! the plan and is decided here, against the bytes actually about to be written.
//!
//! Two rules this module exists to hold:
//!
//! - **A rejected row fails the statement.** Skipping it would report a write
//!   that never happened, and leave the remaining rows of a multi-row statement
//!   applied — a partial write the caller cannot see or undo.
//! - **[`RlsWriteCheck`] names why no predicate is attached.** A bare empty
//!   byte slice used to mean either "no policy applies" or "the predicate was
//!   lost", and the two were indistinguishable, which silently disabled the
//!   write policy when injection failed to run. The enum keeps those states
//!   apart: [`RlsWriteCheck::NoPolicyApplies`] and
//!   [`RlsWriteCheck::AlreadyDecidedElsewhere`] admit everything, exactly as
//!   an empty check used to; a plan that reached this gate before RLS
//!   injection ran carries [`RlsWriteCheck::PendingInjection`] instead, and
//!   that is denied, not admitted.
//!
//! Distinct from [`super::rls_eval`], which decides the READ policy: that one
//! bounds which rows a `RETURNING` clause may show, this one bounds which rows
//! may be written at all.

use nodedb_types::columnar::{ColumnarSchema, StrictSchema};
use nodedb_types::{RlsWriteCheck, WriteGateDecision};

use crate::bridge::scan_filter::ScanFilter;

use super::columnar_read::filter::value_matches_filters;
use super::columnar_write::row_values_to_user_object;
use super::returning_doc;
use super::rls_eval;

/// Decide one already-decoded JSON row image against the compiled write
/// policy.
///
/// Fails closed: an undecodable filter payload or an evaluation error denies,
/// so an adversarial predicate cannot be turned into an admitted write.
#[cfg(test)]
pub(in crate::data::executor) fn admit_row(
    rls_write_check: &RlsWriteCheck,
    image: &serde_json::Value,
    tid: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    decide(rls_write_check, tid, collection, |bytes| {
        rls_eval::rls_check_document(bytes, image, crs)
    })
}

/// Decide one already-decoded typed DOCUMENT row image against the compiled
/// write policy.
///
/// The document read side tests the stored msgpack body, so the image is
/// encoded to msgpack and tested by the same evaluator — one compiled
/// predicate means the same thing on both sides. Columnar rows go through
/// [`admit_value_row`], whose evaluator is the columnar read side's.
pub(in crate::data::executor) fn admit_document_value(
    rls_write_check: &RlsWriteCheck,
    image: &nodedb_types::Value,
    tid: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    decide(rls_write_check, tid, collection, |bytes| {
        rls_eval::rls_check_value(bytes, image, crs)
    })
}

/// Whether a write gate requires reading and judging an existing row's
/// pre-image before overwriting it. Returns `false` when no policy applies
/// so callers avoid extra storage reads on ungated writes.
pub(in crate::data::executor) fn requires_preimage_check(rls_write_check: &RlsWriteCheck) -> bool {
    !matches!(rls_write_check.decision(), WriteGateDecision::AdmitAll)
}

/// Decide an optional existing row body against the compiled write policy.
/// When `row` is `None` (no live row exists yet), no pre-image is judged.
pub(in crate::data::executor) fn admit_optional_stored_row(
    rls_write_check: &RlsWriteCheck,
    row: Option<GatedRow<'_>>,
    tid: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    match row {
        Some(row) => admit_stored_row(rls_write_check, row, tid, collection, crs),
        None => Ok(()),
    }
}

/// Map the gate's decision to a result, running `passes` on the compiled
/// predicate only when there is one to evaluate.
fn decide(
    rls_write_check: &RlsWriteCheck,
    tid: u64,
    collection: &str,
    passes: impl FnOnce(&[u8]) -> bool,
) -> crate::Result<()> {
    match rls_write_check.decision() {
        WriteGateDecision::AdmitAll => Ok(()),
        WriteGateDecision::Evaluate(bytes) => {
            if passes(bytes) {
                return Ok(());
            }
            Err(crate::Error::RejectedAuthz {
                tenant_id: crate::types::TenantId::new(tid),
                resource: format!("RLS write policy on '{collection}' rejected the row"),
            })
        }
        WriteGateDecision::DenyNotInjected => Err(crate::Error::Internal {
            detail: format!(
                "write plan for '{collection}' reached the Data Plane RLS write gate before \
                 RLS injection ran; this is an internal invariant break, not a policy rejection"
            ),
        }),
    }
}

/// A stored row as the write gate judges it: the encoded body, the row's
/// client-visible identity, and what the decoder needs to read the body.
pub(in crate::data::executor) struct GatedRow<'a> {
    /// The stored bytes: MessagePack, or a Binary Tuple when `strict_schema`
    /// is `Some`.
    pub body: &'a [u8],
    pub identity: &'a crate::engine::document::store::RowIdentity,
    /// `Some` exactly when the collection stores Binary Tuples.
    pub strict_schema: Option<&'a StrictSchema>,
    /// The column that carries `identity` when the body lacks it.
    pub identity_column: &'a str,
}

/// Judge the exact prepared row using its captured storage schema.
pub(in crate::data::executor) fn admit_installed_row(
    rls_write_check: &RlsWriteCheck,
    image: &crate::types::SharedInstalledDocument,
    identity: &crate::engine::document::store::RowIdentity,
    identity_column: &str,
    tid: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    let strict_schema = match image.schema.as_ref() {
        nodedb_physical::physical_plan::StorageMode::Schemaless => None,
        nodedb_physical::physical_plan::StorageMode::Strict { schema } => Some(schema),
    };
    admit_stored_row(
        rls_write_check,
        GatedRow {
            body: &image.stored,
            identity,
            strict_schema,
            identity_column,
        },
        tid,
        collection,
        crs,
    )
}

/// Decide one STORED row body — the bytes about to be written, or the bytes
/// about to be removed — against the compiled write policy.
///
/// `strict_schema` is `Some` exactly when the collection stores Binary Tuples.
/// The decode goes through [`returning_doc::from_stored`] for the reason that
/// module exists: the MessagePack decoder does not reject a Binary Tuple, it
/// succeeds and yields a document with every real column missing, which would
/// fail every predicate and reject writes the policy actually permits.
///
/// A body that does not decode at all is refused rather than written
/// unchecked — an image the policy could not be evaluated against is not an
/// image the policy admitted.
///
/// `identity` is the row's client-visible identity. The caller decides the
/// encoding: a caller holding a document storage key converts it first. The
/// image carries it under `identity_column` when the body lacks that column,
/// as a read of the same row does, so a policy judges the write against the
/// row a later read returns.
pub(in crate::data::executor) fn admit_stored_row(
    rls_write_check: &RlsWriteCheck,
    row: GatedRow<'_>,
    tid: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    let GatedRow {
        body,
        identity,
        strict_schema,
        identity_column,
    } = row;
    match rls_write_check.decision() {
        WriteGateDecision::AdmitAll => Ok(()),
        WriteGateDecision::DenyNotInjected => Err(crate::Error::Internal {
            detail: format!(
                "write plan for '{collection}' reached the Data Plane RLS write gate before \
                 RLS injection ran; this is an internal invariant break, not a policy rejection"
            ),
        }),
        WriteGateDecision::Evaluate(_) => {
            match returning_doc::from_stored(body, identity, strict_schema, identity_column) {
                Ok(image) => admit_document_value(rls_write_check, &image, tid, collection, crs),
                Err(e) => Err(crate::Error::RejectedAuthz {
                    tenant_id: crate::types::TenantId::new(tid),
                    resource: format!(
                        "RLS write policy on '{collection}': row '{identity}' did not decode, so \
                     the policy could not be evaluated against it: {e}"
                    ),
                }),
            }
        }
    }
}

/// Decide one graph edge's STORED property object — the image of the edge
/// about to be tombstoned — against the compiled write policy.
///
/// An edge stores its properties as a native tagged object
/// (`nodedb_graph::encode_edge_properties`). The edge put decides its image
/// in the Control Plane with `ScanFilter::all_match_binary` on those bytes.
/// The delete decides the stored bytes through
/// [`rls_eval::rls_check_msgpack_bytes`], which reads the same object, so one
/// policy gives put and delete one verdict on one property map.
///
/// `properties` is `None` when no live edge version exists. A body that is not
/// a map, including an edge written with no `PROPERTIES` clause, carries no
/// field the predicate can test. Both deny: an image the policy could not be
/// evaluated against is not an image the policy admitted.
pub(in crate::data::executor) fn admit_edge_properties(
    rls_write_check: &RlsWriteCheck,
    properties: Option<&[u8]>,
    tid: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    match rls_write_check.decision() {
        WriteGateDecision::AdmitAll => Ok(()),
        WriteGateDecision::DenyNotInjected => Err(crate::Error::Internal {
            detail: format!(
                "write plan for '{collection}' reached the Data Plane RLS write gate before \
                 RLS injection ran; this is an internal invariant break, not a policy rejection"
            ),
        }),
        WriteGateDecision::Evaluate(_) => {
            let map = properties
                .filter(|bytes| !bytes.is_empty() && nodedb_types::ObjectView::new(bytes).is_ok());
            match map {
                Some(bytes) => decide(rls_write_check, tid, collection, |filters| {
                    rls_eval::rls_check_msgpack_bytes(filters, bytes, crs)
                }),
                None => Err(crate::Error::RejectedAuthz {
                    tenant_id: crate::types::TenantId::new(tid),
                    resource: format!(
                        "RLS write policy on '{collection}': the edge carries no decodable \
                         property object, so the policy could not be evaluated against it"
                    ),
                }),
            }
        }
    }
}

/// Decide one row image held as a [`nodedb_types::Value`] object.
///
/// The columnar family never materializes a row as a JSON document: its rows
/// are typed `Value`s, in schema order, and its own WHERE evaluation already
/// tests them through [`value_matches_filters`]. Routing the write gate through
/// that same evaluator is what keeps one compiled predicate from meaning one
/// thing on the read side and another on the write side — a JSON round-trip
/// here would retype every value on the way through.
///
/// Fails closed: an undecodable filter payload or an evaluation error denies.
pub(in crate::data::executor) fn admit_value_row(
    rls_write_check: &RlsWriteCheck,
    image: &nodedb_types::Value,
    tid: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    decide(
        rls_write_check,
        tid,
        collection,
        |bytes| match zerompk::from_msgpack::<Vec<ScanFilter>>(bytes) {
            Ok(filters) => value_matches_filters(image, &filters, crs).unwrap_or(false),
            Err(_) => false,
        },
    )
}

/// Decide one schema-ordered columnar row — the values about to be written, or
/// the values about to be removed — against the compiled write policy.
pub(in crate::data::executor) fn admit_columnar_row(
    rls_write_check: &RlsWriteCheck,
    row: &[nodedb_types::value::Value],
    schema: &ColumnarSchema,
    tid: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    admit_value_row(
        rls_write_check,
        &row_values_to_user_object(schema, row),
        tid,
        collection,
        crs,
    )
}

#[cfg(test)]
#[path = "rls_write_gate_tests.rs"]
mod tests;
