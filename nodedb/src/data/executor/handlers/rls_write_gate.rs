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
mod tests {
    use super::*;
    use serde_json::json;

    fn owner_policy(value: &str) -> Vec<u8> {
        let filter = ScanFilter {
            field: "owner".into(),
            op: crate::bridge::scan_filter::FilterOp::Eq,
            value: nodedb_types::Value::String(value.into()),
            clauses: Vec::new(),
            expr: None,
        };
        zerompk::to_msgpack_vec(&vec![filter]).expect("encode policy filter")
    }

    #[test]
    fn no_policy_applies_admits_every_row() {
        assert!(
            admit_row(
                &RlsWriteCheck::NoPolicyApplies,
                &json!({"owner": "mallory"}),
                1,
                "orders",
                &nodedb_crs::CrsContext::builtin_only()
            )
            .is_ok()
        );
    }

    #[test]
    fn pending_injection_is_denied() {
        assert!(matches!(
            admit_row(
                &RlsWriteCheck::PendingInjection,
                &json!({"owner": "mallory"}),
                1,
                "orders",
                &nodedb_crs::CrsContext::builtin_only()
            ),
            Err(crate::Error::Internal { .. })
        ));
    }

    #[test]
    fn a_conforming_row_is_admitted() {
        assert!(
            admit_row(
                &RlsWriteCheck::Predicate(owner_policy("alice")),
                &json!({"owner": "alice"}),
                1,
                "orders",
                &nodedb_crs::CrsContext::builtin_only()
            )
            .is_ok()
        );
    }

    #[test]
    fn a_violating_row_is_rejected() {
        assert!(matches!(
            admit_row(
                &RlsWriteCheck::Predicate(owner_policy("alice")),
                &json!({"owner": "bob"}),
                1,
                "orders",
                &nodedb_crs::CrsContext::builtin_only()
            ),
            Err(crate::Error::RejectedAuthz { .. })
        ));
    }

    /// A row missing the governed column cannot satisfy the predicate, so it is
    /// rejected rather than admitted by omission.
    #[test]
    fn a_row_without_the_governed_column_is_rejected() {
        assert!(
            admit_row(
                &RlsWriteCheck::Predicate(owner_policy("alice")),
                &json!({"note": "x"}),
                1,
                "orders",
                &nodedb_crs::CrsContext::builtin_only()
            )
            .is_err()
        );
    }

    #[test]
    fn an_empty_check_admits_an_edge_with_no_properties() {
        assert!(
            admit_edge_properties(
                &RlsWriteCheck::NoPolicyApplies,
                None,
                1,
                "knows",
                &nodedb_crs::CrsContext::builtin_only()
            )
            .is_ok()
        );
    }

    /// Edge properties as stored: a native tagged object. A JSON value that
    /// is not an object stores as its own native value, which no gate
    /// accepts as a property object.
    fn edge_properties(value: serde_json::Value) -> Vec<u8> {
        match nodedb_types::Value::from(value) {
            nodedb_types::Value::Object(fields) => {
                nodedb_graph::encode_edge_properties(fields).expect("encode properties")
            }
            other => zerompk::to_msgpack_vec(&other).expect("encode value"),
        }
    }

    #[test]
    fn a_conforming_edge_property_object_is_admitted() {
        assert!(
            admit_edge_properties(
                &RlsWriteCheck::Predicate(owner_policy("alice")),
                Some(&edge_properties(json!({"owner": "alice"}))),
                1,
                "knows",
                &nodedb_crs::CrsContext::builtin_only()
            )
            .is_ok()
        );
    }

    #[test]
    fn a_violating_edge_property_object_is_rejected() {
        assert!(
            admit_edge_properties(
                &RlsWriteCheck::Predicate(owner_policy("alice")),
                Some(&edge_properties(json!({"owner": "bob"}))),
                1,
                "knows",
                &nodedb_crs::CrsContext::builtin_only()
            )
            .is_err()
        );
    }

    /// Put and delete decide one image with one verdict. On a plain map the
    /// binary evaluator also resolves `owner` to a qualified `e.owner` key. A
    /// native tagged object, the form an edge write stores, is decided on its
    /// typed values, so a Decimal beside `owner` changes nothing.
    #[test]
    fn edge_put_and_delete_share_one_verdict() {
        let policy = owner_policy("alice");
        let check = RlsWriteCheck::Predicate(policy.clone());
        let plain = |json: serde_json::Value| {
            nodedb_types::json_msgpack::json_to_msgpack(&json).expect("encode plain properties")
        };
        let native = |owner: &str| {
            nodedb_graph::encode_edge_properties(std::collections::HashMap::from([
                (
                    "owner".to_string(),
                    nodedb_types::Value::String(owner.into()),
                ),
                (
                    "price".to_string(),
                    nodedb_types::Value::Decimal("12.50".parse().expect("decimal")),
                ),
            ]))
            .expect("encode native properties")
        };
        for (what, bytes, admitted) in [
            (
                "plain e.owner alice",
                plain(json!({"e.owner": "alice"})),
                true,
            ),
            ("plain owner alice", plain(json!({"owner": "alice"})), true),
            ("plain owner bob", plain(json!({"owner": "bob"})), false),
            ("plain e.owner bob", plain(json!({"e.owner": "bob"})), false),
            ("plain note", plain(json!({"note": "x"})), false),
            ("native owner alice", native("alice"), true),
            ("native owner bob", native("bob"), false),
            ("native note", edge_properties(json!({"note": "x"})), false),
        ] {
            let put = crate::control::security::rls::admit_compiled_write_image(
                &policy,
                &bytes,
                1,
                "knows",
                &nodedb_crs::CrsContext::builtin_only(),
            );
            let delete = admit_edge_properties(
                &check,
                Some(&bytes),
                1,
                "knows",
                &nodedb_crs::CrsContext::builtin_only(),
            );
            assert_eq!(put.is_ok(), admitted, "put {what}");
            assert_eq!(delete.is_ok(), admitted, "delete {what}");
        }
    }

    /// JSON text is not the stored encoding, so it carries no decodable map.
    #[test]
    fn json_text_properties_are_not_a_property_map() {
        assert!(
            admit_edge_properties(
                &RlsWriteCheck::Predicate(owner_policy("alice")),
                Some(br#"{"owner":"alice"}"#),
                1,
                "knows",
                &nodedb_crs::CrsContext::builtin_only()
            )
            .is_err()
        );
    }

    /// An edge with no live version, an empty `PROPERTIES` clause, or a body
    /// that is not a map gives the predicate nothing to test, so each denies
    /// rather than being admitted by omission.
    #[test]
    fn an_edge_without_a_decodable_property_object_is_rejected() {
        let policy = RlsWriteCheck::Predicate(owner_policy("alice"));
        assert!(
            admit_edge_properties(
                &policy,
                None,
                1,
                "knows",
                &nodedb_crs::CrsContext::builtin_only()
            )
            .is_err()
        );
        assert!(
            admit_edge_properties(
                &policy,
                Some(b""),
                1,
                "knows",
                &nodedb_crs::CrsContext::builtin_only()
            )
            .is_err()
        );
        assert!(
            admit_edge_properties(
                &policy,
                Some(&edge_properties(json!([1, 2]))),
                1,
                "knows",
                &nodedb_crs::CrsContext::builtin_only()
            )
            .is_err()
        );
    }

    /// A filter payload that does not deserialize denies rather than passing
    /// the row through unchecked.
    #[test]
    fn a_corrupt_check_denies() {
        assert!(
            admit_row(
                &RlsWriteCheck::Predicate(vec![0xFF, 0xFE]),
                &json!({"owner": "alice"}),
                1,
                "orders",
                &nodedb_crs::CrsContext::builtin_only()
            )
            .is_err()
        );
    }
}
