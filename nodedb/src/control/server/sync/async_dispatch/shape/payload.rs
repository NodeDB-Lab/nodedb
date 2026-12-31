// SPDX-License-Identifier: BUSL-1.1

//! Snapshot payload finalization: subscriber redaction, then shape-predicate
//! filtering.
//!
//! A shape snapshot seeds an offline replica, so whatever leaves here is
//! persisted on the device rather than merely displayed once. The Data-Plane
//! payload arrives as a msgpack array of `{id, data, valid_from_ms,
//! valid_until_ms}` envelopes. `data` is the stored row map verbatim, and the
//! two bounds are its current version's stored interval. It ships as-is
//! — it never reaches the named-projection shaping core where a SELECT's rows
//! are redacted. The subscriber's column-redaction rules are therefore applied
//! to those stored bytes here, through the same
//! [`RedactionStore::apply_flat_row`](crate::control::security::redaction::RedactionStore::apply_flat_row)
//! matching every other delivery path uses.

use tracing::warn;

use nodedb_types::filter::MetadataFilter;
use nodedb_types::sync::wire::ShapeSnapshotRefusal;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::jwks::registry::VerifiedJwtClaims;
use crate::control::security::redaction::RedactionStore;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::response_shape::redaction::{
    QueryRedaction, redact_document_row_bytes,
};
use crate::control::server::sync::shape::handler::ShapeSnapshotData;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::snapshot::SnapshotFailure;

/// Resolve the subscriber's redaction inputs for one snapshot dispatch.
///
/// Resolved once per snapshot rather than per row, and from the same
/// `RequestAuthScope` the dispatch itself authorizes against, so the roles a
/// policy is keyed on cannot disagree with the roles the read was authorized
/// under.
pub(super) fn snapshot_redaction(
    shared: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    verified_jwt: Option<&VerifiedJwtClaims>,
    session_id: Option<&str>,
    plan: &PhysicalPlan,
) -> crate::Result<QueryRedaction> {
    let mut builder = RequestAuthScope::builder(identity, shared.auth_stores())
        .with_session_database(Some(database_id))
        .with_optional_verified_jwt(verified_jwt);
    if let Some(session_id) = session_id {
        builder = builder.with_session_id(session_id);
    }
    let scope = builder.build()?;
    Ok(QueryRedaction::for_plan(
        identity.tenant_id,
        database_id,
        scope.auth(),
        plan,
    ))
}

/// The first shape-predicate field a redaction rule covers, if any.
///
/// A shape predicate is evaluated on the server against the STORED values, and
/// only matching rows are shipped. So a predicate naming a redacted column
/// discloses that column one probe at a time through row *presence*: a
/// subscriber that may not read `ssn` can still subscribe with `ssn = '...'`
/// and learn the answer from whether the snapshot comes back empty — masking
/// the delivered cell protects nothing. There is no correct filtering here, so
/// the caller refuses the subscription, mirroring how the plan-level refusal
/// resolves an aggregate over a redacted column.
///
/// An undecodable predicate reports `None`: it names no field this can act on,
/// and [`finalize_snapshot`] refuses it with a snapshot reject.
pub(in crate::control::server::sync) fn predicate_redacted_field(
    predicate_bytes: &[u8],
    redaction: &QueryRedaction,
    store: &RedactionStore,
) -> Option<String> {
    if predicate_bytes.is_empty() || !redaction.has_any_rule(store) {
        return None;
    }
    let filter = zerompk::from_msgpack::<MetadataFilter>(predicate_bytes).ok()?;

    let mut fields = Vec::new();
    if !collect_predicate_fields(&filter, &mut fields) {
        // A predicate shape this cannot read might name a redacted column, so
        // it is reported as if it did.
        return Some("<unreadable predicate>".to_string());
    }
    fields
        .into_iter()
        .find(|field| redaction.field_has_rule(store, field))
}

/// Collect every field name `filter` tests, returning false when a variant
/// this does not recognize is reached.
fn collect_predicate_fields(filter: &MetadataFilter, out: &mut Vec<String>) -> bool {
    match filter {
        MetadataFilter::Eq { field, .. }
        | MetadataFilter::Ne { field, .. }
        | MetadataFilter::Gt { field, .. }
        | MetadataFilter::Gte { field, .. }
        | MetadataFilter::Lt { field, .. }
        | MetadataFilter::Lte { field, .. } => out.push(field.clone()),
        MetadataFilter::In { field, .. } | MetadataFilter::NotIn { field, .. } => {
            out.push(field.clone())
        }
        MetadataFilter::And(children) | MetadataFilter::Or(children) => {
            for child in children {
                if !collect_predicate_fields(child, out) {
                    return false;
                }
            }
        }
        MetadataFilter::Not(child) => return collect_predicate_fields(child, out),
        // `MetadataFilter` is `#[non_exhaustive]`, so a variant added to it
        // lands here. Reporting it as unreadable keeps this fail-closed: an
        // unrecognized predicate must not be assumed to name only unprotected
        // columns.
        _ => return false,
    }
    true
}

/// Everything needed to turn a raw snapshot payload into the delivered
/// snapshot.
pub(super) struct SnapshotPayload<'a> {
    /// Raw Data-Plane scan payload: a msgpack array of stamped envelopes.
    pub payload: Vec<u8>,
    /// One serialized `MetadataFilter` per shape the snapshot covers. A row
    /// is delivered when any of them matches it. An empty predicate matches
    /// every row.
    pub predicates: &'a [&'a [u8]],
    pub shape_id: &'a str,
    pub redaction: &'a QueryRedaction,
    pub store: &'a RedactionStore,
}

/// Redact a raw snapshot payload, then filter it by the shape predicate.
///
/// Redaction runs BEFORE the predicate so no row is ever evaluated in a state
/// the subscriber may not see. That ordering is only safe because
/// [`predicate_redacted_field`] has already refused any predicate naming a
/// redacted column — for every predicate that survives that gate, the fields it
/// tests are untouched by redaction and the two orders select identical rows.
///
/// Returns a [`SnapshotFailure`] when the payload cannot be delivered
/// safely. The caller then answers a snapshot reject and sends no snapshot.
/// An empty snapshot is not a substitute: it asserts the shape matches
/// nothing, and a client that believes it holds a complete baseline never
/// asks again.
pub(super) fn finalize_snapshot(
    req: SnapshotPayload<'_>,
) -> Result<ShapeSnapshotData, SnapshotFailure> {
    use crate::control::server::sync::shape::handler::decode_document_or_empty;
    use crate::data::executor::response_codec::{encode_stamped_document_rows, scan_stamped_rows};
    use nodedb_query::metadata_filter::matches_metadata_filter;

    // A shape snapshot is a stamped document scan: `{id, data,
    // valid_from_ms, valid_until_ms}` envelopes. A payload in no such shape
    // cannot be delivered safely, so the subscriber is told its snapshot
    // failed.
    let docs = match scan_stamped_rows(&req.payload) {
        Ok(docs) => docs,
        Err(err) => {
            warn!(
                shape_id = req.shape_id,
                error = %err,
                "shape snapshot: the scan payload does not split into rows; sending a \
                 snapshot reject"
            );
            return Err(SnapshotFailure::new(
                ShapeSnapshotRefusal::MalformedRows,
                format!("the scan payload does not split into rows: {err}"),
            ));
        }
    };

    let redacting = req.redaction.has_any_rule(req.store);

    // Nothing to rewrite and nothing to filter: the payload is delivered
    // byte-identical, never round-tripped through a decode.
    let unfiltered = req.predicates.iter().any(|predicate| predicate.is_empty());
    if unfiltered && !redacting {
        let doc_count = docs.len();
        return Ok(ShapeSnapshotData {
            data: req.payload,
            doc_count,
        });
    }

    let filters = if unfiltered {
        None
    } else {
        let mut filters = Vec::with_capacity(req.predicates.len());
        for predicate in req.predicates {
            match zerompk::from_msgpack::<MetadataFilter>(predicate) {
                Ok(filter) => filters.push(filter),
                Err(err) => {
                    warn!(
                        shape_id = req.shape_id,
                        error = %err,
                        "shape snapshot: failed to decode predicate; sending a snapshot reject"
                    );
                    return Err(SnapshotFailure::new(
                        ShapeSnapshotRefusal::InvalidPredicate,
                        format!("the shape predicate does not decode: {err}"),
                    ));
                }
            }
        }
        Some(filters)
    };

    let row_redaction = redacting.then_some(req.redaction);
    let mut matching = Vec::new();
    let mut carried_crdt_bytes = Vec::new();

    for mut row in docs {
        if carried_crdt_bytes.is_empty() && !row.crdt_bytes.is_empty() {
            carried_crdt_bytes = std::mem::take(&mut row.crdt_bytes);
        }
        if !redact_document_row_bytes(row_redaction, req.store, &mut row.data) {
            warn!(
                shape_id = req.shape_id,
                "shape snapshot: a row covered by a redaction policy could not be \
                 rewritten; sending a snapshot reject"
            );
            return Err(SnapshotFailure::new(
                ShapeSnapshotRefusal::MalformedRows,
                "a row covered by a redaction policy could not be rewritten",
            ));
        }
        let matches = match &filters {
            Some(filters) => {
                let doc = decode_document_or_empty(&row.data);
                filters
                    .iter()
                    .any(|filter| matches_metadata_filter(&doc, filter))
            }
            None => true,
        };
        if matches {
            matching.push(row);
        }
    }

    if !carried_crdt_bytes.is_empty()
        && let Some(first) = matching.first_mut()
        && first.crdt_bytes.is_empty()
    {
        first.crdt_bytes = carried_crdt_bytes;
    }

    // Each row keeps the stored interval its envelope named.
    let doc_count = matching.len();
    Ok(ShapeSnapshotData {
        data: encode_stamped_document_rows(&matching),
        doc_count,
    })
}

#[cfg(test)]
#[path = "payload_tests.rs"]
mod tests;
