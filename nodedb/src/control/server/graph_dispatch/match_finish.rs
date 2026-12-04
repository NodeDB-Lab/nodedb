// SPDX-License-Identifier: BUSL-1.1

//! The coordinator's tail of a MATCH: the merged rows of every core and
//! shard take DISTINCT, ORDER BY, OFFSET and LIMIT here, once
//! (`pattern::executor::finish_match_rows`), before a client sees them.

use super::match_docs::{DocCut, finish_match_rows_with_docs};
use crate::bridge::envelope::Payload;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use crate::engine::graph::pattern::ast::MatchQuery;
use crate::engine::graph::pattern::executor::{BindingRow, rows_to_msgpack};
use crate::types::{DatabaseId, TxnId};

/// Decode a bare msgpack rows array (the shape `rows_to_msgpack` produces and
/// `unwrap_match_envelope` returns) into typed binding rows. Each row is a
/// native tagged object. An empty payload is an empty row set.
pub(crate) fn decode_match_rows(payload: &[u8]) -> crate::Result<Vec<BindingRow>> {
    if payload.is_empty() {
        return Ok(Vec::new());
    }
    let rows = zerompk::from_msgpack::<Vec<nodedb_types::Value>>(payload).map_err(|e| {
        crate::Error::Codec {
            detail: format!("MATCH: invalid rows array: {e}"),
        }
    })?;
    rows.into_iter()
        .enumerate()
        .map(|(index, row)| match row {
            nodedb_types::Value::Object(fields) => Ok(fields),
            other => Err(crate::Error::Codec {
                detail: format!(
                    "MATCH: row {index} is a {} value, not an object",
                    other.type_name()
                ),
            }),
        })
        .collect()
}

/// The merged rows payload with the query's window applied, re-encoded for
/// the native row transport. `query_bytes` is the serialized `MatchQuery`
/// the plan carries. A query that reads node properties has the documents of
/// its nodes fetched first (`finish_match_rows_with_docs`).
pub(crate) async fn finish_match_payload(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    query_bytes: &[u8],
    payload: &Payload,
    cut: DocCut,
    txn_id: Option<TxnId>,
) -> crate::Result<Payload> {
    let query: MatchQuery =
        zerompk::from_msgpack(query_bytes).map_err(|e| crate::Error::Codec {
            detail: format!("MATCH: invalid query: {e}"),
        })?;
    let rows = finish_match_rows_with_docs(
        state,
        identity,
        database_id,
        &query,
        decode_match_rows(payload.as_ref())?,
        cut,
        txn_id,
    )
    .await?;
    Ok(Payload::from_vec(rows_to_msgpack(&rows)?))
}
