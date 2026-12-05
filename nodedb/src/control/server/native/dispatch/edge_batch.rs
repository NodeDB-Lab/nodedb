// SPDX-License-Identifier: BUSL-1.1

//! Native transport for `EdgePutBatch` / `EdgeDeleteBatch`: decode the
//! edges and hand them to the same handlers `GRAPH INSERT EDGE` and
//! `GRAPH DELETE EDGE` run. A request is one unit, as one statement is: the
//! same edge cap, write grant and per-edge write policy apply, and the
//! answer counts the edges written. As for the single-edge opcodes, the
//! collection name is lower-cased and the tenant quota is checked first. A
//! configured `max_batch_size` caps the edges of one request, as it caps
//! the vectors and documents of the other batch opcodes.

use nodedb_types::protocol::{EdgeDeleteBatch, EdgePutBatch, NativeResponse, TextFields};

use crate::control::server::shared::ddl::neutral::graph_ops::{edge_delete, edge_insert};
use crate::control::server::shared::session::DmlTxnCtx;

use super::batch_admission::{batch_size_refusal, decode_batch};
use super::sql_planned::{autocommit_sync_database, mirror_confirmed};
use super::{DispatchCtx, ddl_result_to_native, error_to_native};

/// The name a request over `max_batch_size` is refused under.
const EDGE_BATCH_LIMIT: &str = "max_batch_size(edges)";

/// The request's lower-cased `collection` and its `payload` decoded as `B`.
/// A refused request is the boxed error response to send.
fn decode<B>(
    ctx: &DispatchCtx<'_>,
    op: &str,
    seq: u64,
    fields: &TextFields,
) -> Result<(String, B), Box<NativeResponse>>
where
    B: for<'a> zerompk::FromMessagePack<'a>,
{
    let (collection, batch) = decode_batch(ctx, op, seq, fields)?;
    let collection = crate::control::server::shared::request_collection::request_collection(
        ctx.database_id(),
        collection,
    )
    .map_err(|e| Box::new(error_to_native(seq, &e)))?;
    Ok((collection, batch))
}

/// Insert the request's edges into the collection it names.
pub(crate) async fn handle_edge_put_batch(
    ctx: &DispatchCtx<'_>,
    seq: u64,
    fields: &TextFields,
) -> NativeResponse {
    let (collection, batch) = match decode::<EdgePutBatch>(ctx, "EdgePutBatch", seq, fields) {
        Ok(decoded) => decoded,
        Err(response) => return *response,
    };
    if let Some(refusal) = batch_size_refusal(ctx, seq, EDGE_BATCH_LIMIT, batch.edges.len()) {
        return refusal;
    }
    if ctx.sessions.is_read_only_transaction(ctx.peer_addr) {
        return error_to_native(
            seq,
            &crate::Error::ReadOnlyTransaction {
                statement: "GRAPH INSERT EDGE".to_owned(),
            },
        );
    }
    let txn_ctx = DmlTxnCtx {
        sessions: ctx.sessions,
        session_id: ctx.peer_addr.into(),
    };
    let _request = ctx.state.tenant_request_guard(ctx.tenant_id());
    let result = match edge_insert::edge_inserts_from_writes(batch.edges) {
        Ok(edges) => {
            edge_insert::insert_edges(
                ctx.state,
                ctx.identity,
                ctx.database_id(),
                collection,
                edges,
                &txn_ctx,
            )
            .await
        }
        Err(e) => Err(e),
    };
    let sync_database = autocommit_sync_database(ctx);
    mirror_confirmed(ctx, seq, sync_database, ddl_result_to_native(seq, result)).await
}

/// Delete the request's edges from the collection it names.
pub(crate) async fn handle_edge_delete_batch(
    ctx: &DispatchCtx<'_>,
    seq: u64,
    fields: &TextFields,
) -> NativeResponse {
    let (collection, batch) = match decode::<EdgeDeleteBatch>(ctx, "EdgeDeleteBatch", seq, fields) {
        Ok(decoded) => decoded,
        Err(response) => return *response,
    };
    if let Some(refusal) = batch_size_refusal(ctx, seq, EDGE_BATCH_LIMIT, batch.edges.len()) {
        return refusal;
    }
    if ctx.sessions.is_read_only_transaction(ctx.peer_addr) {
        return error_to_native(
            seq,
            &crate::Error::ReadOnlyTransaction {
                statement: "GRAPH DELETE EDGE".to_owned(),
            },
        );
    }
    let txn_ctx = DmlTxnCtx {
        sessions: ctx.sessions,
        session_id: ctx.peer_addr.into(),
    };
    let _request = ctx.state.tenant_request_guard(ctx.tenant_id());
    let result = edge_delete::delete_edges(
        ctx.state,
        ctx.identity,
        ctx.database_id(),
        collection,
        batch.edges.into_iter().map(Into::into).collect(),
        &txn_ctx,
    )
    .await;
    let sync_database = autocommit_sync_database(ctx);
    mirror_confirmed(ctx, seq, sync_database, ddl_result_to_native(seq, result)).await
}
