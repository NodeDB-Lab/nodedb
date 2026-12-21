// SPDX-License-Identifier: BUSL-1.1

//! Answer a peer's storage share request from this node's latest sample.
//!
//! The answer reads the published share and never reads the cores, so a
//! request costs one encode.

use std::time::Instant;

use nodedb_cluster::error::{ClusterError, Result as ClusterResult};
use nodedb_cluster::storage_share::{decode_request, encode_response};
use nodedb_cluster::wire::{VShardEnvelope, VShardMessageType};

use crate::control::state::SharedState;

use super::share_wire::share_to_wire;

/// Answer the `StorageShareRequest` envelope `envelope` with a serialized
/// `StorageShareResponse` envelope. Any other message type is refused.
pub fn answer_storage_share(
    state: &SharedState,
    envelope: &VShardEnvelope,
) -> ClusterResult<Vec<u8>> {
    match envelope.msg_type {
        VShardMessageType::StorageShareRequest => {}
        other => {
            return Err(ClusterError::Transport {
                detail: format!(
                    "storage share: a {other:?} envelope arrived as a request; only \
                     StorageShareRequest is served"
                ),
            });
        }
    }
    decode_request(&envelope.payload)?;
    let latest = state.storage_shares.latest();
    let response = share_to_wire(state.node_id, latest.as_deref(), Instant::now());
    let reply = VShardEnvelope::new(
        VShardMessageType::StorageShareResponse,
        envelope.target_node,
        envelope.source_node,
        envelope.vshard_id,
        encode_response(&response)?,
    );
    Ok(reply.to_bytes())
}

#[cfg(test)]
#[path = "serve_tests.rs"]
mod tests;
