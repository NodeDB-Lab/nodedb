// SPDX-License-Identifier: BUSL-1.1

//! Minimal WebSocket sync-protocol test client.
//!
//! Test-only infra for driving the Lite↔Origin sync WebSocket end-to-end:
//! performs a Trust-mode handshake, then pushes CRDT deltas and reports
//! back whether the server acked or rejected each one. Each delta states its
//! collection's incarnation, learned from the server's `CollectionSchema`
//! announce as a Lite client learns it. Not a library-grade
//! client — errors are returned as `String` since this crate is test
//! infrastructure, not production code.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

use nodedb_types::Hlc;
use nodedb_types::sync::wire::{
    CollectionDescriptor, CollectionSchemaRejectMsg, CollectionSchemaSyncMsg, DeltaAckMsg,
    DeltaPushMsg, DeltaRejectMsg, HandshakeAckMsg, HandshakeMsg, SyncFrame, SyncMessageType,
};

/// Bound on how long a single frame receive may take before the test client
/// gives up and reports a timeout error.
const RECV_TIMEOUT: Duration = Duration::from_secs(10);

/// Outcome of a single `push_delta` call.
#[derive(Debug)]
pub enum DeltaOutcome {
    Ack(DeltaAckMsg),
    Reject(DeltaRejectMsg),
}

/// The server's answer to one `push_collection_schema` call.
#[derive(Debug)]
pub enum SchemaOutcome {
    /// The collection the server holds, with its incarnation.
    Held(Box<CollectionSchemaSyncMsg>),
    /// The server refused the announce.
    Reject(CollectionSchemaRejectMsg),
}

/// A connected, handshake-completed sync WebSocket test client.
pub struct SyncTestClient {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    pub(crate) producer_id: u64,
    pub(crate) epoch: u64,
    pub(crate) next_seq: u64,
    /// The per-user delta signing key the handshake issued. All zeros when
    /// the server issued none.
    pub(crate) delta_signing_key: [u8; 32],
    /// The `creation_hlc` of every collection the server announced.
    incarnations: HashMap<String, Hlc>,
}

pub use crate::sync_client_signed::SignedValidTime;

/// The signature fields of one pushed delta.
pub(crate) struct DeltaSignature {
    pub(crate) device_id: u64,
    pub(crate) signature: [u8; 32],
}

pub(crate) use crate::sync_client_envelope::DeltaEnvelope;

impl SyncTestClient {
    /// Connect to `addr` and perform the Trust-mode handshake as a non-Lite
    /// client: no `lite_id`, so the server assigns no durable producer id.
    pub async fn connect(addr: SocketAddr) -> Result<Self, String> {
        Self::connect_with_lite_id(addr, String::new(), String::new(), 0).await
    }

    /// Connect as a Lite client that authenticates with the bearer token
    /// `jwt`. Only a token-authenticated session on a node with an encrypted
    /// WAL receives a delta signing key. A Trust-mode session never does.
    pub async fn connect_as_lite_with_token(
        addr: SocketAddr,
        jwt: &str,
        lite_id: &str,
        epoch: u64,
    ) -> Result<Self, String> {
        Self::connect_with_lite_id(addr, jwt.to_string(), lite_id.to_string(), epoch).await
    }

    /// Connect as a Lite client with a durable identity.
    ///
    /// A `lite_id` plus a non-zero epoch is what makes the server register a
    /// producer for this connection. Anything that depends on distinguishing
    /// one client from another — peer-id ownership, epoch fencing — is inert
    /// without it, so tests for those must connect this way.
    pub async fn connect_as_lite(
        addr: SocketAddr,
        lite_id: &str,
        epoch: u64,
    ) -> Result<Self, String> {
        Self::connect_with_lite_id(addr, String::new(), lite_id.to_string(), epoch).await
    }

    /// The durable producer id the server assigned to this connection, or `0`
    /// when it connected without a Lite identity.
    pub fn producer_id(&self) -> u64 {
        self.producer_id
    }

    async fn connect_with_lite_id(
        addr: SocketAddr,
        jwt_token: String,
        lite_id: String,
        epoch: u64,
    ) -> Result<Self, String> {
        let url = format!("ws://{addr}");
        let (mut ws, _resp) = connect_async(&url)
            .await
            .map_err(|e| format!("connect_async({url}) failed: {e}"))?;

        let handshake = HandshakeMsg {
            jwt_token,
            vector_clock: HashMap::new(),
            subscribed_shapes: Vec::new(),
            client_version: "test".to_string(),
            lite_id,
            epoch,
            wire_version: nodedb_types::sync::wire::SYNC_WIRE_VERSION,
            last_server_watermark: 0,
        };
        let frame = SyncFrame::try_encode(SyncMessageType::Handshake, &handshake)
            .ok_or_else(|| "failed to encode HandshakeMsg".to_string())?;
        ws.send(Message::Binary(frame.to_bytes().into()))
            .await
            .map_err(|e| format!("failed to send handshake frame: {e}"))?;

        let ack_frame = recv_frame(&mut ws, SyncMessageType::HandshakeAck).await?;
        let ack: HandshakeAckMsg = ack_frame
            .decode_body()
            .ok_or_else(|| "failed to decode HandshakeAckMsg body".to_string())?;
        if !ack.success {
            return Err(format!(
                "handshake rejected by server: {}",
                ack.error.unwrap_or_default()
            ));
        }

        Ok(Self {
            ws,
            producer_id: ack.producer_id,
            epoch: ack.accepted_epoch,
            next_seq: 1,
            delta_signing_key: ack.delta_signing_key,
            incarnations: HashMap::new(),
        })
    }

    /// The per-user delta signing key the handshake issued. All zeros when
    /// the server issued none.
    pub fn delta_signing_key(&self) -> [u8; 32] {
        self.delta_signing_key
    }

    /// Push one unsigned delta whose envelope names the valid interval
    /// `(valid_from_ms, valid_until_ms)`, on the next stream sequence
    /// number, and wait for its ack or reject.
    pub async fn push_delta_with_valid_time(
        &mut self,
        collection: &str,
        document_id: &str,
        ids: (u64, u64),
        delta: Vec<u8>,
        valid_time: (Option<i64>, Option<i64>),
    ) -> Result<DeltaOutcome, String> {
        let (peer_id, mutation_id) = ids;
        let seq = self.next_seq;
        self.next_seq += 1;
        let unsigned = DeltaSignature {
            device_id: 0,
            signature: [0; 32],
        };
        self.send_delta(
            collection,
            document_id,
            (peer_id, mutation_id, seq),
            delta,
            unsigned,
            DeltaEnvelope::interval(valid_time),
        )
        .await
    }

    /// Push one delta for `(collection, document_id)` on the next stream
    /// sequence number and wait for the matching `DeltaAck` or `DeltaReject`
    /// response.
    pub async fn push_delta(
        &mut self,
        collection: &str,
        document_id: &str,
        peer_id: u64,
        mutation_id: u64,
        delta: Vec<u8>,
    ) -> Result<DeltaOutcome, String> {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.push_delta_at_seq(collection, document_id, peer_id, mutation_id, seq, delta)
            .await
    }

    /// Push one delta at an explicitly chosen stream sequence number.
    ///
    /// A real edge client stores the seq assigned at first send on its durable
    /// pending-delta record and reuses it verbatim on every re-send, so a
    /// refusal that Origin reports as retryable comes back at the *same* seq.
    /// [`Self::push_delta`] allocates a fresh seq per call and cannot express
    /// that; this entry point can, which is what makes the held
    /// high-water-mark observable from the client side.
    pub async fn push_delta_at_seq(
        &mut self,
        collection: &str,
        document_id: &str,
        peer_id: u64,
        mutation_id: u64,
        seq: u64,
        delta: Vec<u8>,
    ) -> Result<DeltaOutcome, String> {
        let unsigned = DeltaSignature {
            device_id: 0,
            signature: [0; 32],
        };
        self.send_delta(
            collection,
            document_id,
            (peer_id, mutation_id, seq),
            delta,
            unsigned,
            DeltaEnvelope::default(),
        )
        .await
    }

    /// Send one delta with `signature` and wait for its ack or reject.
    /// `ids` is `(peer_id, mutation_id, seq)`. `envelope` holds the interval
    /// and the interval-only flag the push sends.
    pub(crate) async fn send_delta(
        &mut self,
        collection: &str,
        document_id: &str,
        ids: (u64, u64, u64),
        delta: Vec<u8>,
        signature: DeltaSignature,
        envelope: DeltaEnvelope,
    ) -> Result<DeltaOutcome, String> {
        let (peer_id, mutation_id, seq) = ids;
        let DeltaEnvelope {
            valid_from_ms,
            valid_until_ms,
            interval_only,
        } = envelope;
        let collection_incarnation = self.incarnation(collection).await?;
        let device_sent_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
            .unwrap_or(0);
        let push = DeltaPushMsg {
            collection: collection.to_string(),
            document_id: document_id.to_string(),
            checksum: crc32c::crc32c(&delta),
            delta,
            peer_id,
            mutation_id,
            valid_from_ms,
            valid_until_ms,
            interval_only,
            device_sent_ms,
            producer_id: self.producer_id,
            epoch: self.epoch,
            seq,
            device_id: signature.device_id,
            delta_signature: signature.signature,
            collection_incarnation,
        };
        let frame = SyncFrame::try_encode(SyncMessageType::DeltaPush, &push)
            .ok_or_else(|| "failed to encode DeltaPushMsg".to_string())?;
        self.ws
            .send(Message::Binary(frame.to_bytes().into()))
            .await
            .map_err(|e| format!("failed to send DeltaPush frame: {e}"))?;

        loop {
            let frame = self.recv_next_frame().await?;
            match frame.msg_type {
                SyncMessageType::DeltaAck => {
                    let ack: DeltaAckMsg = frame
                        .decode_body()
                        .ok_or_else(|| "failed to decode DeltaAckMsg body".to_string())?;
                    return Ok(DeltaOutcome::Ack(ack));
                }
                SyncMessageType::DeltaReject => {
                    let reject: DeltaRejectMsg = frame
                        .decode_body()
                        .ok_or_else(|| "failed to decode DeltaRejectMsg body".to_string())?;
                    return Ok(DeltaOutcome::Reject(reject));
                }
                _ => continue,
            }
        }
    }

    /// Announce a collection descriptor to the server and wait for its answer.
    ///
    /// The server answers with the collection it holds, or with a typed
    /// refusal. A held answer also records the collection's incarnation.
    pub async fn push_collection_schema(
        &mut self,
        descriptor: CollectionDescriptor,
        creation_hlc: Hlc,
    ) -> Result<SchemaOutcome, String> {
        let name = descriptor.name.clone();
        let msg = CollectionSchemaSyncMsg {
            descriptor,
            creation_hlc,
        };
        let frame = SyncFrame::new_msgpack(SyncMessageType::CollectionSchema, &msg)
            .ok_or_else(|| "failed to encode CollectionSchemaSyncMsg".to_string())?;
        self.ws
            .send(Message::Binary(frame.to_bytes().into()))
            .await
            .map_err(|e| format!("failed to send CollectionSchema frame: {e}"))?;

        loop {
            let frame = self.recv_next_frame().await?;
            match frame.msg_type {
                SyncMessageType::CollectionSchema => {
                    let held: CollectionSchemaSyncMsg = frame.decode_body().ok_or_else(|| {
                        "failed to decode CollectionSchemaSyncMsg body".to_string()
                    })?;
                    if held.descriptor.name == name {
                        return Ok(SchemaOutcome::Held(Box::new(held)));
                    }
                }
                SyncMessageType::CollectionSchemaReject => {
                    let reject: CollectionSchemaRejectMsg =
                        frame.decode_body().ok_or_else(|| {
                            "failed to decode CollectionSchemaRejectMsg body".to_string()
                        })?;
                    if reject.name == name {
                        return Ok(SchemaOutcome::Reject(reject));
                    }
                }
                _ => continue,
            }
        }
    }

    /// Subscribe to a Document shape covering all documents in `collection`
    /// (empty predicate). Fire-and-forget: the server's response frames — a
    /// `CollectionSchema` announce followed by the `ShapeSnapshot` — are read
    /// by the caller via `recv_next_frame`.
    pub async fn subscribe_document_shape(
        &mut self,
        shape_id: &str,
        collection: &str,
        tenant_id: u32,
    ) -> Result<(), String> {
        use nodedb_types::sync::shape::{ShapeDefinition, ShapeType};
        use nodedb_types::sync::wire::ShapeSubscribeMsg;

        let shape = ShapeDefinition {
            shape_id: shape_id.to_string(),
            tenant_id,
            shape_type: ShapeType::Document {
                collection: collection.to_string(),
                predicate: Vec::new(),
            },
            description: String::new(),
            field_filter: Vec::new(),
        };
        let msg = ShapeSubscribeMsg { shape };
        let frame = SyncFrame::new_msgpack(SyncMessageType::ShapeSubscribe, &msg)
            .ok_or_else(|| "failed to encode ShapeSubscribeMsg".to_string())?;
        self.ws
            .send(Message::Binary(frame.to_bytes().into()))
            .await
            .map_err(|e| format!("failed to send ShapeSubscribe frame: {e}"))?;
        Ok(())
    }

    /// Receive the next binary sync frame from the server, decoded as a
    /// `SyncFrame`. Non-binary frames are skipped. Bounded internally by
    /// `RECV_TIMEOUT`, so callers do not need to wrap this in a timeout to
    /// avoid hanging on a silent server.
    pub async fn recv_next_frame(&mut self) -> Result<SyncFrame, String> {
        let frame = recv_any_frame(&mut self.ws).await?;
        if frame.msg_type == SyncMessageType::CollectionSchema
            && let Some(announce) = frame.decode_body::<CollectionSchemaSyncMsg>()
        {
            self.incarnations
                .insert(announce.descriptor.name, announce.creation_hlc);
        }
        Ok(frame)
    }

    /// The incarnation of `collection` the server announced. When it has not
    /// announced it on this session yet, subscribe to the collection: the
    /// server sends the announce before the snapshot. The server binds the
    /// subscription to the session's tenant, not to the shape's.
    pub async fn incarnation(&mut self, collection: &str) -> Result<Hlc, String> {
        if let Some(hlc) = self.incarnations.get(collection) {
            return Ok(*hlc);
        }
        self.subscribe_document_shape(&format!("{collection}_incarnation"), collection, 0)
            .await?;
        loop {
            self.recv_next_frame().await.map_err(|e| {
                format!("no CollectionSchema announce for collection {collection}: {e}")
            })?;
            if let Some(hlc) = self.incarnations.get(collection) {
                return Ok(*hlc);
            }
        }
    }
}

/// Receive the next binary frame, decode it as a `SyncFrame`, and error out
/// if it isn't of the expected `msg_type`.
async fn recv_frame(
    ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    expect: SyncMessageType,
) -> Result<SyncFrame, String> {
    let frame = recv_any_frame(ws).await?;
    if frame.msg_type != expect {
        return Err(format!(
            "expected frame type {expect:?}, got {:?}",
            frame.msg_type
        ));
    }
    Ok(frame)
}

/// Receive the next binary WebSocket message and decode it as a `SyncFrame`,
/// skipping any non-binary frames, bounded by `RECV_TIMEOUT`.
async fn recv_any_frame(
    ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
) -> Result<SyncFrame, String> {
    tokio::time::timeout(RECV_TIMEOUT, async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Binary(bytes))) => {
                    return SyncFrame::from_bytes(&bytes)
                        .ok_or_else(|| "failed to decode SyncFrame from bytes".to_string());
                }
                Some(Ok(_)) => continue,
                Some(Err(e)) => return Err(format!("WebSocket read error: {e}")),
                None => return Err("WebSocket stream closed unexpectedly".to_string()),
            }
        }
    })
    .await
    .map_err(|_| "timed out waiting for sync frame".to_string())?
}
