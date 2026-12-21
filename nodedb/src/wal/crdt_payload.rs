// SPDX-License-Identifier: BUSL-1.1

//! Self-describing WAL payloads for CRDT delta records.
//!
//! Every payload starts with the format version byte, then a shape tag.
//! Writers encode the signed shape for a signed sync delta and the unsigned
//! shape otherwise. Decode accepts those two shapes at
//! `CRDT_DELTA_WAL_FORMAT_VERSION` only. A document delta always carries its
//! row's bound surrogate, and a snapshot import carries no row identity. Any
//! other version or shape is refused with a typed [`CrdtDeltaWalError`].

use nodedb_physical::physical_plan::ValidTimeChange;
use nodedb_types::Surrogate;
use nodedb_types::sync::wire::SyncProvenance;

/// Format version of every CRDT delta WAL payload.
const CRDT_DELTA_WAL_FORMAT_VERSION: u8 = 1;
/// Shape tag of a payload with no signing admission.
const CRDT_DELTA_SHAPE_UNSIGNED: u8 = 1;
/// Shape tag of a payload that carries signing admission metadata.
const CRDT_DELTA_SHAPE_SIGNED: u8 = 2;

/// Admission metadata of a signed sync delta.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CrdtDeltaSigning {
    pub auth_user_id: u64,
    pub auth_device_id: u64,
    pub auth_seq_no: u64,
    pub delta_signature: [u8; 32],
    pub required: bool,
}

/// What a CRDT delta record writes into.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CrdtDeltaTarget {
    /// One document's delta. `surrogate` is the row's bound identity and is
    /// never `Surrogate::ZERO`; [`CrdtDeltaTarget::document`] refuses it.
    Document {
        document_id: String,
        surrogate: Surrogate,
    },
    /// A per-collection snapshot import. It binds no row identity.
    Collection,
}

impl CrdtDeltaTarget {
    /// A document target. Refuses `Surrogate::ZERO`: a delta record without
    /// its row's identity cannot rebuild the row's projection on replay.
    pub(crate) fn document(
        document_id: String,
        surrogate: Surrogate,
    ) -> Result<Self, CrdtDeltaWalError> {
        if surrogate == Surrogate::ZERO {
            return Err(CrdtDeltaWalError::UnboundDocument { document_id });
        }
        Ok(Self::Document {
            document_id,
            surrogate,
        })
    }

    /// The wire pair `(document_id, surrogate)`: both set, or both absent.
    fn to_wire(&self) -> (Option<String>, Option<u32>) {
        match self {
            Self::Document {
                document_id,
                surrogate,
            } => (Some(document_id.clone()), Some(surrogate.as_u32())),
            Self::Collection => (None, None),
        }
    }

    fn from_wire(
        document_id: Option<String>,
        surrogate: Option<u32>,
    ) -> Result<Self, CrdtDeltaWalError> {
        match (document_id, surrogate) {
            (Some(document_id), Some(surrogate)) => {
                Self::document(document_id, Surrogate::new(surrogate))
            }
            (None, None) => Ok(Self::Collection),
            (document_id, surrogate) => Err(CrdtDeltaWalError::PartialTarget {
                has_document_id: document_id.is_some(),
                has_surrogate: surrogate.is_some(),
            }),
        }
    }
}

/// A CRDT delta record that cannot be written or replayed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum CrdtDeltaWalError {
    /// A document delta carries `Surrogate::ZERO`.
    #[error("CRDT delta for document '{document_id}' carries no surrogate")]
    UnboundDocument { document_id: String },

    /// The record carries a document id without a surrogate, or the reverse.
    #[error(
        "CRDT delta target is partial (document id present: {has_document_id}, \
         surrogate present: {has_surrogate})"
    )]
    PartialTarget {
        has_document_id: bool,
        has_surrogate: bool,
    },

    /// The payload is not the unsigned or the signed shape at the current
    /// format version.
    #[error(
        "CRDT delta payload is neither the unsigned nor the signed shape at format version {}",
        CRDT_DELTA_WAL_FORMAT_VERSION
    )]
    UnknownShape,

    /// The payload did not encode.
    #[error("cannot encode CRDT delta payload: {source}")]
    Encode {
        #[source]
        source: zerompk::Error,
    },
}

/// Normalized CRDT WAL payload used by replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CrdtDeltaWalPayload {
    pub bytes: Vec<u8>,
    pub collection: String,
    pub provenance: Option<SyncProvenance>,
    pub expected_frontier_digest: Option<[u8; 32]>,
    pub target: CrdtDeltaTarget,
    pub signing: Option<CrdtDeltaSigning>,
    /// The peer that produced the delta. Replay validates under it, so a
    /// dead-letter entry replay stores names the same peer the live apply did.
    pub peer_id: u64,
    /// The valid-time change the row version takes. Replay stamps the
    /// projected version with it, as the live apply did.
    pub valid_time: ValidTimeChange,
    /// The record moves the row's valid interval only. `bytes` is empty, and
    /// replay re-projects the row's current body with `valid_time`.
    pub interval_only: bool,
}

#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
struct CrdtDeltaWalPayloadSigned {
    version: u8,
    shape: u8,
    bytes: Vec<u8>,
    collection: String,
    provenance: Option<SyncProvenance>,
    expected_frontier_digest: Option<[u8; 32]>,
    document_id: Option<String>,
    surrogate: Option<u32>,
    peer_id: u64,
    valid_time: ValidTimeChange,
    auth_user_id: u64,
    auth_device_id: u64,
    auth_seq_no: u64,
    delta_signature: [u8; 32],
    signing_required: bool,
    interval_only: bool,
}

#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
struct CrdtDeltaWalPayloadUnsigned {
    version: u8,
    shape: u8,
    bytes: Vec<u8>,
    collection: String,
    provenance: Option<SyncProvenance>,
    expected_frontier_digest: Option<[u8; 32]>,
    document_id: Option<String>,
    surrogate: Option<u32>,
    peer_id: u64,
    valid_time: ValidTimeChange,
    interval_only: bool,
}

impl CrdtDeltaWalPayload {
    pub(crate) fn new(
        bytes: Vec<u8>,
        collection: String,
        provenance: Option<SyncProvenance>,
        expected_frontier_digest: Option<[u8; 32]>,
        target: CrdtDeltaTarget,
    ) -> Self {
        Self {
            bytes,
            collection,
            provenance,
            expected_frontier_digest,
            target,
            signing: None,
            peer_id: 0,
            valid_time: ValidTimeChange::default(),
            interval_only: false,
        }
    }

    pub(crate) fn with_interval_only(mut self, interval_only: bool) -> Self {
        self.interval_only = interval_only;
        self
    }

    pub(crate) fn with_signing(mut self, signing: CrdtDeltaSigning) -> Self {
        self.signing = Some(signing);
        self
    }

    pub(crate) fn with_peer_id(mut self, peer_id: u64) -> Self {
        self.peer_id = peer_id;
        self
    }

    pub(crate) fn with_valid_time(mut self, valid_time: ValidTimeChange) -> Self {
        self.valid_time = valid_time;
        self
    }

    /// Encode the signed shape when signing is set, else the unsigned shape.
    pub(crate) fn encode(&self) -> Result<Vec<u8>, CrdtDeltaWalError> {
        let (document_id, surrogate) = self.target.to_wire();
        let encoded = match self.signing {
            Some(signing) => zerompk::to_msgpack_vec(&CrdtDeltaWalPayloadSigned {
                version: CRDT_DELTA_WAL_FORMAT_VERSION,
                shape: CRDT_DELTA_SHAPE_SIGNED,
                bytes: self.bytes.clone(),
                collection: self.collection.clone(),
                provenance: self.provenance.clone(),
                expected_frontier_digest: self.expected_frontier_digest,
                document_id,
                surrogate,
                peer_id: self.peer_id,
                valid_time: self.valid_time,
                auth_user_id: signing.auth_user_id,
                auth_device_id: signing.auth_device_id,
                auth_seq_no: signing.auth_seq_no,
                delta_signature: signing.delta_signature,
                signing_required: signing.required,
                interval_only: self.interval_only,
            }),
            None => zerompk::to_msgpack_vec(&CrdtDeltaWalPayloadUnsigned {
                version: CRDT_DELTA_WAL_FORMAT_VERSION,
                shape: CRDT_DELTA_SHAPE_UNSIGNED,
                bytes: self.bytes.clone(),
                collection: self.collection.clone(),
                provenance: self.provenance.clone(),
                expected_frontier_digest: self.expected_frontier_digest,
                document_id,
                surrogate,
                peer_id: self.peer_id,
                valid_time: self.valid_time,
                interval_only: self.interval_only,
            }),
        };
        encoded.map_err(|source| CrdtDeltaWalError::Encode { source })
    }

    /// Decode the signed or the unsigned shape at the current format version.
    /// No missing-field defaults or arity widening are used, and a document
    /// delta without its surrogate is refused.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, CrdtDeltaWalError> {
        if let Ok(signed) = zerompk::from_msgpack::<CrdtDeltaWalPayloadSigned>(bytes)
            && signed.version == CRDT_DELTA_WAL_FORMAT_VERSION
            && signed.shape == CRDT_DELTA_SHAPE_SIGNED
        {
            return Ok(Self::new(
                signed.bytes,
                signed.collection,
                signed.provenance,
                signed.expected_frontier_digest,
                CrdtDeltaTarget::from_wire(signed.document_id, signed.surrogate)?,
            )
            .with_signing(CrdtDeltaSigning {
                auth_user_id: signed.auth_user_id,
                auth_device_id: signed.auth_device_id,
                auth_seq_no: signed.auth_seq_no,
                delta_signature: signed.delta_signature,
                required: signed.signing_required,
            })
            .with_peer_id(signed.peer_id)
            .with_valid_time(signed.valid_time)
            .with_interval_only(signed.interval_only));
        }
        if let Ok(unsigned) = zerompk::from_msgpack::<CrdtDeltaWalPayloadUnsigned>(bytes)
            && unsigned.version == CRDT_DELTA_WAL_FORMAT_VERSION
            && unsigned.shape == CRDT_DELTA_SHAPE_UNSIGNED
        {
            return Ok(Self::new(
                unsigned.bytes,
                unsigned.collection,
                unsigned.provenance,
                unsigned.expected_frontier_digest,
                CrdtDeltaTarget::from_wire(unsigned.document_id, unsigned.surrogate)?,
            )
            .with_peer_id(unsigned.peer_id)
            .with_valid_time(unsigned.valid_time)
            .with_interval_only(unsigned.interval_only));
        }
        Err(CrdtDeltaWalError::UnknownShape)
    }
}

#[cfg(test)]
#[path = "crdt_payload_tests.rs"]
mod tests;
