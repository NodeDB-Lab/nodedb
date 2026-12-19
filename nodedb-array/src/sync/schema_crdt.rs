// SPDX-License-Identifier: Apache-2.0

//! Loro-backed CRDT schema document for arrays.
//!
//! [`SchemaDoc`] wraps a [`LoroDoc`] to give each array a CRDT-replicated
//! schema. The schema is stored as a MessagePack blob under the key
//! `"content"` in a root Loro map named `"root"`. HLC tracking ensures that
//! schema changes can be causally ordered with cell ops.
//!
//! This is the minimum surface needed for the initial Array sync. ALTER
//! ARRAY support (incremental dimension/attribute add, domain expansion)
//! will build on top of the `replace_schema` path exposed here.

use loro::{LoroDoc, LoroMap, LoroValue};

use crate::error::{ArrayError, ArrayResult};
use crate::schema::array_schema::ArraySchema;
use crate::sync::hlc::{Hlc, HlcGenerator};
use crate::sync::replica_id::ReplicaId;

/// Envelope version for the Loro snapshot bytes produced and consumed by this
/// module.
///
/// Format: `[LORO_FORMAT_VERSION: u8][loro snapshot bytes…]`
///
/// The version is checked on every import. A snapshot of any other version is
/// rejected with a clear error rather than silently corrupting state.
pub const LORO_FORMAT_VERSION: u8 = 1;

/// Maximum enveloped Loro schema snapshot bytes accepted before metadata
/// decoding or import allocation.
pub const MAX_LORO_SCHEMA_SNAPSHOT_BYTES: usize = 16 * 1024 * 1024;
/// Maximum operations physically encoded in an admitted schema snapshot.
pub const MAX_LORO_SCHEMA_SNAPSHOT_OPERATIONS: usize = 100_000;

#[derive(Debug, Clone, Copy)]
struct SchemaSnapshotLimits {
    max_bytes: usize,
    max_operations: usize,
}

impl Default for SchemaSnapshotLimits {
    fn default() -> Self {
        Self {
            max_bytes: MAX_LORO_SCHEMA_SNAPSHOT_BYTES,
            max_operations: MAX_LORO_SCHEMA_SNAPSHOT_OPERATIONS,
        }
    }
}

/// Loro-backed CRDT document tracking a single array's schema.
///
/// The schema is stored as a MessagePack blob at root map key `"content"`.
/// `schema_hlc` is the HLC of the most-recent schema write on this replica;
/// it is compared against the `schema_hlc` embedded in each [`ArrayOp`]
/// header to gate op application.
///
/// `LoroDoc` is not `Clone`, so [`SchemaDoc`] is not `Clone` either.
pub struct SchemaDoc {
    doc: LoroDoc,
    schema_hlc: Hlc,
    replica_id: ReplicaId,
}

impl SchemaDoc {
    /// Create an empty schema doc for `replica_id`.
    ///
    /// `schema_hlc` starts at `Hlc::ZERO`. Call [`SchemaDoc::from_schema`]
    /// or [`SchemaDoc::import_snapshot`] to populate it.
    pub fn new(replica_id: ReplicaId) -> Self {
        Self {
            doc: LoroDoc::new(),
            schema_hlc: Hlc::ZERO,
            replica_id,
        }
    }

    /// Construct a schema doc pre-populated with `schema`.
    ///
    /// The schema is encoded as MessagePack and stored under
    /// `root["content"]`. `generator.next()` is called to assign the initial
    /// `schema_hlc`.
    pub fn from_schema(
        replica_id: ReplicaId,
        schema: &ArraySchema,
        generator: &HlcGenerator,
    ) -> ArrayResult<Self> {
        let schema_bytes = encode_schema_bytes(schema)?;
        let mut doc_self = Self::new(replica_id);
        let next_hlc = generator.next()?;
        doc_self.write_encoded_schema_to_doc(schema_bytes)?;
        doc_self.schema_hlc = next_hlc;
        Ok(doc_self)
    }

    /// Return the current schema HLC.
    pub fn schema_hlc(&self) -> Hlc {
        self.schema_hlc
    }

    /// Return the replica ID of this doc.
    pub fn replica_id(&self) -> ReplicaId {
        self.replica_id
    }

    /// Decode the stored schema from the Loro doc.
    ///
    /// Reads the MessagePack blob at `root["content"]` and decodes it via
    /// zerompk. Errors map to [`ArrayError::SegmentCorruption`].
    pub fn to_schema(&self) -> ArrayResult<ArraySchema> {
        let root = self.doc.get_map("root");
        let bytes = self.read_content_bytes(&root)?;
        zerompk::from_msgpack(&bytes).map_err(|e| ArrayError::SegmentCorruption {
            detail: format!("schema decode failed: {e}"),
        })
    }

    /// Export the full Loro snapshot as an enveloped byte buffer.
    ///
    /// The returned bytes have the format:
    /// `[LORO_FORMAT_VERSION: u8][loro snapshot bytes…]`
    ///
    /// Pass the result to [`SchemaDoc::import_snapshot`] (or
    /// [`SchemaDoc::import_snapshot_replicated`]) on another replica to
    /// converge schema state.
    pub fn export_snapshot(&self) -> ArrayResult<Vec<u8>> {
        let loro_bytes = self.doc.export(loro::ExportMode::Snapshot).map_err(|e| {
            ArrayError::SegmentCorruption {
                detail: format!("loro snapshot export failed: {e}"),
            }
        })?;
        let mut envelope = Vec::with_capacity(1 + loro_bytes.len());
        envelope.push(LORO_FORMAT_VERSION);
        envelope.extend_from_slice(&loro_bytes);
        Ok(envelope)
    }

    /// Import a Loro snapshot from a remote replica.
    ///
    /// After merging the snapshot, `generator.observe(remote_hlc)` is called
    /// so the local generator incorporates the remote clock. A fresh
    /// `schema_hlc` is then generated via `generator.next()` so that any
    /// subsequent local writes have an HLC strictly greater than
    /// `remote_hlc`.
    pub fn import_snapshot(
        &mut self,
        bytes: &[u8],
        remote_hlc: Hlc,
        generator: &HlcGenerator,
    ) -> ArrayResult<()> {
        self.import_snapshot_with_limits(
            bytes,
            remote_hlc,
            generator,
            SchemaSnapshotLimits::default(),
        )
    }

    fn import_snapshot_with_limits(
        &mut self,
        bytes: &[u8],
        remote_hlc: Hlc,
        generator: &HlcGenerator,
        limits: SchemaSnapshotLimits,
    ) -> ArrayResult<()> {
        remote_hlc.validate()?;
        let loro_bytes = admit_snapshot(bytes, limits)?;
        let staged = self.staged_with(loro_bytes)?;
        let next_hlc = generator.observe_and_next(remote_hlc)?;
        // The commit is two plain stores. Nothing after `observe_and_next`
        // can fail, and `loro_bytes` imported once, into the staged doc.
        self.doc = staged;
        self.schema_hlc = next_hlc;
        Ok(())
    }

    /// The doc a snapshot produces when `loro_bytes` imports onto a copy of
    /// the current doc. `self` is not touched, so a failed import leaves it
    /// as it was.
    fn staged_with(&self, loro_bytes: &[u8]) -> ArrayResult<LoroDoc> {
        let baseline = self.doc.export(loro::ExportMode::Snapshot).map_err(|e| {
            ArrayError::SegmentCorruption {
                detail: format!("loro snapshot export failed: {e}"),
            }
        })?;
        let staged = LoroDoc::new();
        staged
            .import(&baseline)
            .map_err(|e| ArrayError::LoroError {
                detail: format!("loro staged baseline import failed: {e}"),
            })?;
        let status = staged
            .import(loro_bytes)
            .map_err(|e| ArrayError::LoroError {
                detail: format!("loro import failed: {e}"),
            })?;
        // Ops that wait on history this doc lacks are not applied. Taking
        // the import as done would drop them without a trace.
        if status.pending.is_some() {
            return Err(ArrayError::LoroError {
                detail: "loro import holds ops that depend on missing history".into(),
            });
        }
        Ok(staged)
    }

    /// Import a Loro snapshot from a Raft-committed entry.
    ///
    /// Unlike [`import_snapshot`], this method sets `schema_hlc` to exactly
    /// `remote_hlc` rather than bumping past it. This is the correct
    /// behaviour for Raft replication: every replica must converge to the
    /// *same* `schema_hlc` after applying the same log entry so that
    /// schema-gating checks on ops are consistent across the cluster.
    ///
    /// Call this only from the distributed applier (Raft commit path), not
    /// from the CRDT sync path where bumping is required.
    pub fn import_snapshot_replicated(
        &mut self,
        bytes: &[u8],
        committed_hlc: Hlc,
    ) -> ArrayResult<()> {
        self.import_snapshot_replicated_with_limits(
            bytes,
            committed_hlc,
            SchemaSnapshotLimits::default(),
        )
    }

    fn import_snapshot_replicated_with_limits(
        &mut self,
        bytes: &[u8],
        committed_hlc: Hlc,
        limits: SchemaSnapshotLimits,
    ) -> ArrayResult<()> {
        committed_hlc.validate()?;
        let loro_bytes = admit_snapshot(bytes, limits)?;
        // `LoroDoc::import` can apply part of a snapshot before it fails, so
        // the replicated import stages too and commits by swapping the doc.
        let staged = self.staged_with(loro_bytes)?;
        self.doc = staged;
        self.schema_hlc = committed_hlc;
        Ok(())
    }

    /// Replace the stored schema with `schema`.
    ///
    /// Re-encodes the schema as MessagePack and overwrites `root["content"]`.
    /// Bumps `schema_hlc` via `generator.next()`.
    ///
    /// This is the stub entry point for Phase F ALTER ARRAY support.
    /// Incremental dim/attr add will build on this path.
    pub fn replace_schema(
        &mut self,
        schema: &ArraySchema,
        generator: &HlcGenerator,
    ) -> ArrayResult<()> {
        let schema_bytes = encode_schema_bytes(schema)?;
        let next_hlc = generator.next()?;
        self.write_encoded_schema_to_doc(schema_bytes)?;
        self.schema_hlc = next_hlc;
        Ok(())
    }

    // ─── Internal helpers ────────────────────────────────────────────────────

    fn write_encoded_schema_to_doc(&self, schema_bytes: Vec<u8>) -> ArrayResult<()> {
        let root: LoroMap = self.doc.get_map("root");
        root.insert("content", LoroValue::Binary(schema_bytes.into()))
            .map_err(|e| ArrayError::LoroError {
                detail: format!("loro map insert failed: {e}"),
            })?;
        Ok(())
    }

    fn read_content_bytes(&self, root: &LoroMap) -> ArrayResult<Vec<u8>> {
        match root.get("content") {
            Some(loro::ValueOrContainer::Value(LoroValue::Binary(b))) => Ok(b.to_vec()),
            Some(other) => Err(ArrayError::SegmentCorruption {
                detail: format!("expected Binary at root[\"content\"], got {:?}", other),
            }),
            None => Err(ArrayError::SegmentCorruption {
                detail: "root[\"content\"] not found".into(),
            }),
        }
    }
}

fn encode_schema_bytes(schema: &ArraySchema) -> ArrayResult<Vec<u8>> {
    zerompk::to_msgpack_vec(schema).map_err(|e| ArrayError::SegmentCorruption {
        detail: format!("schema encode failed: {e}"),
    })
}

// ─── Envelope helpers ─────────────────────────────────────────────────────────

/// Admit an enveloped Loro schema snapshot before its raw bytes reach Loro.
///
/// The byte and encoded-operation budgets, authenticated metadata parse, and
/// checked operation range all complete before the caller can mutate schema
/// state or observe an HLC.
fn admit_snapshot(bytes: &[u8], limits: SchemaSnapshotLimits) -> ArrayResult<&[u8]> {
    if bytes.len() > limits.max_bytes {
        return Err(ArrayError::LoroSnapshotTooLarge {
            limit: limits.max_bytes,
            actual: bytes.len(),
        });
    }
    let loro_bytes = strip_envelope(bytes)?;
    let metadata = loro::LoroDoc::decode_import_blob_meta(loro_bytes, true).map_err(|error| {
        ArrayError::LoroSnapshotMalformed {
            detail: error.to_string(),
        }
    })?;
    let operation_count =
        encoded_operation_count(&metadata.partial_start_vv, &metadata.partial_end_vv)?;
    if operation_count > limits.max_operations {
        return Err(ArrayError::LoroSnapshotOperationLimitExceeded {
            limit: limits.max_operations,
            actual: operation_count,
        });
    }
    Ok(loro_bytes)
}

fn encoded_operation_count(
    start: &loro::VersionVector,
    end: &loro::VersionVector,
) -> ArrayResult<usize> {
    for (peer, start_counter) in start.iter() {
        if end.get(peer).copied().unwrap_or_default() < *start_counter {
            return Err(ArrayError::LoroSnapshotMalformed {
                detail: "Loro operation range regresses".into(),
            });
        }
    }
    end.iter().try_fold(0usize, |total, (peer, end_counter)| {
        let start_counter = start.get(peer).copied().unwrap_or_default();
        let operations = end_counter.checked_sub(start_counter).ok_or_else(|| {
            ArrayError::LoroSnapshotMalformed {
                detail: "Loro operation range regresses".into(),
            }
        })?;
        let operations =
            usize::try_from(operations).map_err(|_| ArrayError::LoroSnapshotMalformed {
                detail: "Loro operation count does not fit platform usize".into(),
            })?;
        total
            .checked_add(operations)
            .ok_or_else(|| ArrayError::LoroSnapshotMalformed {
                detail: "Loro operation count overflow".into(),
            })
    })
}

fn strip_envelope(bytes: &[u8]) -> ArrayResult<&[u8]> {
    match bytes.first() {
        None => Err(ArrayError::SegmentCorruption {
            detail: "loro snapshot envelope is empty".into(),
        }),
        Some(&v) if v != LORO_FORMAT_VERSION => Err(ArrayError::LoroSnapshotVersionMismatch {
            expected: LORO_FORMAT_VERSION,
            got: v,
        }),
        Some(_) => Ok(&bytes[1..]),
    }
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "schema_crdt_tests.rs"]
mod tests;
