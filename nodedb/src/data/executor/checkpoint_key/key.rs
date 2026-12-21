// SPDX-License-Identifier: BUSL-1.1

//! The full key of one per-collection checkpoint file, its byte encoding, and
//! the fixed-length file name derived from it.
//!
//! A file name built from a user name has no length bound, and a name past the
//! filesystem limit fails the write. The name is therefore a hash of the key:
//! the first 128 bits of SHA-256 over the encoded key, hex-encoded. The key
//! itself is stored in the file, so a loader never parses names back into keys.

/// Extension every keyed checkpoint file carries.
pub(crate) const KEYED_CKPT_EXTENSION: &str = "ckpt";

/// Which engine a checkpoint key belongs to. Part of the hashed key, so two
/// engines never share a file name for the same collection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum CheckpointEngine {
    Vector,
    SparseVector,
    Spatial,
    Crdt,
    Columnar,
    Kv,
}

impl CheckpointEngine {
    fn tag(self) -> u8 {
        match self {
            Self::Vector => 1,
            Self::SparseVector => 2,
            Self::Spatial => 3,
            Self::Crdt => 4,
            Self::Columnar => 5,
            Self::Kv => 6,
        }
    }

    fn from_tag(tag: u8) -> Option<Self> {
        Some(match tag {
            1 => Self::Vector,
            2 => Self::SparseVector,
            3 => Self::Spatial,
            4 => Self::Crdt,
            5 => Self::Columnar,
            6 => Self::Kv,
            _ => return None,
        })
    }

    /// Lower-case engine name for error text.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Vector => "vector",
            Self::SparseVector => "sparse-vector",
            Self::Spatial => "spatial",
            Self::Crdt => "crdt",
            Self::Columnar => "columnar",
            Self::Kv => "kv",
        }
    }
}

/// The full key of one checkpoint file: engine, database, tenant, and the
/// engine's name parts (collection, then field where the engine has one).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct CheckpointKey {
    pub engine: CheckpointEngine,
    pub database_id: u64,
    pub tenant_id: u64,
    pub parts: Vec<String>,
}

impl std::fmt::Display for CheckpointKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} db {} tenant {} {:?}",
            self.engine.name(),
            self.database_id,
            self.tenant_id,
            self.parts
        )
    }
}

impl CheckpointKey {
    pub(crate) fn new(
        engine: CheckpointEngine,
        database_id: u64,
        tenant_id: u64,
        parts: Vec<String>,
    ) -> Self {
        Self {
            engine,
            database_id,
            tenant_id,
            parts,
        }
    }

    /// Deterministic byte encoding:
    /// `[tag u8][db u64 LE][tenant u64 LE][count u32 LE]` then per part
    /// `[len u32 LE][utf8 bytes]`.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out =
            Vec::with_capacity(21 + self.parts.iter().map(|p| 4 + p.len()).sum::<usize>());
        out.push(self.engine.tag());
        out.extend_from_slice(&self.database_id.to_le_bytes());
        out.extend_from_slice(&self.tenant_id.to_le_bytes());
        out.extend_from_slice(&(self.parts.len() as u32).to_le_bytes());
        for part in &self.parts {
            out.extend_from_slice(&(part.len() as u32).to_le_bytes());
            out.extend_from_slice(part.as_bytes());
        }
        out
    }

    /// Inverse of [`Self::encode`]. Trailing bytes are an error.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut cursor = Cursor { rest: bytes };
        let tag = cursor.take(1, "engine tag")?[0];
        let engine =
            CheckpointEngine::from_tag(tag).ok_or_else(|| format!("unknown engine tag {tag}"))?;
        let database_id = u64_le(cursor.take(8, "database id")?);
        let tenant_id = u64_le(cursor.take(8, "tenant id")?);
        let count = u32_le(cursor.take(4, "part count")?) as usize;
        let mut parts = Vec::new();
        for index in 0..count {
            let len = u32_le(cursor.take(4, "part length")?) as usize;
            let raw = cursor.take(len, "part bytes")?;
            let part = std::str::from_utf8(raw)
                .map_err(|e| format!("key part {index} is not utf-8: {e}"))?;
            parts.push(part.to_string());
        }
        if !cursor.rest.is_empty() {
            return Err(format!("{} trailing bytes after key", cursor.rest.len()));
        }
        Ok(Self {
            engine,
            database_id,
            tenant_id,
            parts,
        })
    }

    /// The fixed-length file stem for this key: 32 hex digits, the first 128
    /// bits of SHA-256 over [`Self::encode`].
    pub(crate) fn file_stem(&self) -> String {
        nodedb_types::hashed_file_stem(&self.encode())
    }

    /// The checkpoint file name for this key: [`Self::file_stem`] plus `.ckpt`.
    pub(crate) fn file_name(&self) -> String {
        format!("{}.{KEYED_CKPT_EXTENSION}", self.file_stem())
    }
}

/// Reads fixed-size fields off the front of an encoded key.
struct Cursor<'a> {
    rest: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize, what: &str) -> Result<&'a [u8], String> {
        if self.rest.len() < n {
            return Err(format!("key truncated in {what}"));
        }
        let (head, tail) = self.rest.split_at(n);
        self.rest = tail;
        Ok(head)
    }
}

fn u64_le(bytes: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    buf.copy_from_slice(bytes);
    u64::from_le_bytes(buf)
}

fn u32_le(bytes: &[u8]) -> u32 {
    let mut buf = [0u8; 4];
    buf.copy_from_slice(bytes);
    u32::from_le_bytes(buf)
}

#[cfg(test)]
#[path = "key_tests.rs"]
mod tests;
