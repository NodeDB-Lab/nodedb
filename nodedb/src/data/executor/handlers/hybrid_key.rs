// SPDX-License-Identifier: BUSL-1.1

//! The key the vector, text, and graph legs of a hybrid search fuse on.
//!
//! RRF fuses on key equality, so every leg must rank under one key type. The
//! text and graph legs always carry a surrogate. A vector hit whose HNSW node
//! has no surrogate binding carries none, and must never be misread as one.

use std::fmt;

use nodedb_types::{HEADLESS_SENTINEL_PREFIX, StorageKey, Surrogate};

/// One hybrid-search leg hit, in the key space RRF fuses on.
///
/// `Bound` is a row with a surrogate: it fuses across legs and renders as the
/// storage key the response envelope carries. `Headless` is a vector hit with
/// no surrogate binding: it ranks in the vector leg only, fuses with nothing,
/// and renders as the `__local_<id>` sentinel.
///
/// Wire encoding: `ToMessagePack`/`FromMessagePack` write and read this type
/// as its `Display` string — the hex storage key for `Bound`, or
/// `__local_<id>` for `Headless`. The Control Plane response translator
/// decodes the same two shapes; see `response_translate/hit_key.rs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(in crate::data::executor) enum HybridFusionKey {
    Bound(StorageKey),
    Headless(u32),
}

impl HybridFusionKey {
    /// The key of a row that carries `surrogate`.
    pub fn for_surrogate(surrogate: Surrogate) -> Self {
        Self::Bound(StorageKey::for_surrogate(surrogate))
    }

    /// The storage key of a bound row. `None` for a headless hit.
    pub fn storage_key(&self) -> Option<StorageKey> {
        match self {
            Self::Bound(key) => Some(*key),
            Self::Headless(_) => None,
        }
    }
}

/// Keep the hits of one ranked leg whose row `admitted` holds, and renumber
/// their ranks from 0 in the order kept. A headless hit has no row, so it is
/// never admitted. `None` admits every hit.
///
/// Each leg is restricted before fusion, so the fused top-k counts only
/// admitted rows and needs no check after fusion.
pub(in crate::data::executor) fn retain_admitted(
    ranked: &mut Vec<crate::query::fusion::RankedResult<HybridFusionKey>>,
    admitted: Option<&nodedb_types::SurrogateBitmap>,
) {
    let Some(admitted) = admitted else {
        return;
    };
    ranked.retain(|r| {
        r.document_id
            .storage_key()
            .is_some_and(|key| admitted.contains(key.surrogate()))
    });
    for (rank, r) in ranked.iter_mut().enumerate() {
        r.rank = rank;
    }
}

impl fmt::Display for HybridFusionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bound(key) => write!(f, "{key}"),
            Self::Headless(local_id) => write!(f, "{HEADLESS_SENTINEL_PREFIX}{local_id}"),
        }
    }
}

impl serde::Serialize for HybridFusionKey {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl zerompk::ToMessagePack for HybridFusionKey {
    fn write<W: zerompk::Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        writer.write_string(&self.to_string())
    }
}

impl<'de> zerompk::FromMessagePack<'de> for HybridFusionKey {
    fn read<R: zerompk::Read<'de>>(reader: &mut R) -> zerompk::Result<Self> {
        let text = reader.read_string()?;
        if let Some(local_id) = text.strip_prefix(HEADLESS_SENTINEL_PREFIX) {
            let local_id = local_id
                .parse::<u32>()
                .map_err(|_| zerompk::Error::InvalidMarker(0))?;
            return Ok(Self::Headless(local_id));
        }
        StorageKey::parse(&text)
            .map(Self::Bound)
            .ok_or(zerompk::Error::InvalidMarker(0))
    }
}

#[cfg(test)]
#[path = "hybrid_key_tests.rs"]
mod tests;
