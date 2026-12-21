// SPDX-License-Identifier: BUSL-1.1

//! `PinnedObject`: the version of one remote object a load reads. The first
//! answer pins the object's size and ETag. Every later answer must match,
//! so an object that changes mid-load fails with `55000` instead of mixing
//! two versions.

use std::sync::OnceLock;

use super::error::FetchError;

/// The size and ETag one answer reports for an object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectVersion {
    pub size: u64,
    pub etag: Option<String>,
}

/// The version of one object, pinned by the first answer.
#[derive(Debug, Default)]
pub struct PinnedObject {
    pinned: OnceLock<ObjectVersion>,
}

impl PinnedObject {
    /// Nothing pinned yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// The pinned version, once an answer pinned it.
    pub fn get(&self) -> Option<&ObjectVersion> {
        self.pinned.get()
    }

    /// The pinned size, once an answer pinned it.
    pub fn size(&self) -> Option<u64> {
        self.get().map(|v| v.size)
    }

    /// The pinned ETag, once an answer that carries one pinned it.
    pub fn etag(&self) -> Option<&str> {
        self.get().and_then(|v| v.etag.as_deref())
    }

    /// Pin `seen` when nothing is pinned, or check it against the pinned
    /// version. An answer without an ETag matches any ETag.
    pub fn pin(&self, source_name: &str, seen: ObjectVersion) -> Result<(), FetchError> {
        let pinned = self.pinned.get_or_init(|| seen.clone());
        let what = if pinned.size != seen.size {
            format!("its size went from {} to {} bytes", pinned.size, seen.size)
        } else {
            match (&pinned.etag, &seen.etag) {
                (Some(a), Some(b)) if a != b => "its ETag changed".to_string(),
                _ => return Ok(()),
            }
        };
        Err(FetchError::Changed {
            source_name: source_name.to_string(),
            what,
        })
    }
}

#[cfg(test)]
#[path = "pin_tests.rs"]
mod tests;
