// SPDX-License-Identifier: BUSL-1.1

//! Versioned-key builders, parsers, sentinel constants, and `EdgeRef`.

use nodedb_types::{DatabaseId, Surrogate, TenantId};

/// Soft-delete marker.
pub const TOMBSTONE_SENTINEL: &[u8] = &[0xFF];

/// GDPR erasure marker — preserves coordinate existence, removes content.
/// Distinct from tombstone so audits can tell "user-deleted" from "legally erased".
pub const GDPR_ERASURE_SENTINEL: &[u8] = &[0xFE];

/// Width of the zero-padded `system_from` ordinal suffix.
pub const SYSTEM_TIME_WIDTH: usize = 20;

/// Identifies a base edge: database + tenant + collection +
/// `(src, label, dst, edge_id)` tuple. Borrowed so write paths don't allocate
/// per edge.
///
/// The endpoints' `Surrogate`s ride along because they are known at write time
/// and are the only chance to make them durable. They identify the *nodes*, not
/// the edge, so the write path stores them in their own table rather than in the
/// edge value — a node with a thousand edges binds its identity once.
#[derive(Debug, Clone, Copy)]
pub struct EdgeRef<'a> {
    pub db: DatabaseId,
    pub tid: TenantId,
    pub collection: &'a str,
    pub src: &'a str,
    pub label: &'a str,
    pub dst: &'a str,
    /// Optional parallel edge identifier (`""` for default simple edges).
    pub edge_id: &'a str,
    /// Global identity of `src`, or `None` when the caller has none to record
    /// (delete and erase paths, which change no binding).
    pub src_surrogate: Option<Surrogate>,
    /// Global identity of `dst`, with the same `None` convention.
    pub dst_surrogate: Option<Surrogate>,
}

impl<'a> EdgeRef<'a> {
    /// An edge reference for a default (`edge_id = ""`) edge that records no
    /// identity binding. Use [`Self::with_id`] for parallel edges and
    /// [`Self::with_surrogates`] on write paths that know endpoint surrogates.
    pub const fn new(
        db: DatabaseId,
        tid: TenantId,
        collection: &'a str,
        src: &'a str,
        label: &'a str,
        dst: &'a str,
    ) -> Self {
        Self {
            db,
            tid,
            collection,
            src,
            label,
            dst,
            edge_id: "",
            src_surrogate: None,
            dst_surrogate: None,
        }
    }

    /// Attach a parallel edge identifier (`""` for default simple edges).
    pub const fn with_id(mut self, edge_id: &'a str) -> Self {
        self.edge_id = edge_id;
        self
    }

    /// Attach the endpoints' global identities, so the write persists them
    /// alongside the edge and a rebuild can restore them.
    pub const fn with_surrogates(mut self, src: Surrogate, dst: Surrogate) -> Self {
        self.src_surrogate = Some(src);
        self.dst_surrogate = Some(dst);
        self
    }

    /// Return an `EdgeRef` with `src` and `dst` swapped — used when building
    /// the reverse-index key shape.
    pub const fn reversed(self) -> Self {
        Self {
            db: self.db,
            tid: self.tid,
            collection: self.collection,
            src: self.dst,
            label: self.label,
            dst: self.src,
            edge_id: self.edge_id,
            src_surrogate: self.dst_surrogate,
            dst_surrogate: self.src_surrogate,
        }
    }
}

/// Is this raw redb value a soft-delete tombstone?
pub fn is_tombstone(bytes: &[u8]) -> bool {
    bytes == TOMBSTONE_SENTINEL
}

/// Is this raw redb value a GDPR erasure marker?
pub fn is_gdpr_erasure(bytes: &[u8]) -> bool {
    bytes == GDPR_ERASURE_SENTINEL
}

/// Is this raw redb value any non-payload sentinel?
pub fn is_sentinel(bytes: &[u8]) -> bool {
    is_tombstone(bytes) || is_gdpr_erasure(bytes)
}

/// Build a versioned edge key for a default (`edge_id = ""`) edge.
pub fn versioned_edge_key(
    collection: &str,
    src: &str,
    label: &str,
    dst: &str,
    system_from: i64,
) -> crate::Result<String> {
    versioned_edge_key_with_id(collection, src, label, dst, "", system_from)
}

/// Build a versioned edge key including `edge_id`.
///
/// Key format is 6 null-delimited parts:
/// `{collection}\x00{src}\x00{label}\x00{dst}\x00{edge_id}\x00{system_from:020}`.
/// Returns an error if `system_from` is negative or `edge_id` contains `'\0'`.
pub fn versioned_edge_key_with_id(
    collection: &str,
    src: &str,
    label: &str,
    dst: &str,
    edge_id: &str,
    system_from: i64,
) -> crate::Result<String> {
    if system_from < 0 {
        return Err(crate::Error::BadRequest {
            detail: format!("versioned_edge_key: negative system_from={system_from}"),
        });
    }
    if edge_id.contains('\0') {
        return Err(crate::Error::BadRequest {
            detail: "versioned_edge_key: edge_id contains NUL byte".into(),
        });
    }
    Ok(format!(
        "{collection}\x00{src}\x00{label}\x00{dst}\x00{edge_id}\x00{system_from:0width$}",
        width = SYSTEM_TIME_WIDTH
    ))
}

/// Build the version-range prefix for a default (`edge_id = ""`) base edge.
pub fn edge_version_prefix(collection: &str, src: &str, label: &str, dst: &str) -> String {
    edge_version_prefix_with_id(collection, src, label, dst, "")
}

/// Build the version-range prefix for a base edge with explicit `edge_id`.
pub fn edge_version_prefix_with_id(
    collection: &str,
    src: &str,
    label: &str,
    dst: &str,
    edge_id: &str,
) -> String {
    format!("{collection}\x00{src}\x00{label}\x00{dst}\x00{edge_id}\x00")
}

/// Legacy pre-multigraph 5-part key builder for backwards-compatible lookups/purges.
pub(in crate::engine::graph::edge_store) fn legacy_versioned_edge_key(
    collection: &str,
    src: &str,
    label: &str,
    dst: &str,
    system_from: i64,
) -> crate::Result<String> {
    if system_from < 0 {
        return Err(crate::Error::BadRequest {
            detail: format!("versioned_edge_key: negative system_from={system_from}"),
        });
    }
    Ok(format!(
        "{collection}\x00{src}\x00{label}\x00{dst}\x00{system_from:0width$}",
        width = SYSTEM_TIME_WIDTH
    ))
}

/// Legacy pre-multigraph 5-part prefix builder.
pub(in crate::engine::graph::edge_store) fn legacy_edge_version_prefix(
    collection: &str,
    src: &str,
    label: &str,
    dst: &str,
) -> String {
    format!("{collection}\x00{src}\x00{label}\x00{dst}\x00")
}

/// Returns `true` iff `key` uses the legacy 5-part key layout without an `edge_id` slot.
pub(in crate::engine::graph::edge_store) fn is_legacy_versioned_edge_key(key: &str) -> bool {
    parse_versioned_edge_key_parts(key).is_some_and(|(_, is_legacy)| is_legacy)
}

type VersionedEdgeParts<'a> = (&'a str, &'a str, &'a str, &'a str, &'a str, i64);

fn parse_versioned_edge_key_parts(key: &str) -> Option<(VersionedEdgeParts<'_>, bool)> {
    let (collection, rest) = key.split_once('\x00')?;
    let (src, rest) = rest.split_once('\x00')?;
    let (label, rest) = rest.split_once('\x00')?;
    let (dst, rest) = rest.split_once('\x00')?;
    let (edge_id, version, is_legacy) = match rest.split_once('\x00') {
        Some((edge_id, version)) => {
            if version.contains('\x00') {
                return None;
            }
            (edge_id, version, false)
        }
        None => ("", rest, true),
    };
    if version.len() != SYSTEM_TIME_WIDTH || !version.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let system_from: i64 = version.parse().ok()?;
    Some((
        (collection, src, label, dst, edge_id, system_from),
        is_legacy,
    ))
}

/// Decompose a versioned edge key into `(collection, src, label, dst, edge_id, system_from)`.
///
/// Accepts both the current 6-part format (`...\x00{edge_id}\x00{system_from:020}`)
/// and legacy 5-part format (`...\x00{system_from:020}`, yielding `edge_id = ""`).
pub fn parse_versioned_edge_key(key: &str) -> Option<(&str, &str, &str, &str, &str, i64)> {
    parse_versioned_edge_key_parts(key).map(|(parts, _)| parts)
}

#[cfg(test)]
#[path = "keys_tests.rs"]
mod tests;
