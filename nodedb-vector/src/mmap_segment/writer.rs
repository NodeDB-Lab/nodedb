// SPDX-License-Identifier: Apache-2.0

//! Writer for the NDVS v2 on-disk vector segment format.

use std::path::Path;

use super::format::{
    DTYPE_F32, FOOTER_SIZE, FORMAT_VERSION, HEADER_SIZE, MAGIC, VectorSegmentCodec, vec_pad,
};

/// Write a v2 NDVS segment file as `name` inside `dir`.
///
/// `surrogate_ids[i]` is the u64 surrogate for `vectors[i]`. The slice may be
/// empty, in which case all surrogate IDs are written as 0.
///
/// The segment is assembled in memory and published with a single
/// `write → sync_data → rename → fsync_dir` sequence, so the final name only
/// ever names a complete, footer-terminated segment. Writing into the final
/// path directly had two crash windows: truncating it destroyed an existing
/// segment before anything valid replaced it, and a crash between the body and
/// footer syncs left a final-named file that no reader could validate.
///
/// # Errors
///
/// Returns `std::io::Error` on invalid input (mismatched `surrogate_ids` length,
/// `dim` exceeding `u32::MAX`, `dim == 0` with non-empty `vectors`, or a vector
/// whose length differs from `dim`), I/O failure, arithmetic overflow, or a
/// `name` that is not one plain path component.
pub fn write_segment(
    dir: &Path,
    name: &str,
    dim: usize,
    vectors: &[&[f32]],
    surrogate_ids: &[u64],
) -> std::io::Result<()> {
    if !surrogate_ids.is_empty() && surrogate_ids.len() != vectors.len() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "surrogate_ids length {} does not match vectors length {}",
                surrogate_ids.len(),
                vectors.len()
            ),
        ));
    }
    let dim_u32 = u32::try_from(dim).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("segment dimension {dim} exceeds u32::MAX"),
        )
    })?;
    if dim == 0 && !vectors.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "segment has dim=0 with nonzero vectors",
        ));
    }
    for (idx, v) in vectors.iter().enumerate() {
        if v.len() != dim {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "vector at index {idx} has length {}, expected dim {dim}",
                    v.len()
                ),
            ));
        }
    }

    let count = u64::try_from(vectors.len()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "vector count exceeds u64::MAX",
        )
    })?;

    let vec_bytes = dim
        .checked_mul(vectors.len())
        .and_then(|n| n.checked_mul(4))
        .ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "vector data size overflow")
        })?;
    let surrogate_bytes = vectors.len().checked_mul(8).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "surrogate block size overflow",
        )
    })?;
    let pad_bytes = vec_pad(vec_bytes);
    let body_len = HEADER_SIZE
        .checked_add(vec_bytes)
        .and_then(|n| n.checked_add(pad_bytes))
        .and_then(|n| n.checked_add(surrogate_bytes))
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "segment body size overflow",
            )
        })?;
    let total_len = body_len.checked_add(FOOTER_SIZE).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "total segment size overflow",
        )
    })?;

    std::fs::create_dir_all(dir)?;

    let mut buf = Vec::with_capacity(total_len);

    // Header — 32 bytes.
    buf.extend_from_slice(&MAGIC);
    buf.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
    buf.extend_from_slice(&0u16.to_le_bytes()); // flags
    buf.extend_from_slice(&dim_u32.to_le_bytes());
    buf.extend_from_slice(&count.to_le_bytes());
    buf.push(DTYPE_F32);
    buf.push(VectorSegmentCodec::None as u8);
    buf.extend_from_slice(&[0u8; 10]); // reserved (header total 32, 8-byte aligned)

    // Vector data block — D × N × 4 bytes, row-major, no framing.
    for v in vectors {
        // Safe: `f32` has no padding or invalid bit patterns, so its backing
        // storage is always a valid byte slice of the same lifetime.
        let bytes: &[u8] =
            unsafe { std::slice::from_raw_parts(v.as_ptr() as *const u8, v.len() * 4) };
        buf.extend_from_slice(bytes);
    }

    // Pad to 8-byte alignment so the surrogate ID block is naturally aligned.
    if pad_bytes > 0 {
        buf.extend_from_slice(&[0u8; 8][..pad_bytes]);
    }

    // Surrogate ID block — N × 8 bytes.
    if surrogate_ids.is_empty() {
        for _ in 0..vectors.len() {
            buf.extend_from_slice(&0u64.to_le_bytes());
        }
    } else {
        for &sid in surrogate_ids {
            buf.extend_from_slice(&sid.to_le_bytes());
        }
    }

    if buf.len() != body_len {
        return Err(std::io::Error::other(format!(
            "unexpected segment body size: {} vs {body_len}",
            buf.len()
        )));
    }

    // CRC32C over the body (header + vector block + pad + surrogate block).
    let checksum = crc32c::crc32c(&buf);

    let mut created_by = [0u8; 32];
    let ver = env!("CARGO_PKG_VERSION").as_bytes();
    let copy_len = ver.len().min(31);
    created_by[..copy_len].copy_from_slice(&ver[..copy_len]);

    // Footer — 46 bytes.
    buf.extend_from_slice(&FORMAT_VERSION.to_le_bytes()); // format_version [0..2]
    buf.extend_from_slice(&created_by); // created_by                       [2..34]
    buf.extend_from_slice(&checksum.to_le_bytes()); // checksum             [34..38]
    buf.extend_from_slice(&(FOOTER_SIZE as u32).to_le_bytes()); // size     [38..42]
    buf.extend_from_slice(&MAGIC); // trailing magic                        [42..46]

    nodedb_wal::segment::atomic_write_fsync(dir, name, &buf).map_err(|e| {
        std::io::Error::other(format!("publish segment {}: {e}", dir.join(name).display()))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read_footer_checksum(bytes: &[u8]) -> u32 {
        let start = bytes.len() - FOOTER_SIZE;
        u32::from_le_bytes([
            bytes[start + 34],
            bytes[start + 35],
            bytes[start + 36],
            bytes[start + 37],
        ])
    }

    /// The published file is always complete: body + footer, checksum covering
    /// the body, trailing magic intact, and no tmp file left beside it.
    #[test]
    fn publishes_a_complete_footer_terminated_segment() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("seg.ndvs");
        let v = [1.0f32, 2.0, 3.0];

        write_segment(dir.path(), "seg.ndvs", 3, &[&v], &[7]).expect("write");

        let bytes = std::fs::read(&path).expect("read");
        assert!(bytes.len() > FOOTER_SIZE);
        assert_eq!(&bytes[bytes.len() - 4..], &MAGIC, "trailing magic");
        assert_eq!(
            read_footer_checksum(&bytes),
            crc32c::crc32c(&bytes[..bytes.len() - FOOTER_SIZE]),
            "footer checksum must cover exactly the body"
        );

        let leftovers: Vec<String> = std::fs::read_dir(dir.path())
            .expect("read_dir")
            .flatten()
            .filter_map(|e| e.file_name().to_str().map(str::to_string))
            .collect();
        assert_eq!(
            leftovers,
            vec!["seg.ndvs".to_string()],
            "the staging file must be renamed away, not left behind"
        );
    }

    /// Rewriting a segment replaces it via rename — the destination is never
    /// truncated in place, so it never exists in a bodyless or footerless state.
    #[test]
    fn rewrite_replaces_the_previous_segment_wholesale() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("seg.ndvs");

        let a = [1.0f32, 2.0];
        write_segment(dir.path(), "seg.ndvs", 2, &[&a, &a, &a], &[1, 2, 3]).expect("first write");
        let first_len = std::fs::metadata(&path).expect("stat").len();

        let b = [9.0f32, 8.0];
        write_segment(dir.path(), "seg.ndvs", 2, &[&b], &[4]).expect("second write");
        let bytes = std::fs::read(&path).expect("read");

        assert_ne!(bytes.len() as u64, first_len, "smaller segment replaced it");
        assert_eq!(&bytes[bytes.len() - 4..], &MAGIC);
        assert_eq!(
            read_footer_checksum(&bytes),
            crc32c::crc32c(&bytes[..bytes.len() - FOOTER_SIZE])
        );
        assert_eq!(
            std::fs::read_dir(dir.path()).expect("read_dir").count(),
            1,
            "no staging file survives a rewrite"
        );
    }

    /// An empty segment is still a valid, footer-terminated file.
    #[test]
    fn empty_segment_is_valid() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("empty.ndvs");

        write_segment(dir.path(), "empty.ndvs", 4, &[], &[]).expect("write");

        let bytes = std::fs::read(&path).expect("read");
        assert_eq!(bytes.len(), HEADER_SIZE + FOOTER_SIZE);
        assert_eq!(
            read_footer_checksum(&bytes),
            crc32c::crc32c(&bytes[..HEADER_SIZE])
        );
    }

    #[test]
    fn rejects_mismatched_surrogate_ids() {
        let dir = tempfile::tempdir().expect("tempdir");
        let a = [1.0f32, 2.0];

        let short_err = write_segment(dir.path(), "short.ndvs", 2, &[&a, &a], &[1]).unwrap_err();
        assert_eq!(short_err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(!dir.path().join("short.ndvs").exists());

        let long_err = write_segment(dir.path(), "long.ndvs", 2, &[&a], &[1, 2]).unwrap_err();
        assert_eq!(long_err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(!dir.path().join("long.ndvs").exists());
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn rejects_dim_exceeding_u32_max() {
        let dir = tempfile::tempdir().expect("tempdir");
        let err = write_segment(dir.path(), "huge.ndvs", (u32::MAX as usize) + 1, &[], &[])
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(!dir.path().join("huge.ndvs").exists());
    }

    #[test]
    fn rejects_vector_dimension_mismatch_and_zero_dim_with_vectors() {
        let dir = tempfile::tempdir().expect("tempdir");
        let short = [1.0f32, 2.0];
        let long = [1.0f32, 2.0, 3.0, 4.0];

        let mismatch_err =
            write_segment(dir.path(), "mismatch.ndvs", 3, &[&short, &long], &[]).unwrap_err();
        assert_eq!(mismatch_err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(!dir.path().join("mismatch.ndvs").exists());

        let empty_vec: &[f32] = &[];
        let zero_dim_err =
            write_segment(dir.path(), "zero_dim.ndvs", 0, &[empty_vec], &[]).unwrap_err();
        assert_eq!(zero_dim_err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(!dir.path().join("zero_dim.ndvs").exists());
    }
}
