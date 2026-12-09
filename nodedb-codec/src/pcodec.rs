// SPDX-License-Identifier: Apache-2.0

//! Pcodec wrapper for complex numerical sequences.
//!
//! For data where ALP's decimal-to-integer trick doesn't apply (scientific
//! floats, irregular numerical sequences, CRDT operation counters), Pcodec
//! builds a probabilistic model of the data distribution, separates
//! high-order structure from low-order noise, and compresses each
//! independently.
//!
//! Compression: 30-100% better ratio than Zstd on numerical data.
//! Decode: 1-4 GB/s.
//!
//! Wire format: Pcodec's native format with a 5-byte NodeDB header:
//! ```text
//! [1 byte]  type tag (0=f64, 1=i64)
//! [4 bytes] value count (LE u32)
//! [N bytes] pco compressed data
//! ```

use std::mem::size_of;

use crate::bounds::{checked_add, checked_capacity, encode_u32_len, u32_to_usize};
use crate::error::CodecError;

/// Type tag for f64 data.
const TAG_F64: u8 = 0;
/// Type tag for i64 data.
const TAG_I64: u8 = 1;

fn encode_pcodec<T: pco::data_types::Number>(
    values: &[T],
    tag: u8,
    type_name: &str,
) -> Result<Vec<u8>, CodecError> {
    let label = format!("pcodec {type_name}");
    let count = encode_u32_len(values.len(), &label)?;
    let compressed = pco::standalone::simple_compress(values, &pco::ChunkConfig::default())
        .map_err(|e| CodecError::CompressFailed {
            detail: format!("{label}: {e}"),
        })?;

    let mut out = Vec::with_capacity(5 + compressed.len());
    out.push(tag);
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&compressed);
    Ok(out)
}

fn decode_pcodec<T: pco::data_types::Number + Copy + Default>(
    data: &[u8],
    expected_tag: u8,
    type_name: &str,
) -> Result<Vec<T>, CodecError> {
    let label = format!("pcodec {type_name}");
    if data.len() < 5 {
        return Err(CodecError::Truncated {
            expected: 5,
            actual: data.len(),
        });
    }

    let tag = data[0];
    if tag != expected_tag {
        return Err(CodecError::Corrupt {
            detail: format!("pcodec expected {type_name} tag ({expected_tag}), got {tag}"),
        });
    }

    let raw_count = u32::from_le_bytes([data[1], data[2], data[3], data[4]]);
    let count = u32_to_usize(raw_count, &label)?;
    let value_capacity = checked_capacity(count, size_of::<T>(), &label)?;
    if count == 0 {
        return Ok(Vec::new());
    }

    let (file_decompressor, mut src) =
        pco::standalone::FileDecompressor::new(&data[5..]).map_err(|e| {
            CodecError::DecompressFailed {
                detail: format!("{label}: {e}"),
            }
        })?;
    let _ = checked_capacity(
        file_decompressor.n_hint(),
        size_of::<T>(),
        &format!("{label} hint"),
    )?;

    let mut values = Vec::with_capacity(value_capacity);
    let mut total_n = 0usize;
    let mut batch = [T::default(); pco::FULL_BATCH_N];
    let chunk_label = format!("{label} chunk");

    while let pco::standalone::DecompressorItem::Chunk(mut chunk_decompressor) = file_decompressor
        .chunk_decompressor::<T, _>(src)
        .map_err(|e| CodecError::DecompressFailed {
            detail: format!("{label}: {e}"),
        })?
    {
        // Inspect the chunk's declared item count before decompressing or growing buffers.
        let chunk_n = chunk_decompressor.n();
        let _ = checked_capacity(chunk_n, size_of::<T>(), &chunk_label)?;
        total_n = checked_add(total_n, chunk_n, &label)?;
        let _ = checked_capacity(total_n, size_of::<T>(), &label)?;
        if total_n > count {
            return Err(CodecError::Corrupt {
                detail: format!(
                    "{label} count mismatch: header says {count}, chunks declare at least {total_n}"
                ),
            });
        }

        let mut chunk_read = 0usize;
        loop {
            let progress =
                chunk_decompressor
                    .read(&mut batch)
                    .map_err(|e| CodecError::DecompressFailed {
                        detail: format!("{label}: {e}"),
                    })?;
            if progress.n_processed == 0 && !progress.finished {
                return Err(CodecError::DecompressFailed {
                    detail: format!("{label}: stalled chunk decompression"),
                });
            }
            chunk_read = checked_add(chunk_read, progress.n_processed, &label)?;
            if chunk_read > chunk_n {
                return Err(CodecError::Corrupt {
                    detail: format!(
                        "{label} chunk count mismatch: chunk declares {chunk_n}, got {chunk_read}"
                    ),
                });
            }
            values.extend_from_slice(&batch[..progress.n_processed]);
            if progress.finished {
                break;
            }
        }

        if chunk_read != chunk_n {
            return Err(CodecError::Corrupt {
                detail: format!(
                    "{label} chunk count mismatch: chunk declares {chunk_n}, got {chunk_read}"
                ),
            });
        }

        src = chunk_decompressor.into_src();
    }

    if values.len() != count {
        return Err(CodecError::Corrupt {
            detail: format!(
                "{label} count mismatch: header says {count}, got {}",
                values.len()
            ),
        });
    }

    Ok(values)
}

// ---------------------------------------------------------------------------
// f64 encode / decode
// ---------------------------------------------------------------------------

/// Compress f64 values using Pcodec.
pub fn encode_f64(values: &[f64]) -> Result<Vec<u8>, CodecError> {
    encode_pcodec(values, TAG_F64, "f64")
}

/// Decompress Pcodec f64 data.
pub fn decode_f64(data: &[u8]) -> Result<Vec<f64>, CodecError> {
    decode_pcodec(data, TAG_F64, "f64")
}

// ---------------------------------------------------------------------------
// i64 encode / decode
// ---------------------------------------------------------------------------

/// Compress i64 values using Pcodec.
pub fn encode_i64(values: &[i64]) -> Result<Vec<u8>, CodecError> {
    encode_pcodec(values, TAG_I64, "i64")
}

/// Decompress Pcodec i64 data.
pub fn decode_i64(data: &[u8]) -> Result<Vec<i64>, CodecError> {
    decode_pcodec(data, TAG_I64, "i64")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn f64_empty() {
        let encoded = encode_f64(&[]).unwrap();
        let decoded = decode_f64(&encoded).unwrap();
        assert!(decoded.is_empty());
    }

    #[test]
    fn f64_roundtrip() {
        let values: Vec<f64> = (0..1000).map(|i| std::f64::consts::PI * i as f64).collect();
        let encoded = encode_f64(&values).unwrap();
        let decoded = decode_f64(&encoded).unwrap();
        assert_eq!(decoded.len(), values.len());
        for (a, b) in values.iter().zip(decoded.iter()) {
            assert_eq!(a.to_bits(), b.to_bits(), "mismatch");
        }
    }

    #[test]
    fn f64_compression_ratio() {
        // Pcodec should compress numerical data better than raw.
        let mut values = Vec::with_capacity(10_000);
        let mut rng: u64 = 42;
        for _ in 0..10_000 {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            values.push(((rng >> 33) as f64 / (u32::MAX as f64)) * 1000.0);
        }
        let encoded = encode_f64(&values).unwrap();
        let raw_size = values.len() * 8;
        let ratio = raw_size as f64 / encoded.len() as f64;
        assert!(
            ratio > 1.1,
            "pcodec should compress random-ish floats >1.1x, got {ratio:.2}x"
        );
    }

    #[test]
    fn i64_empty() {
        let encoded = encode_i64(&[]).unwrap();
        let decoded = decode_i64(&encoded).unwrap();
        assert!(decoded.is_empty());
    }

    #[test]
    fn i64_roundtrip() {
        let values: Vec<i64> = (0..1000).map(|i| i * i * 7 - 500).collect();
        let encoded = encode_i64(&values).unwrap();
        let decoded = decode_i64(&encoded).unwrap();
        assert_eq!(decoded, values);
    }

    #[test]
    fn i64_compression_ratio() {
        let values: Vec<i64> = (0..10_000)
            .map(|i| 1_700_000_000_000 + i * 10_000)
            .collect();
        let encoded = encode_i64(&values).unwrap();
        let raw_size = values.len() * 8;
        let ratio = raw_size as f64 / encoded.len() as f64;
        assert!(
            ratio > 2.0,
            "pcodec should compress monotonic i64 >2x, got {ratio:.2}x"
        );
    }

    #[test]
    fn f64_special_values() {
        let values = vec![0.0, -0.0, f64::INFINITY, f64::NEG_INFINITY, 1.0, -1.0];
        let encoded = encode_f64(&values).unwrap();
        let decoded = decode_f64(&encoded).unwrap();
        for (a, b) in values.iter().zip(decoded.iter()) {
            assert_eq!(a.to_bits(), b.to_bits());
        }
    }

    #[test]
    fn truncated_errors() {
        assert!(decode_f64(&[]).is_err());
        assert!(decode_i64(&[]).is_err());
        assert!(decode_f64(&[0, 1, 0, 0, 0]).is_err()); // count=1, no data
    }

    #[test]
    fn oversized_header_count_rejected() {
        let over_limit = (crate::bounds::MAX_DECODED_BYTES / size_of::<f64>() + 1) as u32;
        for bad_count in [over_limit, u32::MAX] {
            let mut f64_frame = vec![TAG_F64];
            f64_frame.extend_from_slice(&bad_count.to_le_bytes());
            assert!(
                matches!(
                    decode_f64(&f64_frame),
                    Err(CodecError::ResourceLimit { .. })
                ),
                "decode_f64 must reject header count {bad_count}"
            );

            let mut i64_frame = vec![TAG_I64];
            i64_frame.extend_from_slice(&bad_count.to_le_bytes());
            assert!(
                matches!(
                    decode_i64(&i64_frame),
                    Err(CodecError::ResourceLimit { .. })
                ),
                "decode_i64 must reject header count {bad_count}"
            );
        }
    }

    fn frame_with_pco_payload(tag: u8, header_count: u32, pco_bytes: &[u8]) -> Vec<u8> {
        let mut framed = Vec::with_capacity(5 + pco_bytes.len());
        framed.push(tag);
        framed.extend_from_slice(&header_count.to_le_bytes());
        framed.extend_from_slice(pco_bytes);
        framed
    }

    fn forged_chunk_pco_bytes<T: pco::data_types::Number>(values: &[T]) -> Vec<u8> {
        let fc = pco::standalone::FileCompressor::default();
        let mut pco_bytes = Vec::new();
        fc.write_header(&mut pco_bytes).unwrap();
        let chunk_start = pco_bytes.len();
        fc.chunk_compressor(values, &pco::ChunkConfig::default())
            .unwrap()
            .write(&mut pco_bytes)
            .unwrap();
        fc.write_footer(&mut pco_bytes).unwrap();
        // Overwrite the 24-bit `n - 1` chunk count so `ChunkDecompressor::n()` is 16_777_216.
        pco_bytes[chunk_start + 1..chunk_start + 4].copy_from_slice(&[0xFF, 0xFF, 0xFF]);
        pco_bytes
    }

    #[test]
    fn forged_chunk_counts_rejected() {
        let f64_vals: Vec<f64> = (0..16).map(|i| i as f64 * 1.5).collect();
        let forged_f64 = frame_with_pco_payload(TAG_F64, 16, &forged_chunk_pco_bytes(&f64_vals));
        assert!(matches!(
            decode_f64(&forged_f64),
            Err(CodecError::ResourceLimit { .. })
        ));

        let i64_vals: Vec<i64> = (0..16).map(|i| i * 3 + 1).collect();
        let forged_i64 = frame_with_pco_payload(TAG_I64, 16, &forged_chunk_pco_bytes(&i64_vals));
        assert!(matches!(
            decode_i64(&forged_i64),
            Err(CodecError::ResourceLimit { .. })
        ));

        // Forged standalone `n_hint` exceeding MAX_DECODED_BYTES must also be rejected.
        let over_limit = crate::bounds::MAX_DECODED_BYTES / size_of::<i64>() + 1;
        let fc = pco::standalone::FileCompressor::default().with_n_hint(over_limit);
        let mut hinted_pco = Vec::new();
        fc.write_header(&mut hinted_pco).unwrap();
        fc.chunk_compressor(&i64_vals, &pco::ChunkConfig::default())
            .unwrap()
            .write(&mut hinted_pco)
            .unwrap();
        fc.write_footer(&mut hinted_pco).unwrap();
        let forged_hint = frame_with_pco_payload(TAG_I64, 16, &hinted_pco);
        assert!(matches!(
            decode_i64(&forged_hint),
            Err(CodecError::ResourceLimit { .. })
        ));

        // Chunk count exceeding header count (even below MAX_DECODED_BYTES) fails early.
        let valid_encoded = encode_i64(&i64_vals).unwrap();
        let mismatched_header = frame_with_pco_payload(TAG_I64, 4, &valid_encoded[5..]);
        assert!(matches!(
            decode_i64(&mismatched_header),
            Err(CodecError::Corrupt { .. })
        ));
    }

    #[test]
    fn multi_chunk_roundtrip() {
        let cfg =
            pco::ChunkConfig::default().with_paging_spec(pco::PagingSpec::Exact(vec![300, 300]));
        let f64_vals: Vec<f64> = (0..600).map(|i| i as f64 * 0.25).collect();
        let f64_pco = pco::standalone::simple_compress(&f64_vals, &cfg).unwrap();
        let f64_framed = frame_with_pco_payload(TAG_F64, f64_vals.len() as u32, &f64_pco);
        assert_eq!(decode_f64(&f64_framed).unwrap(), f64_vals);

        let i64_vals: Vec<i64> = (0..600).map(|i| i * 7 - 100).collect();
        let i64_pco = pco::standalone::simple_compress(&i64_vals, &cfg).unwrap();
        let i64_framed = frame_with_pco_payload(TAG_I64, i64_vals.len() as u32, &i64_pco);
        assert_eq!(decode_i64(&i64_framed).unwrap(), i64_vals);
    }
}
