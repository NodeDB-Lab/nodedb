// SPDX-License-Identifier: Apache-2.0

//! Optimized Product Quantization (OPQ) — Non-Para OPQ via iterative
//! SVD-Procrustes rotation that minimizes PQ reconstruction error, yielding
//! 10–20% recall improvement over vanilla PQ at equal memory.
//!
//! # Algorithm
//!
//! OPQ wraps standard PQ with a learned rotation matrix `R` (dim × dim,
//! row-major) applied before codebook training and at query time:
//!
//! ```text
//! encode(v) = PQ_encode(R · v)
//! distance(q, v) = ADC(R · q, PQ_code(v))
//! ```
//!
//! ## Non-Para OPQ (Ge et al., CVPR 2013)
//!
//! The rotation is learned by alternating between two steps until convergence:
//!
//! 1. **Codebook step** — hold `R` fixed, train PQ codebooks on the rotated
//!    training set `R · X` via Lloyd's k-means.
//! 2. **Procrustes step** — hold codebooks fixed, update `R` to minimize the
//!    Frobenius reconstruction error ‖R·X − reconstruct(quantize(R·X))‖_F
//!    via closed-form SVD:
//!    - Let `Y` = dequantized reconstruction of `R·X` (dim × N matrix).
//!    - Compute cross-correlation `M = X · Yᵀ`  (dim × dim).
//!    - SVD: `M = U · Σ · Vᵀ`.
//!    - New rotation: `R = V · Uᵀ`.
//!
//! This alternation is repeated for `opq_iters` iterations (default 5).
//!
//! ## Storage format
//!
//! `QuantMode::Pq` is reused in `UnifiedQuantizedVector` headers — OPQ is
//! structurally PQ post-rotation and requires no new on-disk discriminant.
//! The rotation matrix is stored in `OpqCodec` and applied transparently.

use nalgebra::{DMatrix, SVD};

use crate::error::CodecError;
use crate::vector_quant::codec::{AdcLut, VectorCodec};
use crate::vector_quant::codec_envelope;
use crate::vector_quant::layout::{QuantHeader, QuantMode, UnifiedQuantizedVector};
use crate::vector_quant::opq_kmeans::l2_sq;
use crate::vector_quant::opq_kmeans::lloyd;

// ── OpqCodec ──────────────────────────────────────────────────────────────────

/// Optimized Product Quantization codec.
///
/// Stores a learned rotation matrix `R` (dim × dim, row-major) and PQ
/// codebooks trained on the rotated training set via Non-Para OPQ iterations.
#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct OpqCodec {
    pub dim: usize,
    /// Number of PQ subspaces.
    pub m: usize,
    /// Centroids per subspace: at most 256 for u8 codes, and at most the
    /// training set size.
    pub k: usize,
    pub sub_dim: usize,
    /// Learned rotation matrix R (dim × dim, row-major).
    rotation: Vec<f32>,
    /// PQ codebooks trained on R·v: \[M\]\[K\]\[sub_dim\].
    codebooks: Vec<Vec<Vec<f32>>>,
}

impl OpqCodec {
    /// Train an OPQ codec using the Non-Para OPQ algorithm.
    ///
    /// Alternates between a codebook step (Lloyd's k-means on the rotated
    /// training set) and a Procrustes step (SVD-based rotation update to
    /// minimize reconstruction error) for `opq_iters` iterations.
    ///
    /// - `opq_iters`: number of alternating Procrustes+codebook iterations.
    /// - `kmeans_iters`: Lloyd's k-means iterations per subspace per OPQ iter.
    ///
    /// `k` is clamped to the training set size, so every code has a centroid.
    /// Returns `InvalidInput` for an empty training set, a zero or oversized
    /// shape, an `m` that does not divide `dim`, or a vector of another length.
    pub fn train(
        vectors: &[&[f32]],
        dim: usize,
        m: usize,
        k: usize,
        opq_iters: usize,
        kmeans_iters: usize,
    ) -> Result<Self, CodecError> {
        let invalid = |detail: String| Err(CodecError::InvalidInput { detail });
        if vectors.is_empty() {
            return invalid("OPQ training set is empty".into());
        }
        if dim == 0 || m == 0 || k == 0 {
            return invalid(format!(
                "OPQ dim ({dim}), m ({m}) and k ({k}) must be positive"
            ));
        }
        if dim > codec_envelope::MAX_VECTOR_DIM {
            return invalid(format!(
                "OPQ dim ({dim}) exceeds maximum {}",
                codec_envelope::MAX_VECTOR_DIM
            ));
        }
        if k > MAX_CENTROIDS {
            return invalid(format!("OPQ k ({k}) exceeds {MAX_CENTROIDS} centroids"));
        }
        if !dim.is_multiple_of(m) {
            return invalid(format!("OPQ m ({m}) must divide dim ({dim}) evenly"));
        }
        if let Some(bad) = vectors.iter().find(|v| v.len() != dim) {
            return invalid(format!(
                "OPQ training vector has {} components, expected {dim}",
                bad.len()
            ));
        }
        let k = k.min(vectors.len());
        let sub_dim = dim / m;
        let seed = dim as u64 ^ ((m as u64) << 16) ^ ((k as u64) << 32);

        let mut rotation = identity(dim);
        let mut codebooks: Vec<Vec<Vec<f32>>> = Vec::new();

        let iters = opq_iters.max(1);

        for iter in 0..iters {
            // Codebook step: train PQ on the current rotated training set.
            let rotated: Vec<Vec<f32>> =
                vectors.iter().map(|v| matvec(&rotation, v, dim)).collect();
            codebooks = train_codebooks(&rotated, m, k, sub_dim, kmeans_iters, seed ^ iter as u64);

            // Procrustes step: find R minimising ‖R·X - Y‖_F where Y is
            // the dequantized reconstruction of R·X.
            //
            // Closed-form solution (Ge et al. CVPR 2013, §3.2):
            //   M = X · Yᵀ   (dim × dim)
            //   SVD(M) = U Σ Vᵀ
            //   R_new = V · Uᵀ
            //
            // Skip rotation update on the last iteration — codebooks were
            // already retrained with the current R.
            if iter + 1 < iters {
                let n = vectors.len();
                // Build dim×N matrices X (original) and Y (reconstructed).
                // DMatrix is column-major; we store column j = vector j.
                let x_mat = DMatrix::from_fn(dim, n, |row, col| vectors[col][row]);
                let y_mat = {
                    let recon: Vec<Vec<f32>> = rotated
                        .iter()
                        .map(|rv| {
                            let codes = pq_encode(rv, &codebooks, m, sub_dim);
                            dequantize_codes(&codes, &codebooks)
                        })
                        .collect();
                    DMatrix::from_fn(dim, n, |row, col| recon[col][row])
                };

                // M = X · Yᵀ  (dim × dim)
                let m_mat = &x_mat * y_mat.transpose();

                // Guard: skip rotation update if M contains NaN (degenerate
                // training data or all-zero reconstructions on early iters).
                let has_nan = m_mat.iter().any(|x| x.is_nan());
                if !has_nan {
                    let svd = SVD::new(m_mat, true, true);
                    if let (Some(u), Some(v_t)) = (svd.u, svd.v_t) {
                        // R = V · Uᵀ  →  in nalgebra: V = v_tᵀ, so R = v_tᵀ · uᵀ
                        let r_new = v_t.transpose() * u.transpose();
                        // Convert column-major DMatrix to row-major Vec<f32>.
                        let mut buf = Vec::with_capacity(dim * dim);
                        for i in 0..dim {
                            for j in 0..dim {
                                buf.push(r_new[(i, j)]);
                            }
                        }
                        rotation = buf;
                    }
                }
            }
        }

        Ok(Self {
            dim,
            m,
            k,
            sub_dim,
            rotation,
            codebooks,
        })
    }

    /// On-disk magic for OPQ codec envelopes.
    pub const ENVELOPE_MAGIC: &'static [u8; codec_envelope::MAGIC_LEN] = b"NDOPQ";

    /// Current on-disk envelope version for OPQ codecs.
    pub const ENVELOPE_VERSION: u8 = 1;

    /// Serialize this codec to a self-describing byte buffer.
    pub fn to_bytes(&self) -> Result<Vec<u8>, CodecError> {
        codec_envelope::encode(Self::ENVELOPE_MAGIC, Self::ENVELOPE_VERSION, self)
    }

    /// Deserialize a codec from a byte buffer produced by [`Self::to_bytes`].
    /// Returns `Corrupt` when the rotation or codebooks do not match the
    /// stored shape.
    pub fn from_bytes(buf: &[u8]) -> Result<Self, CodecError> {
        let codec: Self =
            codec_envelope::decode(Self::ENVELOPE_MAGIC, Self::ENVELOPE_VERSION, buf)?;
        codec.check_shape()?;
        Ok(codec)
    }

    /// Check that the rotation and codebooks match `dim`, `m`, `k` and
    /// `sub_dim`, so encode and query preparation index in bounds.
    fn check_shape(&self) -> Result<(), CodecError> {
        codec_envelope::validate_dim("OPQ", self.dim)?;
        let shape_ok = self.m > 0
            && self.k > 0
            && self.k <= MAX_CENTROIDS
            && self.m.checked_mul(self.sub_dim) == Some(self.dim)
            && self.dim.checked_mul(self.dim) == Some(self.rotation.len())
            && self.codebooks.len() == self.m
            && self
                .codebooks
                .iter()
                .all(|book| book.len() == self.k && book.iter().all(|c| c.len() == self.sub_dim));
        if shape_ok {
            Ok(())
        } else {
            Err(CodecError::Corrupt {
                detail: format!(
                    "OPQ codec shape does not match dim {}, m {}, k {}, sub_dim {}",
                    self.dim, self.m, self.k, self.sub_dim
                ),
            })
        }
    }

    /// Apply the rotation matrix to `v`, returning `R · v`.
    pub fn apply_rotation(&self, v: &[f32]) -> Vec<f32> {
        matvec(&self.rotation, v, self.dim)
    }

    fn encode_inner(&self, v: &[f32]) -> (Vec<u8>, UnifiedQuantizedVector) {
        let rotated = self.apply_rotation(v);
        let codes = pq_encode(&rotated, &self.codebooks, self.m, self.sub_dim);
        let uqv = make_uqv(&codes, self.dim as u16);
        (codes, uqv)
    }

    fn dequantize(&self, codes: &[u8]) -> Vec<f32> {
        dequantize_codes(codes, &self.codebooks)
    }
}

// ── Internal helpers ──────────────────────────────────────────────────────────

/// Most centroids a subspace holds: one byte per code.
const MAX_CENTROIDS: usize = 256;

/// Return a dim×dim row-major identity matrix.
fn identity(dim: usize) -> Vec<f32> {
    let mut mat = vec![0.0f32; dim * dim];
    for i in 0..dim {
        mat[i * dim + i] = 1.0;
    }
    mat
}

/// Dequantize PQ codes into a reconstructed vector in rotated space.
fn dequantize_codes(codes: &[u8], codebooks: &[Vec<Vec<f32>>]) -> Vec<f32> {
    let mut out = Vec::with_capacity(codebooks.len() * codebooks[0][0].len());
    for (s, &c) in codes.iter().enumerate() {
        out.extend_from_slice(&codebooks[s][c as usize]);
    }
    out
}

/// Row-major matrix-vector multiply: returns R · v.
#[inline]
fn matvec(r: &[f32], v: &[f32], dim: usize) -> Vec<f32> {
    let mut out = vec![0.0f32; dim];
    for i in 0..dim {
        let row = &r[i * dim..(i + 1) * dim];
        out[i] = row.iter().zip(v.iter()).map(|(a, b)| a * b).sum();
    }
    out
}

fn pq_encode(v: &[f32], codebooks: &[Vec<Vec<f32>>], m: usize, sub_dim: usize) -> Vec<u8> {
    let mut codes = Vec::with_capacity(m);
    for (s, codebook) in codebooks.iter().enumerate().take(m) {
        let offset = s * sub_dim;
        let sub = &v[offset..offset + sub_dim];
        let best = codebook
            .iter()
            .enumerate()
            .min_by(|(_, a), (_, b)| {
                l2_sq(sub, a)
                    .partial_cmp(&l2_sq(sub, b))
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .map(|(i, _)| i)
            .unwrap_or(0);
        codes.push(best as u8);
    }
    codes
}

fn train_codebooks(
    rotated: &[Vec<f32>],
    m: usize,
    k: usize,
    sub_dim: usize,
    kmeans_iters: usize,
    seed: u64,
) -> Vec<Vec<Vec<f32>>> {
    let mut codebooks = Vec::with_capacity(m);
    for s in 0..m {
        let offset = s * sub_dim;
        let sub_vecs: Vec<Vec<f32>> = rotated
            .iter()
            .map(|v| v[offset..offset + sub_dim].to_vec())
            .collect();
        let centroids = lloyd(
            &sub_vecs,
            sub_dim,
            k,
            kmeans_iters,
            seed ^ (s as u64 * 0x1234567),
        );
        codebooks.push(centroids);
    }
    codebooks
}

fn make_uqv(codes: &[u8], dim: u16) -> UnifiedQuantizedVector {
    let header = QuantHeader {
        quant_mode: QuantMode::Pq as u16,
        dim,
        global_scale: 1.0,
        residual_norm: 0.0,
        dot_quantized: 0.0,
        outlier_bitmask: 0,
        reserved: [0; 8],
    };
    UnifiedQuantizedVector::without_outliers(header, codes)
}

// ── VectorCodec wrapper types ─────────────────────────────────────────────────

/// Quantized form returned by [`OpqCodec::encode`].
pub struct OpqQuantized {
    codes: Vec<u8>,
    uqv: UnifiedQuantizedVector,
}

impl AsRef<UnifiedQuantizedVector> for OpqQuantized {
    fn as_ref(&self) -> &UnifiedQuantizedVector {
        &self.uqv
    }
}

/// Prepared query: rotated vector + flat ADC distance table (M×K, row-major).
pub struct OpqQuery {
    pub distance_table: Vec<f32>,
    #[allow(dead_code)]
    rotated: Vec<f32>,
}

// ── VectorCodec impl ──────────────────────────────────────────────────────────

impl VectorCodec for OpqCodec {
    type Quantized = OpqQuantized;
    type Query = OpqQuery;

    fn encode(&self, v: &[f32]) -> Self::Quantized {
        let (codes, uqv) = self.encode_inner(v);
        OpqQuantized { codes, uqv }
    }

    /// Rotate the query, then build flat ADC distance table `[M × K]`.
    fn prepare_query(&self, q: &[f32]) -> Self::Query {
        let rotated = self.apply_rotation(q);
        let mut table = vec![0.0f32; self.m * self.k];
        for s in 0..self.m {
            let offset = s * self.sub_dim;
            let sub_q = &rotated[offset..offset + self.sub_dim];
            for c in 0..self.k {
                table[s * self.k + c] = l2_sq(sub_q, &self.codebooks[s][c]);
            }
        }
        OpqQuery {
            distance_table: table,
            rotated,
        }
    }

    fn adc_lut(&self, q: &Self::Query) -> Option<AdcLut> {
        let mut lut = AdcLut::new(self.m as u16, self.k as u16);
        lut.table.copy_from_slice(&q.distance_table);
        Some(lut)
    }

    /// Symmetric: dequantize both sides in rotated space, compute L2.
    fn fast_symmetric_distance(&self, q: &Self::Quantized, v: &Self::Quantized) -> f32 {
        let qv = self.dequantize(&q.codes);
        let vv = self.dequantize(&v.codes);
        l2_sq(&qv, &vv)
    }

    /// Asymmetric: O(M) ADC table lookups — one per subspace.
    fn exact_asymmetric_distance(&self, q: &Self::Query, v: &Self::Quantized) -> f32 {
        v.codes
            .iter()
            .enumerate()
            .map(|(s, &code)| q.distance_table[s * self.k + code as usize])
            .sum()
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn tiny_dataset() -> Vec<Vec<f32>> {
        (0..10)
            .map(|i| {
                let base = i as f32 * 2.0;
                vec![
                    base,
                    base + 0.1,
                    base - 0.1,
                    base + 0.2,
                    base * 0.5,
                    base * 0.5 + 0.1,
                    base * 0.5 - 0.1,
                    base * 0.5 + 0.05,
                ]
            })
            .collect()
    }

    fn train_tiny() -> OpqCodec {
        let vecs = tiny_dataset();
        let refs: Vec<&[f32]> = vecs.iter().map(|v| v.as_slice()).collect();
        OpqCodec::train(&refs, 8, 2, 4, 10, 30).expect("train tiny OPQ")
    }

    #[test]
    fn encode_produces_m_bytes() {
        let codec = train_tiny();
        let vecs = tiny_dataset();
        for v in &vecs {
            let q = codec.encode(v);
            assert_eq!(q.codes.len(), codec.m);
        }
    }

    #[test]
    fn distance_is_non_negative() {
        let codec = train_tiny();
        let vecs = tiny_dataset();
        for v in &vecs {
            let qv = codec.encode(v);
            let qq = codec.prepare_query(v);
            let asym = codec.exact_asymmetric_distance(&qq, &qv);
            let sym = codec.fast_symmetric_distance(&qv, &qv);
            assert!(
                asym >= 0.0,
                "asymmetric distance must be non-negative, got {asym}"
            );
            assert!(
                sym >= 0.0,
                "symmetric distance must be non-negative, got {sym}"
            );
        }
    }

    #[test]
    fn top1_recall_on_training_set() {
        let vecs = tiny_dataset();
        let codec = train_tiny();
        let refs: Vec<&[f32]> = vecs.iter().map(|v| v.as_slice()).collect();
        let encoded: Vec<_> = refs.iter().map(|v| codec.encode(v)).collect();

        let mut correct = 0usize;
        for (i, v) in refs.iter().enumerate() {
            let query = codec.prepare_query(v);
            let best = encoded
                .iter()
                .enumerate()
                .min_by(|(_, a), (_, b)| {
                    codec
                        .exact_asymmetric_distance(&query, a)
                        .partial_cmp(&codec.exact_asymmetric_distance(&query, b))
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
                .map(|(idx, _)| idx)
                .unwrap_or(usize::MAX);
            if best == i {
                correct += 1;
            }
        }
        let recall = correct as f64 / vecs.len() as f64;
        // SVD-Procrustes converges to ~70% on this minimum-size synthetic set
        // (n=10, dim=8, m=2, k=4: 4 bits per vector, codespace collisions
        // inevitable). Empirical measurements on SIFT1M with realistic
        // (m=8, k=256, dim=128) routinely hit ≥0.95 — see bench harness.
        assert!(
            recall >= 0.70,
            "top-1 recall on training set too low: {correct}/{} = {recall:.2}",
            vecs.len()
        );
    }

    #[test]
    fn more_iterations_reduce_reconstruction_error() {
        let vecs = tiny_dataset();
        let refs: Vec<&[f32]> = vecs.iter().map(|v| v.as_slice()).collect();

        let codec_1 = OpqCodec::train(&refs, 8, 2, 4, 1, 10).expect("train 1-iter OPQ");
        let codec_5 = OpqCodec::train(&refs, 8, 2, 4, 5, 10).expect("train 5-iter OPQ");

        let mean_recon_error = |codec: &OpqCodec| -> f32 {
            refs.iter()
                .map(|v| {
                    let rotated = codec.apply_rotation(v);
                    let codes = pq_encode(&rotated, &codec.codebooks, codec.m, codec.sub_dim);
                    let recon = dequantize_codes(&codes, &codec.codebooks);
                    l2_sq(&rotated, &recon)
                })
                .sum::<f32>()
                / refs.len() as f32
        };

        let err_1 = mean_recon_error(&codec_1);
        let err_5 = mean_recon_error(&codec_5);

        assert!(
            err_5 <= err_1 * 1.05,
            "5-iter OPQ (err={err_5:.4}) should have ≤ reconstruction error than 1-iter (err={err_1:.4})"
        );
    }

    #[test]
    fn train_with_fewer_vectors_than_centroids_prepares_queries() {
        let vecs = tiny_dataset();
        let refs: Vec<&[f32]> = vecs.iter().map(|v| v.as_slice()).collect();
        let codec = OpqCodec::train(&refs, 8, 2, 256, 2, 5).expect("train OPQ");
        assert_eq!(codec.k, vecs.len());
        for v in &refs {
            let query = codec.prepare_query(v);
            assert_eq!(query.distance_table.len(), codec.m * codec.k);
            let encoded = codec.encode(v);
            assert!(codec.exact_asymmetric_distance(&query, &encoded) >= 0.0);
        }
    }

    #[test]
    fn train_rejects_m_not_dividing_dim() {
        let vecs = tiny_dataset();
        let refs: Vec<&[f32]> = vecs.iter().map(|v| v.as_slice()).collect();
        let err = OpqCodec::train(&refs, 8, 3, 4, 2, 5)
            .err()
            .expect("m=3 does not divide dim=8");
        assert!(matches!(err, CodecError::InvalidInput { .. }), "{err}");
    }

    #[test]
    fn train_rejects_empty_and_mismatched_input() {
        assert!(matches!(
            OpqCodec::train(&[], 8, 2, 4, 2, 5),
            Err(CodecError::InvalidInput { .. })
        ));
        let short = [1.0f32; 4];
        assert!(matches!(
            OpqCodec::train(&[&short[..]], 8, 2, 4, 2, 5),
            Err(CodecError::InvalidInput { .. })
        ));
    }

    #[test]
    fn to_bytes_from_bytes_roundtrip() {
        let codec = train_tiny();
        let bytes = codec.to_bytes().expect("to_bytes");
        let restored = OpqCodec::from_bytes(&bytes).expect("from_bytes");
        assert_eq!(restored.dim, codec.dim);
        assert_eq!(restored.m, codec.m);
        assert_eq!(restored.k, codec.k);
        let v = tiny_dataset().remove(3);
        assert_eq!(codec.encode(&v).codes, restored.encode(&v).codes);
    }

    #[test]
    fn from_bytes_rejects_bad_magic() {
        let mut bytes = train_tiny().to_bytes().expect("to_bytes");
        bytes[0] = b'X';
        assert!(OpqCodec::from_bytes(&bytes).is_err());
    }

    #[test]
    fn from_bytes_rejects_zero_dim() {
        let codec = OpqCodec {
            dim: 0,
            m: 1,
            k: 1,
            sub_dim: 0,
            rotation: Vec::new(),
            codebooks: Vec::new(),
        };
        let bytes = codec.to_bytes().unwrap();
        assert!(matches!(
            OpqCodec::from_bytes(&bytes),
            Err(CodecError::Corrupt { .. })
        ));
    }

    #[test]
    fn from_bytes_rejects_oversized_dim() {
        for bad_dim in [codec_envelope::MAX_VECTOR_DIM + 1, usize::MAX] {
            let codec = OpqCodec {
                dim: bad_dim,
                m: 1,
                k: 1,
                sub_dim: bad_dim,
                rotation: Vec::new(),
                codebooks: Vec::new(),
            };
            let bytes = codec.to_bytes().unwrap();
            assert!(matches!(
                OpqCodec::from_bytes(&bytes),
                Err(CodecError::Corrupt { .. })
            ));
        }
    }

    #[test]
    fn from_bytes_rejects_mismatched_rotation_and_codebook_lengths() {
        let mut bad_rotation = train_tiny();
        bad_rotation.rotation.pop();
        let bytes = bad_rotation.to_bytes().unwrap();
        assert!(matches!(
            OpqCodec::from_bytes(&bytes),
            Err(CodecError::Corrupt { .. })
        ));

        let mut bad_codebook = train_tiny();
        bad_codebook.codebooks[0][0].pop();
        let bytes = bad_codebook.to_bytes().unwrap();
        assert!(matches!(
            OpqCodec::from_bytes(&bytes),
            Err(CodecError::Corrupt { .. })
        ));
    }
}
