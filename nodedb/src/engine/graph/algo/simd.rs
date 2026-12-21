// SPDX-License-Identifier: BUSL-1.1

//! SIMD-accelerated kernels for graph algorithm hot loops.
//!
//! Runtime dispatch selects the fastest available instruction set:
//! - **AVX-512**: 8 × f64 per instruction (Intel Xeon, AMD Zen 4+)
//! - **AVX2+FMA**: 4 × f64 per instruction (most x86_64 since 2013)
//! - **NEON**: 2 × f64 per instruction (ARM64: Graviton, Apple Silicon)
//! - **Scalar fallback**: auto-vectorized by LLVM
//!
//! Kernels provided:
//! - `fill_f64`: broadcast a value into an f64 slice
//! - `l1_norm_delta`: L1 norm of element-wise difference `|a[i] - b[i]|`
//! - `dangling_sum`: sum elements where mask is true (dangling node rank)
//! - `sorted_intersection_count`: count common elements in two sorted u32 slices

/// Runtime-selected SIMD kernel set for graph algorithms.
pub struct GraphSimd {
    pub fill_f64: fn(&mut [f64], f64),
    pub l1_norm_delta: fn(&[f64], &[f64]) -> f64,
    pub dangling_sum: fn(&[f64], &[bool]) -> f64,
    pub sorted_intersection_count: fn(&[u32], &[u32]) -> usize,
    pub name: &'static str,
}

impl GraphSimd {
    /// Detect CPU features and select the best kernels.
    pub fn detect() -> Self {
        #[cfg(target_arch = "x86_64")]
        {
            if std::is_x86_feature_detected!("avx512f") {
                return Self {
                    fill_f64: avx512::fill_f64,
                    l1_norm_delta: avx512::l1_norm_delta,
                    dangling_sum: avx512::dangling_sum,
                    sorted_intersection_count: scalar::sorted_intersection_count,
                    name: "avx512",
                };
            }
            if std::is_x86_feature_detected!("avx2") && std::is_x86_feature_detected!("fma") {
                return Self {
                    fill_f64: avx2::fill_f64,
                    l1_norm_delta: avx2::l1_norm_delta,
                    dangling_sum: avx2::dangling_sum,
                    sorted_intersection_count: scalar::sorted_intersection_count,
                    name: "avx2",
                };
            }
        }

        #[cfg(target_arch = "aarch64")]
        {
            return Self {
                fill_f64: neon::fill_f64,
                l1_norm_delta: neon::l1_norm_delta,
                dangling_sum: neon::dangling_sum,
                sorted_intersection_count: scalar::sorted_intersection_count,
                name: "neon",
            };
        }

        #[allow(unreachable_code)]
        Self {
            fill_f64: scalar::fill_f64,
            l1_norm_delta: scalar::l1_norm_delta,
            dangling_sum: scalar::dangling_sum,
            sorted_intersection_count: scalar::sorted_intersection_count,
            name: "scalar",
        }
    }
}

// ══════════════════════════════════════════════════════════════════
//  Scalar fallback (auto-vectorized by LLVM)
// ══════════════════════════════════════════════════════════════════

pub mod scalar {
    /// Broadcast fill.
    pub fn fill_f64(dst: &mut [f64], val: f64) {
        for d in dst.iter_mut() {
            *d = val;
        }
    }

    /// L1 norm of element-wise difference.
    pub fn l1_norm_delta(a: &[f64], b: &[f64]) -> f64 {
        let n = a.len().min(b.len());
        let mut sum = 0.0f64;
        for i in 0..n {
            sum += (a[i] - b[i]).abs();
        }
        sum
    }

    /// Sum of a[i] where mask[i] is true.
    pub fn dangling_sum(a: &[f64], mask: &[bool]) -> f64 {
        let n = a.len().min(mask.len());
        let mut sum = 0.0f64;
        for i in 0..n {
            if mask[i] {
                sum += a[i];
            }
        }
        sum
    }

    /// Count common elements in two sorted u32 slices (merge intersection).
    pub fn sorted_intersection_count(a: &[u32], b: &[u32]) -> usize {
        let (mut i, mut j) = (0, 0);
        let mut count = 0;
        while i < a.len() && j < b.len() {
            match a[i].cmp(&b[j]) {
                std::cmp::Ordering::Less => i += 1,
                std::cmp::Ordering::Greater => j += 1,
                std::cmp::Ordering::Equal => {
                    count += 1;
                    i += 1;
                    j += 1;
                }
            }
        }
        count
    }
}

// ══════════════════════════════════════════════════════════════════
//  AVX-512 (x86_64, 8 × f64 per op)
// ══════════════════════════════════════════════════════════════════

#[cfg(target_arch = "x86_64")]
pub mod avx512 {
    #[cfg(target_arch = "x86_64")]
    use std::arch::x86_64::*;

    const LANE: usize = 8; // 512 bits / 64 bits

    pub fn fill_f64(dst: &mut [f64], val: f64) {
        // SAFETY: avx512f feature checked at runtime dispatch.
        unsafe {
            let n = dst.len();
            let vec_val = _mm512_set1_pd(val);
            let mut i = 0;
            while i + LANE <= n {
                _mm512_storeu_pd(dst.as_mut_ptr().add(i), vec_val);
                i += LANE;
            }
            while i < n {
                *dst.get_unchecked_mut(i) = val;
                i += 1;
            }
        }
    }

    pub fn l1_norm_delta(a: &[f64], b: &[f64]) -> f64 {
        unsafe {
            let n = a.len().min(b.len());
            let mut acc = _mm512_setzero_pd();
            let sign_mask = _mm512_set1_pd(-0.0);
            let mut i = 0;

            while i + LANE <= n {
                let va = _mm512_loadu_pd(a.as_ptr().add(i));
                let vb = _mm512_loadu_pd(b.as_ptr().add(i));
                let diff = _mm512_sub_pd(va, vb);
                let abs_diff = _mm512_andnot_pd(sign_mask, diff);
                acc = _mm512_add_pd(acc, abs_diff);
                i += LANE;
            }

            let mut sum = _mm512_reduce_add_pd(acc);
            while i < n {
                sum += (*a.get_unchecked(i) - *b.get_unchecked(i)).abs();
                i += 1;
            }
            sum
        }
    }

    pub fn dangling_sum(a: &[f64], mask: &[bool]) -> f64 {
        let n = a.len().min(mask.len());
        let mut sum = 0.0f64;
        for i in 0..n {
            if mask[i] {
                sum += a[i];
            }
        }
        sum
    }
}

// ══════════════════════════════════════════════════════════════════
//  AVX2 + FMA (x86_64, 4 × f64 per op)
// ══════════════════════════════════════════════════════════════════

#[cfg(target_arch = "x86_64")]
pub mod avx2 {
    #[cfg(target_arch = "x86_64")]
    use std::arch::x86_64::*;

    const LANE: usize = 4; // 256 bits / 64 bits

    pub fn fill_f64(dst: &mut [f64], val: f64) {
        // SAFETY: avx2 feature checked at runtime dispatch.
        unsafe {
            let n = dst.len();
            let vec_val = _mm256_set1_pd(val);
            let mut i = 0;
            while i + LANE <= n {
                _mm256_storeu_pd(dst.as_mut_ptr().add(i), vec_val);
                i += LANE;
            }
            while i < n {
                *dst.get_unchecked_mut(i) = val;
                i += 1;
            }
        }
    }

    pub fn l1_norm_delta(a: &[f64], b: &[f64]) -> f64 {
        // SAFETY: avx2 feature checked at runtime dispatch.
        unsafe {
            let n = a.len().min(b.len());
            let mut acc = _mm256_setzero_pd();
            let sign_mask = _mm256_set1_pd(-0.0);
            let mut i = 0;

            while i + LANE <= n {
                let va = _mm256_loadu_pd(a.as_ptr().add(i));
                let vb = _mm256_loadu_pd(b.as_ptr().add(i));
                let diff = _mm256_sub_pd(va, vb);
                let abs_diff = _mm256_andnot_pd(sign_mask, diff);
                acc = _mm256_add_pd(acc, abs_diff);
                i += LANE;
            }

            let hi = _mm256_extractf128_pd(acc, 1);
            let lo = _mm256_castpd256_pd128(acc);
            let sum128 = _mm_add_pd(lo, hi);
            let sum_hi = _mm_unpackhi_pd(sum128, sum128);
            let final_sum = _mm_add_sd(sum128, sum_hi);
            let mut sum = _mm_cvtsd_f64(final_sum);

            while i < n {
                sum += (*a.get_unchecked(i) - *b.get_unchecked(i)).abs();
                i += 1;
            }
            sum
        }
    }

    pub fn dangling_sum(a: &[f64], mask: &[bool]) -> f64 {
        let n = a.len().min(mask.len());
        let mut sum = 0.0f64;
        for i in 0..n {
            if mask[i] {
                sum += a[i];
            }
        }
        sum
    }
}

// ══════════════════════════════════════════════════════════════════
//  NEON (aarch64, 2 × f64 per op)
// ══════════════════════════════════════════════════════════════════

#[cfg(target_arch = "aarch64")]
pub mod neon {
    use std::arch::aarch64::*;

    const LANE: usize = 2; // 128 bits / 64 bits

    pub fn fill_f64(dst: &mut [f64], val: f64) {
        // SAFETY: NEON is guaranteed on aarch64.
        unsafe { fill_f64_inner(dst, val) }
    }

    unsafe fn fill_f64_inner(dst: &mut [f64], val: f64) {
        let n = dst.len();
        // SAFETY: callers enter this helper only on aarch64, where NEON is guaranteed.
        let vec_val = unsafe { vdupq_n_f64(val) };
        let mut i = 0;
        while i + LANE <= n {
            // SAFETY: `i + LANE <= n`, so the two-lane store is in bounds.
            unsafe { vst1q_f64(dst.as_mut_ptr().add(i), vec_val) };
            i += LANE;
        }
        while i < n {
            // SAFETY: guarded by `i < n`.
            unsafe { *dst.get_unchecked_mut(i) = val };
            i += 1;
        }
    }

    pub fn l1_norm_delta(a: &[f64], b: &[f64]) -> f64 {
        unsafe { l1_norm_delta_inner(a, b) }
    }

    unsafe fn l1_norm_delta_inner(a: &[f64], b: &[f64]) -> f64 {
        let n = a.len().min(b.len());
        // SAFETY: callers enter this helper only on aarch64, where NEON is guaranteed.
        let mut acc = unsafe { vdupq_n_f64(0.0) };
        let mut i = 0;

        while i + LANE <= n {
            // SAFETY: `i + LANE <= n`, and `n` is the shorter input length.
            let (va, vb) = unsafe { (vld1q_f64(a.as_ptr().add(i)), vld1q_f64(b.as_ptr().add(i))) };
            // SAFETY: callers enter this helper only on aarch64, where NEON is guaranteed.
            let diff = unsafe { vsubq_f64(va, vb) };
            // SAFETY: callers enter this helper only on aarch64, where NEON is guaranteed.
            let abs_diff = unsafe { vabsq_f64(diff) };
            // SAFETY: callers enter this helper only on aarch64, where NEON is guaranteed.
            acc = unsafe { vaddq_f64(acc, abs_diff) };
            i += LANE;
        }

        // SAFETY: callers enter this helper only on aarch64, where NEON is guaranteed.
        let mut sum = unsafe { vgetq_lane_f64(acc, 0) + vgetq_lane_f64(acc, 1) };

        while i < n {
            // SAFETY: guarded by `i < n`, and `n` is the shorter input length.
            unsafe {
                sum += (*a.get_unchecked(i) - *b.get_unchecked(i)).abs();
            }
            i += 1;
        }
        sum
    }

    pub fn dangling_sum(a: &[f64], mask: &[bool]) -> f64 {
        let n = a.len().min(mask.len());
        let mut sum = 0.0f64;
        for i in 0..n {
            if mask[i] {
                sum += a[i];
            }
        }
        sum
    }
}

// ══════════════════════════════════════════════════════════════════
//  Public convenience functions (use global dispatch)
// ══════════════════════════════════════════════════════════════════

use std::sync::OnceLock;

static RUNTIME: OnceLock<GraphSimd> = OnceLock::new();

/// Get the global SIMD runtime (initialized on first call).
pub fn runtime() -> &'static GraphSimd {
    RUNTIME.get_or_init(GraphSimd::detect)
}

/// SIMD-accelerated broadcast fill.
pub fn simd_fill_f64(dst: &mut [f64], val: f64) {
    (runtime().fill_f64)(dst, val);
}

/// SIMD-accelerated L1 norm of element-wise difference.
pub fn simd_l1_norm_delta(a: &[f64], b: &[f64]) -> f64 {
    (runtime().l1_norm_delta)(a, b)
}

/// SIMD-accelerated dangling node rank sum.
pub fn simd_dangling_sum(ranks: &[f64], is_dangling: &[bool]) -> f64 {
    (runtime().dangling_sum)(ranks, is_dangling)
}

/// SIMD/scalar sorted set intersection count.
pub fn simd_sorted_intersection_count(a: &[u32], b: &[u32]) -> usize {
    (runtime().sorted_intersection_count)(a, b)
}

#[cfg(test)]
#[path = "simd_tests.rs"]
mod tests;
