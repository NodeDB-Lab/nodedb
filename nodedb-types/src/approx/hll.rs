// SPDX-License-Identifier: Apache-2.0

//! HyperLogLog — approximate count distinct (12 KB memory, ~0.8% error).

const MIN_PRECISION: u8 = 4;
const MAX_PRECISION: u8 = 18;

/// HyperLogLog cardinality estimator.
///
/// Uses 2^14 = 16384 registers (12 KB memory). Achieves ~0.8% relative
/// error at any cardinality. Mergeable: `hll_a.merge(&hll_b)` produces
/// the union cardinality.
#[derive(Debug, zerompk::ToMessagePack)]
pub struct HyperLogLog {
    registers: Vec<u8>,
    precision: u8,
}

#[derive(zerompk::FromMessagePack)]
#[cfg_attr(test, derive(zerompk::ToMessagePack))]
struct RawHyperLogLog {
    registers: Vec<u8>,
    precision: u8,
}

impl<'a> zerompk::FromMessagePack<'a> for HyperLogLog {
    fn read<R: zerompk::Read<'a>>(reader: &mut R) -> zerompk::Result<Self> {
        let raw = RawHyperLogLog::read(reader)?;
        if !(MIN_PRECISION..=MAX_PRECISION).contains(&raw.precision) {
            return Err(zerompk::Error::IoError(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "hyperloglog precision {} is outside {MIN_PRECISION}..={MAX_PRECISION}",
                    raw.precision
                ),
            )));
        }
        let expected = 1usize << raw.precision;
        if raw.registers.len() != expected {
            return Err(zerompk::Error::ArrayLengthMismatch {
                expected,
                actual: raw.registers.len(),
            });
        }
        Ok(Self {
            registers: raw.registers,
            precision: raw.precision,
        })
    }
}

fn precision_for_len(len: usize) -> Option<u8> {
    if !len.is_power_of_two() {
        return None;
    }
    let p = u8::try_from(len.trailing_zeros()).ok()?;
    (MIN_PRECISION..=MAX_PRECISION).contains(&p).then_some(p)
}

fn is_valid_precision_and_len(precision: u8, len: usize) -> bool {
    (MIN_PRECISION..=MAX_PRECISION).contains(&precision) && len == (1usize << precision)
}

impl HyperLogLog {
    pub fn new() -> Self {
        Self::with_precision(14)
    }

    pub fn with_precision(p: u8) -> Self {
        let p = p.clamp(MIN_PRECISION, MAX_PRECISION);
        let m = 1usize << p;
        Self {
            registers: vec![0u8; m],
            precision: p,
        }
    }

    pub fn add(&mut self, value: u64) {
        let m = self.registers.len();
        if !is_valid_precision_and_len(self.precision, m) {
            return;
        }
        let hash = splitmix64(value);
        let idx = (hash as usize) & (m - 1);
        let remaining = hash >> self.precision;
        let leading_zeros = if remaining == 0 {
            (64 - self.precision) + 1
        } else {
            (remaining.leading_zeros() as u8).saturating_sub(self.precision) + 1
        };
        if leading_zeros > self.registers[idx] {
            self.registers[idx] = leading_zeros;
        }
    }

    pub fn add_batch(&mut self, values: &[u64]) {
        for &v in values {
            self.add(v);
        }
    }

    pub fn add_f64_batch(&mut self, values: &[f64]) {
        for &v in values {
            self.add(v.to_bits());
        }
    }

    pub fn estimate(&self) -> f64 {
        if self.registers.is_empty() {
            return 0.0;
        }
        let m = self.registers.len() as f64;
        let alpha = match self.registers.len() {
            16 => 0.673,
            32 => 0.697,
            64 => 0.709,
            _ => 0.7213 / (1.0 + 1.079 / m),
        };

        let sum: f64 = self
            .registers
            .iter()
            .map(|&r| 2.0f64.powi(-(r as i32)))
            .sum();
        let raw_estimate = alpha * m * m / sum;

        if raw_estimate <= 2.5 * m {
            let zeros = self.registers.iter().filter(|&&r| r == 0).count() as f64;
            if zeros > 0.0 {
                return m * (m / zeros).ln();
            }
        }

        raw_estimate
    }

    /// Merge `other` into `self`. Sketches of different precision merge at
    /// the lower one: the finer sketch folds down first.
    pub fn merge(&mut self, other: &HyperLogLog) {
        let target = self.precision.min(other.precision);
        if self.precision > target {
            self.registers = self.folded_to(target);
            self.precision = target;
        }
        let other_registers = other.folded_to(target);
        for (mine, &theirs) in self.registers.iter_mut().zip(&other_registers) {
            if theirs > *mine {
                *mine = theirs;
            }
        }
    }

    /// The registers this sketch would hold at `target` precision, for a
    /// `target` at or below its own. The register index is the low bits of the
    /// hash, so the bits `target..precision` of the index move into the
    /// remainder.
    fn folded_to(&self, target: u8) -> Vec<u8> {
        if target >= self.precision
            || !is_valid_precision_and_len(self.precision, self.registers.len())
        {
            return self.registers.clone();
        }
        let extra_bits = u32::from(self.precision - target);
        let mut folded = vec![0u8; 1usize << target];
        let full_rank = (64 - self.precision) + 1;
        for (index, &rank) in self.registers.iter().enumerate() {
            if rank == 0 {
                continue;
            }
            let extra = (index >> target) as u64;
            let folded_rank = if rank < full_rank {
                rank
            } else if extra != 0 {
                (64 - self.precision) + (extra_bits - (u64::BITS - extra.leading_zeros())) as u8 + 1
            } else {
                (64 - target) + 1
            };
            let slot = index & ((1usize << target) - 1);
            if folded_rank > folded[slot] {
                folded[slot] = folded_rank;
            }
        }
        folded
    }

    pub fn memory_bytes(&self) -> usize {
        self.registers.len()
    }

    /// Access raw registers for serialization.
    pub fn registers(&self) -> &[u8] {
        &self.registers
    }

    /// Reconstruct from serialized registers, returning `None` if `data.len()`
    /// is not a valid power of two in `2^4..=2^18`.
    pub fn from_registers(data: &[u8]) -> Option<Self> {
        let precision = precision_for_len(data.len())?;
        Some(Self {
            registers: data.to_vec(),
            precision,
        })
    }
}

impl Default for HyperLogLog {
    fn default() -> Self {
        Self::new()
    }
}

/// Splitmix64 hash — excellent avalanche for sequential integers.
fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hll_empty() {
        let hll = HyperLogLog::new();
        assert!(hll.estimate() < 1.0);
    }

    #[test]
    fn hll_small_cardinality() {
        let mut hll = HyperLogLog::new();
        for i in 0..100u64 {
            hll.add(i);
        }
        let est = hll.estimate();
        assert!((90.0..110.0).contains(&est), "expected ~100, got {est:.0}");
    }

    #[test]
    fn hll_large_cardinality() {
        let mut hll = HyperLogLog::new();
        for i in 0..100_000u64 {
            hll.add(i);
        }
        let est = hll.estimate();
        let error = (est - 100_000.0).abs() / 100_000.0;
        assert!(error < 0.05, "expected <5% error, got {error:.3}");
    }

    #[test]
    fn hll_duplicates_ignored() {
        let mut hll = HyperLogLog::new();
        for _ in 0..10_000 {
            hll.add(42);
        }
        let est = hll.estimate();
        assert!(est < 5.0, "expected ~1, got {est:.0}");
    }

    #[test]
    fn hll_merge() {
        let mut a = HyperLogLog::new();
        let mut b = HyperLogLog::new();
        for i in 0..5000u64 {
            a.add(i);
        }
        for i in 3000..8000u64 {
            b.add(i);
        }
        a.merge(&b);
        let est = a.estimate();
        let error = (est - 8000.0).abs() / 8000.0;
        assert!(error < 0.05, "expected ~8000, got {est:.0}");
    }

    #[test]
    fn merge_of_different_precisions_equals_the_lower_precision_sketch() {
        let mut fine = HyperLogLog::with_precision(14);
        let mut coarse = HyperLogLog::with_precision(12);
        for i in 0..20_000u64 {
            fine.add(i);
            coarse.add(i);
        }

        let mut folded = HyperLogLog::with_precision(14);
        for i in 0..20_000u64 {
            folded.add(i);
        }
        folded.merge(&HyperLogLog::with_precision(12));
        assert_eq!(folded.precision, 12);
        assert_eq!(folded.registers, coarse.registers);

        let mut other_way = HyperLogLog::with_precision(12);
        other_way.merge(&fine);
        assert_eq!(other_way.registers, coarse.registers);
    }

    #[test]
    fn hll_f64_batch() {
        let mut hll = HyperLogLog::new();
        let values: Vec<f64> = (0..1000).map(|i| i as f64 * 0.1).collect();
        hll.add_f64_batch(&values);
        let est = hll.estimate();
        assert!(
            (900.0..1100.0).contains(&est),
            "expected ~1000, got {est:.0}"
        );
    }

    #[test]
    fn hll_memory() {
        let hll = HyperLogLog::new();
        assert_eq!(hll.memory_bytes(), 16384);
    }

    #[test]
    fn hll_msgpack_roundtrip_merge_semantics() {
        let mut a = HyperLogLog::new();
        let mut b = HyperLogLog::new();
        for i in 0..1000u64 {
            a.add(i);
        }
        for i in 500..1500u64 {
            b.add(i);
        }

        let bytes = zerompk::to_msgpack_vec(&a).expect("serialize HLL");
        let mut a_prime: HyperLogLog = zerompk::from_msgpack(&bytes).expect("deserialize HLL");

        // Merge b into deserialized a'.
        a_prime.merge(&b);

        // Merge b into original a.
        a.merge(&b);

        // Both should estimate ~1500 (the union cardinality).
        let est_orig = a.estimate();
        let est_rt = a_prime.estimate();
        // Allow 1% relative difference between the two paths (they are identical state).
        let diff = (est_orig - est_rt).abs() / est_orig.max(1.0);
        assert!(
            diff < 0.01,
            "roundtrip diverged: orig={est_orig:.0}, roundtrip={est_rt:.0}"
        );
    }

    #[test]
    fn from_registers_rejects_empty_and_invalid_lengths() {
        assert!(HyperLogLog::from_registers(&[]).is_none());
        assert!(HyperLogLog::from_registers(&[0u8; 8]).is_none());
        assert!(HyperLogLog::from_registers(&[0u8; 17]).is_none());
        assert!(HyperLogLog::from_registers(&[0u8; 524_288]).is_none());

        for p in MIN_PRECISION..=MAX_PRECISION {
            let len = 1usize << p;
            let mut hll = HyperLogLog::from_registers(&vec![0u8; len]).unwrap();
            hll.add(42);
            assert!(hll.estimate() > 0.0);
        }
    }

    #[test]
    fn msgpack_rejects_empty_registers_and_invalid_precision() {
        let invalid_cases = [
            RawHyperLogLog {
                registers: vec![],
                precision: 14,
            },
            RawHyperLogLog {
                registers: vec![0; 16],
                precision: 64,
            },
            RawHyperLogLog {
                registers: vec![0; 8],
                precision: 3,
            },
            RawHyperLogLog {
                registers: vec![0; 15],
                precision: 4,
            },
            RawHyperLogLog {
                registers: vec![0; 16],
                precision: 19,
            },
        ];

        for raw in invalid_cases {
            let bytes = zerompk::to_msgpack_vec(&raw).unwrap();
            assert!(zerompk::from_msgpack::<HyperLogLog>(&bytes).is_err());
        }
    }

    #[test]
    fn an_out_of_range_precision_is_invalid_data_not_a_marker_byte() {
        for precision in [3u8, 19, 64] {
            let raw = RawHyperLogLog {
                registers: vec![0; 16],
                precision,
            };
            let bytes = zerompk::to_msgpack_vec(&raw).unwrap();
            match zerompk::from_msgpack::<HyperLogLog>(&bytes) {
                Err(zerompk::Error::IoError(e)) => {
                    assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);
                }
                other => panic!("precision {precision}: {other:?}"),
            }
        }
    }
}
