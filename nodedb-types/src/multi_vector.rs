// SPDX-License-Identifier: Apache-2.0

//! Multi-vector type for ColBERT-style late interaction retrieval.
//!
//! Stores N vectors per document (one per token/passage), all same dimension.
//! Contiguous `Vec<f32>` layout for cache efficiency: `[v0_d0..v0_dD, v1_d0..v1_dD, ...]`.

use serde::{Deserialize, Serialize};

/// A multi-vector: an array of dense vectors, all sharing the same dimension.
///
/// Used for ColBERT/ColPali-style late interaction where each document
/// produces one embedding per token. All vectors share a doc_id and are
/// inserted as separate HNSW nodes with shared doc_id metadata.
#[derive(Debug, Clone, PartialEq, Serialize, zerompk::ToMessagePack)]
pub struct MultiVector {
    /// Contiguous f32 data: `count × dim` elements.
    data: Vec<f32>,
    /// Number of vectors.
    count: usize,
    /// Dimensionality of each vector.
    dim: usize,
}

#[derive(Deserialize, zerompk::FromMessagePack)]
#[cfg_attr(test, derive(Serialize, zerompk::ToMessagePack))]
struct MultiVectorWire {
    data: Vec<f32>,
    count: usize,
    dim: usize,
}

impl<'de> Deserialize<'de> for MultiVector {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = MultiVectorWire::deserialize(deserializer)?;
        Self::from_raw(wire.data, wire.count, wire.dim).map_err(serde::de::Error::custom)
    }
}

impl<'a> zerompk::FromMessagePack<'a> for MultiVector {
    fn read<R: zerompk::Read<'a>>(reader: &mut R) -> zerompk::Result<Self> {
        let wire = <MultiVectorWire as zerompk::FromMessagePack<'a>>::read(reader)?;
        Self::from_raw(wire.data, wire.count, wire.dim).map_err(|err| match err {
            MultiVectorError::DataLengthMismatch { expected, got } => {
                zerompk::Error::ArrayLengthMismatch {
                    expected,
                    actual: got,
                }
            }
            other => zerompk::Error::IoError(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                other,
            )),
        })
    }
}

impl MultiVector {
    /// Create from a list of vectors. All must have the same dimension.
    pub fn from_vectors(vectors: Vec<Vec<f32>>) -> Result<Self, MultiVectorError> {
        if vectors.is_empty() {
            return Err(MultiVectorError::Empty);
        }
        let dim = vectors[0].len();
        if dim == 0 {
            return Err(MultiVectorError::ZeroDimension);
        }
        let count = vectors.len();
        let total = count
            .checked_mul(dim)
            .ok_or(MultiVectorError::DimensionsOverflow { count, dim })?;
        let mut data = Vec::with_capacity(total);
        for (i, v) in vectors.iter().enumerate() {
            if v.len() != dim {
                return Err(MultiVectorError::DimensionMismatch {
                    expected: dim,
                    got: v.len(),
                    index: i,
                });
            }
            for &val in v {
                if !val.is_finite() {
                    return Err(MultiVectorError::NonFiniteValue);
                }
            }
            data.extend_from_slice(v);
        }
        Ok(Self { data, count, dim })
    }

    /// Create from contiguous f32 data with known count and dim.
    pub fn from_raw(data: Vec<f32>, count: usize, dim: usize) -> Result<Self, MultiVectorError> {
        if count == 0 {
            return Err(MultiVectorError::Empty);
        }
        if dim == 0 {
            return Err(MultiVectorError::ZeroDimension);
        }
        let expected = count
            .checked_mul(dim)
            .ok_or(MultiVectorError::DimensionsOverflow { count, dim })?;
        if data.len() != expected {
            return Err(MultiVectorError::DataLengthMismatch {
                expected,
                got: data.len(),
            });
        }
        if data.iter().any(|v| !v.is_finite()) {
            return Err(MultiVectorError::NonFiniteValue);
        }
        Ok(Self { data, count, dim })
    }

    /// Number of vectors.
    pub fn count(&self) -> usize {
        self.count
    }

    /// Dimensionality of each vector.
    pub fn dim(&self) -> usize {
        self.dim
    }

    /// Access the i-th vector as a slice.
    pub fn get(&self, i: usize) -> Option<&[f32]> {
        if i >= self.count {
            return None;
        }
        let start = i.checked_mul(self.dim)?;
        let end = start.checked_add(self.dim)?;
        self.data.get(start..end)
    }

    /// Iterate over all vectors as slices.
    pub fn iter(&self) -> impl Iterator<Item = &[f32]> {
        self.data.chunks_exact(self.dim)
    }

    /// Extract all vectors as owned Vec<Vec<f32>>.
    pub fn to_vectors(&self) -> Vec<Vec<f32>> {
        self.iter().map(|s| s.to_vec()).collect()
    }

    /// Access the raw contiguous data.
    pub fn raw_data(&self) -> &[f32] {
        &self.data
    }
}

/// Aggregation mode for multi-vector scoring.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum MultiVectorScoreMode {
    /// MaxSim: max similarity across all document vectors (ColBERT scoring).
    MaxSim,
    /// Average similarity across all document vectors.
    AvgSim,
    /// Sum of similarities across all document vectors.
    SumSim,
}

impl MultiVectorScoreMode {
    /// Parse from string.
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "max_sim" | "maxsim" => Some(Self::MaxSim),
            "avg_sim" | "avgsim" => Some(Self::AvgSim),
            "sum_sim" | "sumsim" => Some(Self::SumSim),
            _ => None,
        }
    }

    /// Aggregate a set of similarity scores for one document.
    pub fn aggregate(&self, scores: &[f32]) -> f32 {
        if scores.is_empty() {
            return 0.0;
        }
        match self {
            Self::MaxSim => scores.iter().cloned().reduce(f32::max).unwrap_or(0.0),
            Self::AvgSim => scores.iter().sum::<f32>() / scores.len() as f32,
            Self::SumSim => scores.iter().sum(),
        }
    }
}

/// Errors from multi-vector construction.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum MultiVectorError {
    Empty,
    ZeroDimension,
    NonFiniteValue,
    DimensionMismatch {
        expected: usize,
        got: usize,
        index: usize,
    },
    DataLengthMismatch {
        expected: usize,
        got: usize,
    },
    DimensionsOverflow {
        count: usize,
        dim: usize,
    },
}

impl std::fmt::Display for MultiVectorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "multi-vector must contain at least one vector"),
            Self::ZeroDimension => write!(f, "vector dimension must be > 0"),
            Self::NonFiniteValue => write!(f, "vector values must be finite"),
            Self::DimensionMismatch {
                expected,
                got,
                index,
            } => write!(
                f,
                "dimension mismatch at vector {index}: expected {expected}, got {got}"
            ),
            Self::DataLengthMismatch { expected, got } => {
                write!(f, "data length mismatch: expected {expected}, got {got}")
            }
            Self::DimensionsOverflow { count, dim } => {
                write!(f, "dimensions overflow: {count}×{dim}")
            }
        }
    }
}

impl std::error::Error for MultiVectorError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_vectors_basic() {
        let mv = MultiVector::from_vectors(vec![vec![1.0, 2.0, 3.0], vec![4.0, 5.0, 6.0]]).unwrap();
        assert_eq!(mv.count(), 2);
        assert_eq!(mv.dim(), 3);
        assert_eq!(mv.get(0).unwrap(), &[1.0, 2.0, 3.0]);
        assert_eq!(mv.get(1).unwrap(), &[4.0, 5.0, 6.0]);
        assert!(mv.get(2).is_none());
    }

    #[test]
    fn dimension_mismatch_rejected() {
        let err = MultiVector::from_vectors(vec![vec![1.0, 2.0], vec![3.0]]).unwrap_err();
        assert!(matches!(err, MultiVectorError::DimensionMismatch { .. }));
    }

    #[test]
    fn non_finite_rejected() {
        assert!(MultiVector::from_vectors(vec![vec![f32::NAN]]).is_err());
    }

    #[test]
    fn empty_rejected() {
        assert!(MultiVector::from_vectors(vec![]).is_err());
    }

    #[test]
    fn iter_all_vectors() {
        let mv = MultiVector::from_vectors(vec![vec![1.0, 2.0], vec![3.0, 4.0], vec![5.0, 6.0]])
            .unwrap();
        let collected: Vec<&[f32]> = mv.iter().collect();
        assert_eq!(collected.len(), 3);
        assert_eq!(collected[2], &[5.0, 6.0]);
    }

    #[test]
    fn serde_roundtrip() {
        let mv = MultiVector::from_vectors(vec![vec![1.0, 2.0], vec![3.0, 4.0]]).unwrap();
        let bytes = zerompk::to_msgpack_vec(&mv).unwrap();
        let restored: MultiVector = zerompk::from_msgpack(&bytes).unwrap();
        assert_eq!(mv, restored);

        let json = serde_json::to_string(&mv).unwrap();
        let json_restored: MultiVector = serde_json::from_str(&json).unwrap();
        assert_eq!(mv, json_restored);
    }

    #[test]
    fn from_raw_rejects_overflow() {
        let half = 1usize << (usize::BITS / 2);
        assert!(matches!(
            MultiVector::from_raw(vec![], half, half),
            Err(MultiVectorError::DimensionsOverflow { count, dim })
                if count == half && dim == half
        ));
        assert!(matches!(
            MultiVector::from_raw(vec![], usize::MAX, 2),
            Err(MultiVectorError::DimensionsOverflow { .. })
        ));
    }

    #[test]
    fn from_raw_rejects_invalid_invariants() {
        assert!(matches!(
            MultiVector::from_raw(vec![], 0, 2),
            Err(MultiVectorError::Empty)
        ));
        assert!(matches!(
            MultiVector::from_raw(vec![], 2, 0),
            Err(MultiVectorError::ZeroDimension)
        ));
        assert!(matches!(
            MultiVector::from_raw(vec![1.0], 2, 2),
            Err(MultiVectorError::DataLengthMismatch {
                expected: 4,
                got: 1
            })
        ));
        assert!(matches!(
            MultiVector::from_raw(vec![1.0, f32::NAN], 1, 2),
            Err(MultiVectorError::NonFiniteValue)
        ));
        assert!(matches!(
            MultiVector::from_raw(vec![1.0, f32::INFINITY], 1, 2),
            Err(MultiVectorError::NonFiniteValue)
        ));
    }

    #[test]
    fn deserialization_rejects_invalid_invariants() {
        let invalid = [
            MultiVectorWire {
                data: vec![],
                count: 0,
                dim: 2,
            },
            MultiVectorWire {
                data: vec![],
                count: 2,
                dim: 0,
            },
            MultiVectorWire {
                data: vec![1.0],
                count: 2,
                dim: 2,
            },
            MultiVectorWire {
                data: vec![],
                count: usize::MAX,
                dim: 2,
            },
        ];
        for wire in &invalid {
            let mp = zerompk::to_msgpack_vec(wire).unwrap();
            assert!(zerompk::from_msgpack::<MultiVector>(&mp).is_err());
            let json = serde_json::to_string(wire).unwrap();
            assert!(serde_json::from_str::<MultiVector>(&json).is_err());
        }

        let non_finite = MultiVectorWire {
            data: vec![1.0, f32::NAN],
            count: 1,
            dim: 2,
        };
        let mp = zerompk::to_msgpack_vec(&non_finite).unwrap();
        assert!(zerompk::from_msgpack::<MultiVector>(&mp).is_err());
    }

    #[test]
    fn score_modes() {
        let scores = vec![0.5, 0.8, 0.3];
        assert!((MultiVectorScoreMode::MaxSim.aggregate(&scores) - 0.8).abs() < 1e-6);
        assert!((MultiVectorScoreMode::SumSim.aggregate(&scores) - 1.6).abs() < 1e-6);
        let avg = MultiVectorScoreMode::AvgSim.aggregate(&scores);
        assert!((avg - 0.5333).abs() < 0.01);
    }
}
