// SPDX-License-Identifier: Apache-2.0

//! Graph algorithm enum and parameter bag.
//!
//! `GraphAlgorithm` identifies which algorithm to run.
//! `AlgoParams` carries the union of all algorithm parameters — each
//! algorithm validates and extracts what it needs.

use serde::{Deserialize, Serialize};

use crate::params_error::AlgoParamError;

/// Supported graph algorithms.
///
/// Each variant maps to a standalone algorithm implementation under
/// `src/engine/graph/algo/`. Used by `PhysicalPlan::GraphAlgo` to
/// identify which algorithm to dispatch.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[msgpack(c_enum)]
pub enum GraphAlgorithm {
    /// PageRank — link analysis (power iteration).
    PageRank,
    /// Weakly Connected Components — union-find.
    Wcc,
    /// Community Detection — label propagation.
    LabelPropagation,
    /// Local Clustering Coefficient — per-node triangle density.
    Lcc,
    /// Single-Source Shortest Path — weighted Dijkstra.
    Sssp,
    /// Betweenness Centrality — Brandes' algorithm.
    Betweenness,
    /// Closeness Centrality — inverse distance sum.
    Closeness,
    /// Harmonic Centrality — inverse distance harmonic mean.
    Harmonic,
    /// Degree Centrality — normalized degree.
    Degree,
    /// Louvain Community Detection — modularity optimization.
    Louvain,
    /// Triangle Counting — global or per-node.
    Triangles,
    /// Graph Diameter / Eccentricity.
    Diameter,
    /// k-Core Decomposition — peeling algorithm.
    KCore,
}

impl GraphAlgorithm {
    /// Human-readable name for progress reporting and result column headers.
    pub fn name(&self) -> &'static str {
        match self {
            Self::PageRank => "pagerank",
            Self::Wcc => "wcc",
            Self::LabelPropagation => "label_propagation",
            Self::Lcc => "lcc",
            Self::Sssp => "sssp",
            Self::Betweenness => "betweenness",
            Self::Closeness => "closeness",
            Self::Harmonic => "harmonic",
            Self::Degree => "degree",
            Self::Louvain => "louvain",
            Self::Triangles => "triangles",
            Self::Diameter => "diameter",
            Self::KCore => "kcore",
        }
    }

    /// Whether this algorithm is iterative (emits progress per iteration).
    pub fn is_iterative(&self) -> bool {
        matches!(
            self,
            Self::PageRank | Self::LabelPropagation | Self::Louvain
        )
    }

    /// Result column schema: `(column_name, column_type)`.
    ///
    /// Used by the Arrow result builder to construct RecordBatches and by
    /// the DDL layer to advertise result columns.
    pub fn result_schema(&self) -> &'static [(&'static str, AlgoColumnType)] {
        use AlgoColumnType::*;
        match self {
            Self::PageRank => &[("node_id", Text), ("rank", Float64)],
            Self::Wcc => &[("node_id", Text), ("component_id", Int64)],
            Self::LabelPropagation => &[("node_id", Text), ("community_id", Int64)],
            Self::Lcc => &[("node_id", Text), ("coefficient", Float64)],
            Self::Sssp => &[("node_id", Text), ("distance", Float64)],
            Self::Betweenness => &[("node_id", Text), ("centrality", Float64)],
            Self::Closeness => &[("node_id", Text), ("centrality", Float64)],
            Self::Harmonic => &[("node_id", Text), ("centrality", Float64)],
            Self::Degree => &[("node_id", Text), ("centrality", Float64)],
            Self::Louvain => &[
                ("node_id", Text),
                ("community_id", Int64),
                ("modularity", Float64),
            ],
            Self::Triangles => &[("node_id", Text), ("triangles", Int64)],
            Self::Diameter => &[("diameter", Int64), ("radius", Int64)],
            Self::KCore => &[("node_id", Text), ("coreness", Int64)],
        }
    }
}

/// Column type for algorithm result schemas.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlgoColumnType {
    Text,
    Float64,
    Int64,
}

/// Generic parameter bag for all graph algorithms.
///
/// [`AlgoParams::validate`] enforces algorithm compatibility and domain bounds
/// at every entry point (SQL DDL, native binary protocol, and dispatch).
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct AlgoParams {
    /// Target collection name.
    pub collection: String,

    /// Optional edge label filter — only edges with this label are traversed.
    pub edge_label: Option<String>,

    /// PageRank damping factor (default: 0.85).
    pub damping: Option<f64>,

    /// Maximum iterations for iterative algorithms (PageRank, LabelProp, Louvain).
    pub max_iterations: Option<usize>,

    /// Convergence tolerance for PageRank (default: 1e-7).
    pub tolerance: Option<f64>,

    /// Source node for SSSP.
    pub source_node: Option<String>,

    /// Sample size for approximate centrality (betweenness, closeness, harmonic).
    /// `None` = exact computation.
    pub sample_size: Option<usize>,

    /// Direction for degree centrality: "in", "out", "both".
    pub direction: Option<String>,

    /// Resolution parameter for Louvain (default: 1.0).
    pub resolution: Option<f64>,

    /// Mode for triangle counting / diameter: "global", "per_node", "exact", "approximate".
    pub mode: Option<String>,

    /// Per-node initial rank seed for Personalized PageRank.
    ///
    /// When `None`, PageRank initializes uniformly (1.0/n per node) — standard behavior.
    /// When `Some(map)`, PPR initializes each node `id` to `map[id]` (normalized to sum=1.0);
    /// nodes missing from the map start at 0.0. Bias toward seed nodes makes them and their
    /// neighbors rank higher.
    #[serde(default)]
    pub personalization_vector: Option<std::collections::HashMap<String, f64>>,
}

/// Hard ceiling for iterative graph algorithms (`ITERATIONS`).
pub const MAX_ITERATIONS_CAP: usize = 1_000;

/// Hard ceiling for sampled centrality algorithms (`SAMPLE`).
pub const MAX_SAMPLE_CAP: usize = 1_000_000;

impl AlgoParams {
    /// Validate every supplied parameter against `algorithm`.
    ///
    /// Every graph algorithm entry point (SQL DDL and native binary protocol)
    /// calls this single validator so invalid values and cross-algorithm
    /// options are refused consistently instead of silently clamped or dropped.
    pub fn validate(&self, algorithm: GraphAlgorithm) -> Result<(), AlgoParamError> {
        if let Some(d) = self.damping {
            if algorithm != GraphAlgorithm::PageRank {
                return Err(AlgoParamError::NotSupported {
                    param: "DAMPING",
                    supported: "PAGERANK",
                });
            }
            if !d.is_finite() || d <= 0.0 || d >= 1.0 {
                return Err(AlgoParamError::DampingOutOfRange { got: d });
            }
        }
        if let Some(t) = self.tolerance {
            if algorithm != GraphAlgorithm::PageRank {
                return Err(AlgoParamError::NotSupported {
                    param: "TOLERANCE",
                    supported: "PAGERANK",
                });
            }
            if !t.is_finite() || t <= 0.0 {
                return Err(AlgoParamError::NotPositive {
                    param: "TOLERANCE",
                    got: t,
                });
            }
        }
        if let Some(r) = self.resolution {
            if algorithm != GraphAlgorithm::Louvain {
                return Err(AlgoParamError::NotSupported {
                    param: "RESOLUTION",
                    supported: "LOUVAIN",
                });
            }
            if !r.is_finite() || r <= 0.0 {
                return Err(AlgoParamError::NotPositive {
                    param: "RESOLUTION",
                    got: r,
                });
            }
        }
        if let Some(iters) = self.max_iterations {
            if !algorithm.is_iterative() {
                return Err(AlgoParamError::NotSupported {
                    param: "ITERATIONS",
                    supported: "PAGERANK, LABEL_PROPAGATION and LOUVAIN",
                });
            }
            if iters == 0 {
                return Err(AlgoParamError::Zero {
                    param: "ITERATIONS",
                });
            }
            if iters > MAX_ITERATIONS_CAP {
                return Err(AlgoParamError::AboveCap {
                    param: "ITERATIONS",
                    got: iters,
                    max: MAX_ITERATIONS_CAP,
                });
            }
        }
        if let Some(sample) = self.sample_size {
            if !matches!(
                algorithm,
                GraphAlgorithm::Betweenness | GraphAlgorithm::Closeness | GraphAlgorithm::Harmonic
            ) {
                return Err(AlgoParamError::NotSupported {
                    param: "SAMPLE",
                    supported: "BETWEENNESS, CLOSENESS and HARMONIC",
                });
            }
            if sample == 0 {
                return Err(AlgoParamError::Zero { param: "SAMPLE" });
            }
            if sample > MAX_SAMPLE_CAP {
                return Err(AlgoParamError::AboveCap {
                    param: "SAMPLE",
                    got: sample,
                    max: MAX_SAMPLE_CAP,
                });
            }
        }
        if let Some(raw) = self.direction.as_deref() {
            if algorithm != GraphAlgorithm::Degree {
                return Err(AlgoParamError::NotSupported {
                    param: "DIRECTION",
                    supported: "DEGREE",
                });
            }
            if !(raw.eq_ignore_ascii_case("IN")
                || raw.eq_ignore_ascii_case("OUT")
                || raw.eq_ignore_ascii_case("BOTH"))
            {
                return Err(AlgoParamError::UnknownWord {
                    param: "DEGREE DIRECTION",
                    got: raw.to_owned(),
                    expected: "IN, OUT or BOTH",
                });
            }
        }
        if let Some(raw) = self.mode.as_deref() {
            match algorithm {
                GraphAlgorithm::Triangles => {
                    if !(raw.eq_ignore_ascii_case("PER_NODE") || raw.eq_ignore_ascii_case("GLOBAL"))
                    {
                        return Err(AlgoParamError::UnknownWord {
                            param: "TRIANGLES MODE",
                            got: raw.to_owned(),
                            expected: "PER_NODE or GLOBAL",
                        });
                    }
                }
                GraphAlgorithm::Diameter => {
                    if !(raw.eq_ignore_ascii_case("APPROXIMATE")
                        || raw.eq_ignore_ascii_case("EXACT"))
                    {
                        return Err(AlgoParamError::UnknownWord {
                            param: "DIAMETER MODE",
                            got: raw.to_owned(),
                            expected: "APPROXIMATE or EXACT",
                        });
                    }
                }
                _ => {
                    return Err(AlgoParamError::NotSupported {
                        param: "MODE",
                        supported: "TRIANGLES and DIAMETER",
                    });
                }
            }
        }
        if self.source_node.is_some() && algorithm != GraphAlgorithm::Sssp {
            return Err(AlgoParamError::NotSupported {
                param: "FROM/SOURCE",
                supported: "SSSP",
            });
        }
        if self.source_node.is_none() && algorithm == GraphAlgorithm::Sssp {
            return Err(AlgoParamError::MissingSourceNode);
        }
        if let Some(seeds) = self.personalization_vector.as_ref() {
            if algorithm != GraphAlgorithm::PageRank {
                return Err(AlgoParamError::NotSupported {
                    param: "PERSONALIZATION",
                    supported: "PAGERANK",
                });
            }
            let mut sum = 0.0f64;
            for (node, &weight) in seeds {
                if !weight.is_finite() || weight < 0.0 {
                    return Err(AlgoParamError::InvalidSeedWeight {
                        node: node.clone(),
                        weight,
                    });
                }
                sum += weight;
            }
            if !sum.is_finite() {
                return Err(AlgoParamError::SeedSumNotFinite);
            }
        }
        Ok(())
    }

    /// PageRank damping factor, validated to (0.0, 1.0).
    pub fn damping_factor(&self) -> f64 {
        match self.damping {
            Some(d) if d.is_finite() && d > 0.0 && d < 1.0 => d,
            _ => 0.85,
        }
    }

    /// Max iterations with sensible default per algorithm.
    ///
    /// Defence-in-depth: [`AlgoParams::validate`] enforces `1..=MAX_ITERATIONS_CAP`
    /// at every entry point, and the engine boundary enforces the same ceiling.
    pub fn iterations(&self, default: usize) -> usize {
        self.max_iterations
            .unwrap_or(default)
            .clamp(1, MAX_ITERATIONS_CAP)
    }

    /// Convergence tolerance, validated to positive finite.
    pub fn convergence_tolerance(&self) -> f64 {
        match self.tolerance {
            Some(t) if t.is_finite() && t > 0.0 => t,
            _ => 1e-7,
        }
    }

    /// Louvain resolution parameter, validated to positive finite.
    pub fn louvain_resolution(&self) -> f64 {
        match self.resolution {
            Some(r) if r.is_finite() && r > 0.0 => r,
            _ => 1.0,
        }
    }

    /// Personalization vector for Personalized PageRank.
    ///
    /// Returns `None` for standard uniform-init PageRank, or `Some(map)` where
    /// map keys are node ids and values are unnormalized seed weights.
    pub fn personalization_vector(&self) -> Option<&std::collections::HashMap<String, f64>> {
        self.personalization_vector.as_ref()
    }
}

#[cfg(test)]
#[path = "params_tests.rs"]
mod tests;
