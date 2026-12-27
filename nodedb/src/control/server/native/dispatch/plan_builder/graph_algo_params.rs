// SPDX-License-Identifier: BUSL-1.1

//! Parsing and validation of native `GraphAlgo` `algo_params` JSON objects.

use crate::engine::graph::algo::params::AlgoParams;

const KNOWN_ALGO_PARAM_KEYS: &[&str] = &[
    "damping",
    "tolerance",
    "resolution",
    "sample_size",
    "max_iterations",
    "iterations",
    "mode",
    "edge_label",
    "direction",
    "source_node",
    "personalization_vector",
];

/// Apply every key in the native `algo_params` JSON object onto `params`,
/// refusing unknown keys, malformed types, and duplicate top-level overrides
/// with `BadRequest` so no parameter is silently dropped.
pub(super) fn apply_algo_params(
    params: &mut AlgoParams,
    algo_params: Option<&serde_json::Value>,
) -> crate::Result<()> {
    let Some(val) = algo_params.filter(|v| !v.is_null()) else {
        return Ok(());
    };
    let bad = |detail: String| crate::Error::BadRequest { detail };
    let obj = val
        .as_object()
        .ok_or_else(|| bad("algo_params must be a JSON object".into()))?;
    let f64_of = |k: &str, v: &serde_json::Value| {
        v.as_f64()
            .ok_or_else(|| bad(format!("algo_params.{k} must be a number")))
    };
    let usize_of = |k: &str, v: &serde_json::Value| {
        v.as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| bad(format!("algo_params.{k} must be a non-negative integer")))
    };
    let str_of = |k: &str, v: &serde_json::Value| {
        v.as_str()
            .map(str::to_string)
            .ok_or_else(|| bad(format!("algo_params.{k} must be a string")))
    };
    for (key, v) in obj {
        if !KNOWN_ALGO_PARAM_KEYS.contains(&key.as_str()) {
            return Err(bad(format!("unknown algo_params key: '{key}'")));
        }
        if v.is_null() {
            continue;
        }
        match key.as_str() {
            "damping" => params.damping = Some(f64_of(key, v)?),
            "tolerance" => params.tolerance = Some(f64_of(key, v)?),
            "resolution" => params.resolution = Some(f64_of(key, v)?),
            "sample_size" => params.sample_size = Some(usize_of(key, v)?),
            "max_iterations" | "iterations" => {
                if params.max_iterations.is_some() {
                    return Err(bad(format!("duplicate iteration parameter '{key}'")));
                }
                params.max_iterations = Some(usize_of(key, v)?);
            }
            "mode" => params.mode = Some(str_of(key, v)?),
            "edge_label" => params.edge_label = Some(str_of(key, v)?),
            "direction" => {
                if params.direction.is_some() {
                    return Err(bad("duplicate 'direction' parameter".into()));
                }
                params.direction = Some(str_of(key, v)?);
            }
            "source_node" => {
                if params.source_node.is_some() {
                    return Err(bad("duplicate 'source_node' parameter".into()));
                }
                params.source_node = Some(str_of(key, v)?);
            }
            "personalization_vector" => {
                let map_obj = v.as_object().ok_or_else(|| {
                    bad("personalization_vector must be a JSON object of node_id → weight".into())
                })?;
                let mut map = std::collections::HashMap::with_capacity(map_obj.len());
                for (node, w) in map_obj {
                    let w = w.as_f64().ok_or_else(|| {
                        bad(format!(
                            "personalization_vector weight for '{node}' must be a number"
                        ))
                    })?;
                    map.insert(node.clone(), w);
                }
                params.personalization_vector = Some(map);
            }
            _ => unreachable!(),
        }
    }
    Ok(())
}
