use std::collections::HashMap;
use std::path::PathBuf;

use crate::data::executor::handlers::accum::GroupState;
use nodedb_physical::physical_plan::AggregateSpec;
use nodedb_types::Value;

use super::GroupBySpiller;

/// A spec over `field`. `approx_percentile` gets the median.
fn make_spec(func: &str, field: &str) -> AggregateSpec {
    let param = (func == "approx_percentile")
        .then_some(nodedb_physical::physical_plan::AggregateParam::Percentile { fraction: 0.5 });
    AggregateSpec {
        function: func.to_string(),
        field: field.to_string(),
        alias: format!("{func}({field})"),
        user_alias: None,
        expr: None,
        param,
    }
}

fn make_doc_i64(field: &str, value: i64) -> Vec<u8> {
    let mut map = std::collections::HashMap::new();
    map.insert(field.to_string(), Value::Integer(value));
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode doc")
}

fn temp_spill_dir(suffix: &str) -> PathBuf {
    let mut p = std::env::temp_dir();
    p.push(format!(
        "nodedb_groupby_spill_test_{suffix}_{}",
        std::process::id()
    ));
    p
}

fn reference_agg(
    specs: &[AggregateSpec],
    groups: &[(String, Vec<u8>)],
) -> HashMap<String, Vec<Value>> {
    let mut map: HashMap<String, GroupState> = HashMap::new();
    for (key, doc) in groups {
        map.entry(key.clone())
            .or_insert_with(|| GroupState::new(specs).expect("group state"))
            .feed(specs, doc, &nodedb_crs::CrsContext::builtin_only())
            .unwrap();
    }
    map.into_iter()
        .map(|(k, s)| {
            (
                k,
                s.finalize(specs)
                    .expect("finalize")
                    .into_iter()
                    .map(|(_, v)| v)
                    .collect(),
            )
        })
        .collect()
}

fn finalize_to_values(
    result: HashMap<String, GroupState>,
    specs: &[AggregateSpec],
) -> HashMap<String, Vec<Value>> {
    result
        .into_iter()
        .map(|(k, s)| {
            (
                k,
                s.finalize(specs)
                    .expect("finalize")
                    .into_iter()
                    .map(|(_, v)| v)
                    .collect(),
            )
        })
        .collect()
}

#[test]
fn every_charged_increment_stays_reserved_for_the_run() {
    // Holding one token covers only the newest increment. The rest of the
    // map stays allocated while every budget layer reads it as released,
    // so a long run charges the governor for a fraction of what it holds.
    use std::sync::Arc;

    use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor, ScopedMemory};
    use nodedb_types::{DatabaseId, TenantId};

    // Per engine. The ceiling covers every engine at that limit, which is
    // what the governor's own config check demands.
    const AMPLE: usize = 64 * 1024 * 1024;

    let governor = Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: AMPLE * EngineId::ALL.len(),
            engine_limits: EngineLimits::uniform(AMPLE),
        })
        .expect("governor"),
    );
    let memory = ScopedMemory::new(
        Arc::clone(&governor),
        DatabaseId::new(1),
        TenantId::new(1),
        EngineId::Query,
    );

    let specs = vec![make_spec("count", "*")];
    let doc = make_doc_i64("v", 1);
    // A cap this high keeps the run in memory, so only the charge path
    // can release bytes.
    let mut spiller = GroupBySpiller::new(
        temp_spill_dir("charge_accumulates"),
        1_000_000,
        Some(memory),
    )
    .expect("spiller");

    // Distinct keys grow the map every feed. Two charges land, at feed
    // 10 000 and feed 20 000.
    for i in 0..20_000u32 {
        spiller
            .feed(
                format!("k{i}"),
                &specs,
                &doc,
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .expect("feed");
    }

    assert_eq!(
        spiller.reservations.len(),
        2,
        "each charge must add a token instead of replacing the last one"
    );
    assert_eq!(
        governor.budget(EngineId::Query).allocated(),
        spiller.reserved_bytes,
        "the governor must hold every charged byte the map still owns"
    );
    assert!(
        spiller.reserved_bytes >= spiller.bytes_estimate / 2,
        "charges must track the map's footprint, not a fixed slice of it"
    );
}

#[test]
fn roundtrip_no_spill() {
    let specs = vec![make_spec("count", "*"), make_spec("sum", "v")];
    let spill_dir = temp_spill_dir("no_spill");

    let groups: Vec<(String, Vec<u8>)> = (0..50)
        .map(|i| {
            let key = format!("g{}", i % 5);
            let doc = make_doc_i64("v", i);
            (key, doc)
        })
        .collect();

    let mut spiller = GroupBySpiller::new(spill_dir, 1000, None).unwrap();
    for (key, doc) in &groups {
        spiller
            .feed(
                key.clone(),
                &specs,
                doc,
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();
    }
    assert_eq!(spiller.spilled_runs(), 0, "no spill expected");

    let result = spiller.finalize().unwrap();
    let got = finalize_to_values(result, &specs);
    let expected = reference_agg(&specs, &groups);
    assert_eq!(got.len(), expected.len());
    for (k, ev) in &expected {
        let gv = got.get(k).expect("key missing");
        assert_eq!(gv[0], ev[0], "count mismatch for key {k}");
    }
}

#[test]
fn single_spill_run() {
    let specs = vec![make_spec("count", "*")];
    let spill_dir = temp_spill_dir("single_spill");

    // cap=5, insert 6 unique keys → exactly one spill run.
    let groups: Vec<(String, Vec<u8>)> = (0..6)
        .map(|i| (format!("g{i}"), make_doc_i64("v", i)))
        .collect();

    let mut spiller = GroupBySpiller::new(spill_dir, 5, None).unwrap();
    for (key, doc) in &groups {
        spiller
            .feed(
                key.clone(),
                &specs,
                doc,
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();
    }
    assert!(
        spiller.spilled_runs() >= 1,
        "expected at least one spill run"
    );

    let result = spiller.finalize().unwrap();
    assert_eq!(
        result.len(),
        6,
        "all 6 unique groups must survive spill+merge"
    );
}

#[test]
fn many_spill_runs() {
    let specs = vec![make_spec("count", "*")];
    let spill_dir = temp_spill_dir("many_spill");

    // cap=10, 50 unique keys → ~5 spill runs.
    let groups: Vec<(String, Vec<u8>)> = (0..50)
        .map(|i| (format!("g{i}"), make_doc_i64("v", i)))
        .collect();

    let mut spiller = GroupBySpiller::new(spill_dir, 10, None).unwrap();
    for (key, doc) in &groups {
        spiller
            .feed(
                key.clone(),
                &specs,
                doc,
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();
    }
    assert!(spiller.spilled_runs() >= 4, "expected multiple spill runs");

    let result = spiller.finalize().unwrap();
    assert_eq!(result.len(), 50, "all 50 groups must be present");
}

#[test]
fn spill_preserves_counts() {
    let specs = vec![make_spec("count", "*")];
    let spill_dir = temp_spill_dir("count_preserve");

    // 3 groups, each receiving 10 docs, but cap=2 forces spills.
    let groups: Vec<(String, Vec<u8>)> = (0..30)
        .map(|i| (format!("g{}", i % 3), make_doc_i64("v", i)))
        .collect();

    let reference = reference_agg(&specs, &groups);

    let mut spiller = GroupBySpiller::new(spill_dir, 2, None).unwrap();
    for (key, doc) in &groups {
        spiller
            .feed(
                key.clone(),
                &specs,
                doc,
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();
    }
    let result = spiller.finalize().unwrap();
    let got = finalize_to_values(result, &specs);

    for (k, ev) in &reference {
        let gv = got.get(k).expect("key missing");
        assert_eq!(gv[0], ev[0], "count mismatch for key {k}");
    }
}

#[test]
fn merge_correctness_count() {
    let specs = vec![make_spec("count", "*")];
    let spill_dir = temp_spill_dir("corr_count");

    let groups: Vec<(String, Vec<u8>)> = (0..20)
        .map(|i| (format!("g{}", i % 4), make_doc_i64("v", i)))
        .collect();

    let reference = reference_agg(&specs, &groups);

    let mut spiller = GroupBySpiller::new(spill_dir, 2, None).unwrap();
    for (key, doc) in &groups {
        spiller
            .feed(
                key.clone(),
                &specs,
                doc,
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();
    }
    let result = spiller.finalize().unwrap();
    let got = finalize_to_values(result, &specs);

    assert_eq!(got, reference);
}

#[test]
fn merge_correctness_sum_avg() {
    let specs = vec![make_spec("sum", "v"), make_spec("avg", "v")];
    let spill_dir = temp_spill_dir("corr_sumavg");

    let groups: Vec<(String, Vec<u8>)> = (0..24)
        .map(|i| (format!("g{}", i % 4), make_doc_i64("v", i)))
        .collect();

    let reference = reference_agg(&specs, &groups);

    let mut spiller = GroupBySpiller::new(spill_dir, 2, None).unwrap();
    for (key, doc) in &groups {
        spiller
            .feed(
                key.clone(),
                &specs,
                doc,
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();
    }
    let result = spiller.finalize().unwrap();
    let got = finalize_to_values(result, &specs);

    for (k, ev) in &reference {
        let gv = got.get(k).expect("key missing");
        for (i, (e, g)) in ev.iter().zip(gv.iter()).enumerate() {
            match (e, g) {
                (Value::Float(ef), Value::Float(gf)) => {
                    assert!(
                        (ef - gf).abs() < 1e-6,
                        "agg[{i}] mismatch for key {k}: expected {ef}, got {gf}"
                    );
                }
                _ => assert_eq!(e, g, "agg[{i}] mismatch for key {k}"),
            }
        }
    }
}

#[test]
fn merge_correctness_min_max() {
    let specs = vec![make_spec("min", "v"), make_spec("max", "v")];
    let spill_dir = temp_spill_dir("corr_minmax");

    let groups: Vec<(String, Vec<u8>)> = (0..20)
        .map(|i| (format!("g{}", i % 4), make_doc_i64("v", i)))
        .collect();

    let reference = reference_agg(&specs, &groups);

    let mut spiller = GroupBySpiller::new(spill_dir, 2, None).unwrap();
    for (key, doc) in &groups {
        spiller
            .feed(
                key.clone(),
                &specs,
                doc,
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();
    }
    let result = spiller.finalize().unwrap();
    let got = finalize_to_values(result, &specs);

    assert_eq!(got, reference);
}

#[test]
fn merge_correctness_welford_variance() {
    let specs = vec![make_spec("variance", "v")];
    let spill_dir = temp_spill_dir("corr_welford");

    let groups: Vec<(String, Vec<u8>)> = (1..=20i64)
        .map(|i| ("all".to_string(), make_doc_i64("v", i)))
        .collect();

    let reference = reference_agg(&specs, &groups);

    let mut spiller = GroupBySpiller::new(spill_dir, 2, None).unwrap();
    for (key, doc) in &groups {
        spiller
            .feed(
                key.clone(),
                &specs,
                doc,
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();
    }
    let result = spiller.finalize().unwrap();
    let got = finalize_to_values(result, &specs);

    let Value::Float(ev) = reference["all"][0] else {
        panic!("expected float");
    };
    let Value::Float(gv) = got["all"][0] else {
        panic!("expected float");
    };
    let rel = (ev - gv).abs() / ev.abs().max(1e-12);
    assert!(rel < 1e-6, "Welford variance: expected {ev}, got {gv}");
}

#[test]
fn merge_correctness_hll() {
    let specs = vec![make_spec("approx_count_distinct", "v")];
    let spill_dir = temp_spill_dir("corr_hll");

    let groups: Vec<(String, Vec<u8>)> = (0..200i64)
        .map(|i| ("g".to_string(), make_doc_i64("v", i)))
        .collect();

    let mut spiller = GroupBySpiller::new(spill_dir, 5, None).unwrap();
    for (key, doc) in &groups {
        spiller
            .feed(
                key.clone(),
                &specs,
                doc,
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();
    }
    let result = spiller.finalize().unwrap();
    let got = finalize_to_values(result, &specs);

    let Value::Integer(count) = got["g"][0] else {
        panic!("expected integer");
    };
    // HLL is approximate; within 10% of 200.
    assert!(
        (180..=220).contains(&count),
        "HLL approx count: got {count}, expected ~200"
    );
}

#[test]
fn merge_correctness_tdigest() {
    let specs = vec![make_spec("approx_percentile", "v")];
    let spill_dir = temp_spill_dir("corr_tdigest");

    let groups: Vec<(String, Vec<u8>)> = (0..200i64)
        .map(|i| ("g".to_string(), make_doc_i64("v", i)))
        .collect();

    let mut spiller = GroupBySpiller::new(spill_dir, 5, None).unwrap();
    for (key, doc) in &groups {
        spiller
            .feed(
                key.clone(),
                &specs,
                doc,
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();
    }
    let result = spiller.finalize().unwrap();
    let got = finalize_to_values(result, &specs);

    let Value::Float(p50) = got["g"][0] else {
        panic!("expected float");
    };
    assert!((80.0..120.0).contains(&p50), "TDigest p50: got {p50}");
}

/// A group spilled in an early run and reopened in a later one keeps the
/// representative of its first row.
#[test]
fn representative_is_the_first_row_across_spills() {
    let specs = vec![make_spec("count", "*")];
    let doc = make_doc_i64("v", 1);
    let crs = nodedb_crs::CrsContext::builtin_only();
    let mut spiller = GroupBySpiller::new(temp_spill_dir("representative"), 1, None).unwrap();
    let decimal = Value::Decimal("5.00".parse().unwrap());
    spiller
        .feed_keyed("[5]".into(), vec![decimal.clone()], &specs, &doc, &crs)
        .unwrap();
    // A second key forces the first group out to a spill run.
    spiller
        .feed_keyed("[6]".into(), vec![Value::Integer(6)], &specs, &doc, &crs)
        .unwrap();
    spiller
        .feed_keyed("[5]".into(), vec![Value::Integer(5)], &specs, &doc, &crs)
        .unwrap();
    let groups = spiller.finalize().unwrap();
    assert_eq!(groups["[5]"].key_values(), Some(&[decimal][..]));
}
