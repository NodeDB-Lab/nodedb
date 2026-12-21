use super::*;

#[test]
fn pagerank_result_to_record_batch() {
    let mut batch = AlgoResultBatch::new(GraphAlgorithm::PageRank);
    batch.push_node_f64("alice".into(), 0.42);
    batch.push_node_f64("bob".into(), 0.31);
    batch.push_node_f64("carol".into(), 0.27);

    assert_eq!(batch.len(), 3);

    let rb = batch.to_record_batch().unwrap();
    assert_eq!(rb.num_rows(), 3);
    assert_eq!(rb.num_columns(), 2);
    assert_eq!(rb.schema().field(0).name(), "node_id");
    assert_eq!(rb.schema().field(1).name(), "rank");
}

#[test]
fn wcc_result_to_record_batch() {
    let mut batch = AlgoResultBatch::new(GraphAlgorithm::Wcc);
    batch.push_node_i64("n1".into(), 0);
    batch.push_node_i64("n2".into(), 0);
    batch.push_node_i64("n3".into(), 1);

    let rb = batch.to_record_batch().unwrap();
    assert_eq!(rb.num_rows(), 3);
    assert_eq!(rb.schema().field(1).name(), "component_id");
}

#[test]
fn louvain_result_three_columns() {
    let mut batch = AlgoResultBatch::new(GraphAlgorithm::Louvain);
    batch.push_louvain("alice".into(), 1, 0.45);
    batch.push_louvain("bob".into(), 2, 0.45);

    let rb = batch.to_record_batch().unwrap();
    assert_eq!(rb.num_columns(), 3);
    assert_eq!(rb.schema().field(0).name(), "node_id");
    assert_eq!(rb.schema().field(1).name(), "community_id");
    assert_eq!(rb.schema().field(2).name(), "modularity");
}

#[test]
fn diameter_result() {
    let mut batch = AlgoResultBatch::new(GraphAlgorithm::Diameter);
    batch.push_diameter(7, 4);

    let rb = batch.to_record_batch().unwrap();
    assert_eq!(rb.num_rows(), 1);
    assert_eq!(rb.num_columns(), 2);
}

#[test]
fn empty_result() {
    let batch = AlgoResultBatch::new(GraphAlgorithm::PageRank);
    assert!(batch.is_empty());
    let rb = batch.to_record_batch().unwrap();
    assert_eq!(rb.num_rows(), 0);
}

#[test]
fn result_to_json() {
    let mut batch = AlgoResultBatch::new(GraphAlgorithm::PageRank);
    batch.push_node_f64("alice".into(), 0.5);
    batch.push_node_f64("bob".into(), 0.3);

    let json_bytes = batch.to_json().unwrap();
    let parsed: Vec<serde_json::Value> = serde_json::from_slice(&json_bytes).unwrap();
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed[0]["node_id"], "alice");
    assert_eq!(parsed[0]["rank"], 0.5);
}

#[test]
fn kcore_result_to_json() {
    let mut batch = AlgoResultBatch::new(GraphAlgorithm::KCore);
    batch.push_node_i64("hub".into(), 5);

    let json_bytes = batch.to_json().unwrap();
    let parsed: Vec<serde_json::Value> = serde_json::from_slice(&json_bytes).unwrap();
    assert_eq!(parsed[0]["coreness"], 5);
}
