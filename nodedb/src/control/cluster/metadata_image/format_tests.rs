use super::*;

#[test]
fn an_image_round_trips() {
    let routing = nodedb_cluster::RoutingTable::uniform(2, &[1, 2], 2);
    let image = MetadataImage {
        applied_index: 42,
        applied_term: 3,
        cluster_epoch: 5,
        routing: encode_routing(&routing).unwrap(),
        tables: vec![("users".into(), vec![(vec![1], vec![2, 3])])],
        consumer_offsets: vec![("v2:0:1".into(), vec![9; 16])],
        trusted_cas: vec![vec![7; 8]],
    };
    let decoded = decode_metadata_image(&encode_metadata_image(&image).unwrap()).unwrap();
    assert_eq!(decoded, image);
    assert_eq!(
        decoded.routing_table().unwrap().num_groups(),
        routing.num_groups()
    );
}
