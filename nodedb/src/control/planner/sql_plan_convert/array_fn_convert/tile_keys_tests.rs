use super::*;
use nodedb_array::schema::{ArraySchemaBuilder, AttrSpec, AttrType, DimType};
use nodedb_array::types::domain::Domain;

/// Every cell a slice can match, or a later write can land in its box,
/// routes to a shard the slice fans out to.
#[test]
fn the_fan_out_covers_the_shard_of_every_cell_in_the_box() {
    use nodedb_array::types::coord::value::CoordValue;
    let schema = ArraySchemaBuilder::new("grid")
        .dim(DimSpec::new(
            "chr".to_string(),
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(9)),
        ))
        .dim(DimSpec::new(
            "pos".to_string(),
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(99)),
        ))
        .attr(AttrSpec::new("qual".to_string(), AttrType::Float64, true))
        .tile_extents(vec![1, 100])
        .build()
        .expect("schema build");
    let box_ranges = vec![
        Some(DimRange::new(DomainBound::Int64(0), DomainBound::Int64(2))),
        Some(DimRange::new(DomainBound::Int64(0), DomainBound::Int64(99))),
    ];
    let keys = compute_slice_tile_keys(&schema, &box_ranges, 8);
    assert!(!keys.is_empty(), "a three-tile slice fans out by tile");
    let fanned = nodedb_cluster::distributed_array::array_vshards_for_slice(&keys, 8, 1024)
        .expect("fan-out");
    let mut owners = std::collections::BTreeSet::new();
    for chr in 0..=2 {
        for pos in [0, 10, 20, 50, 99] {
            let coord = [CoordValue::Int64(chr), CoordValue::Int64(pos)];
            let key = nodedb_array::tile::cell_tile_prefix(&schema, &coord).expect("route");
            let owner =
                nodedb_cluster::distributed_array::array_vshard_for_tile(key, 8).expect("owner");
            assert!(
                fanned.contains(&owner),
                "cell ({chr}, {pos}) routes to vShard {owner}, outside the fan-out {fanned:?}"
            );
            owners.insert(owner);
        }
    }
    assert!(owners.len() > 1, "the slice's tiles spread over shards");
}

#[test]
fn a_slice_of_more_tiles_than_the_cap_fans_out_to_every_shard() {
    let narrow = ArraySchemaBuilder::new("test_arr")
        .dim(DimSpec::new(
            "x".to_string(),
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(100)),
        ))
        .attr(AttrSpec::new("val".to_string(), AttrType::Float64, true))
        .tile_extents(vec![10])
        .build()
        .expect("schema build");
    let wide = ArraySchemaBuilder::new("wide")
        .dim(DimSpec::new(
            "x".to_string(),
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(1_000_000)),
        ))
        .attr(AttrSpec::new("val".to_string(), AttrType::Float64, true))
        .tile_extents(vec![1])
        .build()
        .expect("schema build");
    assert!(compute_slice_tile_keys(&wide, &[None], 8).is_empty());
    assert!(!compute_slice_tile_keys(&narrow, &[None], 8).is_empty());
}
