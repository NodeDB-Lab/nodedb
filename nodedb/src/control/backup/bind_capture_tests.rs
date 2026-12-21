use super::*;

fn bind(collection: &str, pk: &str, surrogate: u32) -> SurrogateBindEntry {
    SurrogateBindEntry {
        database_id: 0,
        tenant_id: 1,
        collection: collection.into(),
        pk: pk.as_bytes().to_vec(),
        surrogate,
    }
}

#[test]
fn a_bind_two_sources_return_is_kept_once() {
    let home = CollectionKey::from_bare(DatabaseId::DEFAULT, "g")
        .vshard()
        .as_u32();
    let owner: HashSet<u32> = [home].into_iter().collect();
    let other: HashSet<u32> = [(home + 1) % 1024].into_iter().collect();
    let merged = merge_binds(vec![
        (other.clone(), vec![bind("g", "a", 9), bind("g", "b", 5)]),
        (owner, vec![bind("g", "a", 7)]),
    ]);
    assert_eq!(merged, vec![bind("g", "a", 7), bind("g", "b", 5)]);
}

#[test]
fn binds_round_trip_the_wire() {
    let binds = vec![bind("g", "a", 7)];
    let bytes = encode_binds(binds.clone()).expect("encode");
    assert_eq!(decode_binds(&bytes, 2).expect("decode"), binds);
}
