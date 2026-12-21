use super::*;

#[test]
fn bound_renders_storage_key_and_headless_renders_sentinel() {
    let bound = HybridFusionKey::for_surrogate(Surrogate::new(42));
    assert_eq!(bound.to_string(), "0000002a");
    assert_eq!(
        bound.storage_key(),
        Some(StorageKey::for_surrogate(Surrogate::new(42)))
    );

    let headless = HybridFusionKey::Headless(7);
    assert_eq!(headless.to_string(), "__local_7");
    assert_eq!(headless.storage_key(), None);
}

#[test]
fn headless_never_equals_a_bound_key_with_the_same_number() {
    assert_ne!(
        HybridFusionKey::Headless(7),
        HybridFusionKey::for_surrogate(Surrogate::new(7))
    );
}

#[test]
fn wire_round_trips_bound_and_headless() {
    for key in [
        HybridFusionKey::for_surrogate(Surrogate::new(42)),
        HybridFusionKey::Headless(7),
    ] {
        let bytes = zerompk::to_msgpack_vec(&key).expect("encode");
        let decoded: HybridFusionKey = zerompk::from_msgpack(&bytes).expect("decode");
        assert_eq!(decoded, key);
    }
}
