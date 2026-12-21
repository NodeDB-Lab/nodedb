use super::*;

#[test]
fn deterministic_with_same_seed() {
    let mut rng1 = SeedableRng::from_seed_str("player-123:pull-456");
    let mut rng2 = SeedableRng::from_seed_str("player-123:pull-456");

    let seq1: Vec<u64> = (0..10).map(|_| rng1.gen_range(1000)).collect();
    let seq2: Vec<u64> = (0..10).map(|_| rng2.gen_range(1000)).collect();

    assert_eq!(seq1, seq2);
}

#[test]
fn different_seeds_different_results() {
    let mut rng1 = SeedableRng::from_seed_str("seed-A");
    let mut rng2 = SeedableRng::from_seed_str("seed-B");

    let val1 = rng1.gen_range(1_000_000);
    let val2 = rng2.gen_range(1_000_000);

    assert_ne!(val1, val2);
}

#[test]
fn entropy_rng_produces_values() {
    let mut rng = SeedableRng::from_entropy();
    let val = rng.gen_range(1000);
    assert!(val < 1000);
}

#[test]
fn gen_f64_in_range() {
    let mut rng = SeedableRng::from_seed_str("test");
    for _ in 0..100 {
        let v = rng.gen_f64();
        assert!((0.0..1.0).contains(&v));
    }
}
