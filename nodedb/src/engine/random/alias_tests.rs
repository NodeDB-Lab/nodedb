use super::*;

#[test]
fn uniform_distribution() {
    let weights = vec![1.0, 1.0, 1.0, 1.0];
    let table = AliasTable::new(&weights).unwrap();
    assert_eq!(table.len(), 4);

    let mut rng = SeedableRng::from_seed_str("uniform-test");
    let mut counts = [0u32; 4];
    let n = 10_000;
    for _ in 0..n {
        counts[table.sample(&mut rng)] += 1;
    }

    // Each should be roughly 2500 ± 300.
    for (i, &c) in counts.iter().enumerate() {
        assert!(
            c > 2000 && c < 3000,
            "item {i} sampled {c} times, expected ~2500"
        );
    }
}

#[test]
fn skewed_distribution() {
    // Item 0 has 90% weight, item 1 has 10%.
    let weights = vec![9.0, 1.0];
    let table = AliasTable::new(&weights).unwrap();

    let mut rng = SeedableRng::from_seed_str("skewed-test");
    let mut counts = [0u32; 2];
    let n = 10_000;
    for _ in 0..n {
        counts[table.sample(&mut rng)] += 1;
    }

    // Item 0 should be ~9000, item 1 ~1000.
    assert!(counts[0] > 8000, "item 0: {}", counts[0]);
    assert!(counts[1] > 500, "item 1: {}", counts[1]);
}

#[test]
fn zero_weight_never_selected() {
    let weights = vec![0.0, 1.0, 0.0, 1.0];
    let table = AliasTable::new(&weights).unwrap();

    let mut rng = SeedableRng::from_seed_str("zero-test");
    for _ in 0..1000 {
        let idx = table.sample(&mut rng);
        assert!(idx == 1 || idx == 3, "got zero-weight index {idx}");
    }
}

#[test]
fn all_zero_returns_none() {
    assert!(AliasTable::new(&[0.0, 0.0]).is_none());
    assert!(AliasTable::new(&[]).is_none());
}

#[test]
fn without_replacement() {
    let weights = vec![1.0, 1.0, 1.0, 1.0, 1.0];
    let table = AliasTable::new(&weights).unwrap();
    let mut rng = SeedableRng::from_seed_str("no-replace");

    let selected = table.sample_without_replacement(&mut rng, 3);
    assert_eq!(selected.len(), 3);

    // No duplicates.
    let set: std::collections::HashSet<usize> = selected.iter().copied().collect();
    assert_eq!(set.len(), 3);
}

#[test]
fn without_replacement_all() {
    let weights = vec![1.0, 1.0, 1.0];
    let table = AliasTable::new(&weights).unwrap();
    let mut rng = SeedableRng::from_seed_str("all");

    let selected = table.sample_without_replacement(&mut rng, 10); // More than n.
    assert_eq!(selected.len(), 3);
}

#[test]
fn with_replacement_allows_duplicates() {
    let weights = vec![1.0]; // Only one item.
    let table = AliasTable::new(&weights).unwrap();
    let mut rng = SeedableRng::from_seed_str("replace");

    let selected = table.sample_with_replacement(&mut rng, 5);
    assert_eq!(selected.len(), 5);
    assert!(selected.iter().all(|&i| i == 0));
}

#[test]
fn deterministic_with_seed() {
    let weights = vec![1.0, 2.0, 3.0, 4.0];
    let table = AliasTable::new(&weights).unwrap();

    let mut rng1 = SeedableRng::from_seed_str("deterministic");
    let mut rng2 = SeedableRng::from_seed_str("deterministic");

    let seq1: Vec<usize> = (0..20).map(|_| table.sample(&mut rng1)).collect();
    let seq2: Vec<usize> = (0..20).map(|_| table.sample(&mut rng2)).collect();

    assert_eq!(seq1, seq2);
}

#[test]
fn invalid_weights_return_none() {
    assert!(AliasTable::new(&[f64::NAN, 1.0]).is_none());
    assert!(AliasTable::new(&[f64::INFINITY, 1.0]).is_none());
    assert!(AliasTable::new(&[f64::NEG_INFINITY, 1.0]).is_none());
    assert!(AliasTable::new(&[-1.0, 2.0]).is_none());
    assert!(AliasTable::new(&[1e308, 1e308]).is_none());
}

#[test]
fn without_replacement_respects_weights_above_half_n() {
    let weights = vec![1.0, 100.0, 1000.0];
    let table = AliasTable::new(&weights).unwrap();
    let mut rng = SeedableRng::from_seed_str("es-above-half");
    let mut counts = [0u32; 3];
    for _ in 0..500 {
        let pick = table.sample_without_replacement(&mut rng, 2);
        assert_eq!(pick.len(), 2);
        assert_ne!(pick[0], pick[1]);
        for idx in pick {
            counts[idx] += 1;
        }
    }
    assert!(counts[2] > 450, "weight 1000 item count={}", counts[2]);
    assert!(counts[1] > counts[0] * 10, "counts={counts:?}");
}

#[test]
fn without_replacement_skips_zero_weight_items() {
    let table = AliasTable::new(&[0.0, 5.0, 0.0, 1.0]).unwrap();
    let mut rng = SeedableRng::from_seed_str("es-zero");
    let picked = table.sample_without_replacement(&mut rng, 4);
    assert_eq!(picked.len(), 2);
    assert!(picked.iter().all(|&i| i == 1 || i == 3), "{picked:?}");
}
