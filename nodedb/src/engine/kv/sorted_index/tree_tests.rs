use super::*;

#[test]
fn empty_tree() {
    let tree = OrderStatTree::new();
    assert_eq!(tree.count(), 0);
    assert!(tree.rank(b"nonexistent").is_none());
    assert!(tree.top_k(10).is_empty());
}

#[test]
fn single_insert_and_rank() {
    let mut tree = OrderStatTree::new();
    assert!(tree.insert(vec![0, 0, 0, 100], b"alice".to_vec()));
    assert_eq!(tree.count(), 1);
    assert_eq!(tree.rank(b"alice"), Some(1));
}

#[test]
fn multiple_inserts_ordered() {
    let mut tree = OrderStatTree::new();
    // Insert scores: 300, 100, 200 (sort keys are just the score bytes).
    tree.insert(vec![3], b"charlie".to_vec());
    tree.insert(vec![1], b"alice".to_vec());
    tree.insert(vec![2], b"bob".to_vec());

    assert_eq!(tree.count(), 3);

    // Sorted order: alice(1) < bob(2) < charlie(3).
    assert_eq!(tree.rank(b"alice"), Some(1));
    assert_eq!(tree.rank(b"bob"), Some(2));
    assert_eq!(tree.rank(b"charlie"), Some(3));
}

#[test]
fn top_k() {
    let mut tree = OrderStatTree::new();
    tree.insert(vec![3], b"c".to_vec());
    tree.insert(vec![1], b"a".to_vec());
    tree.insert(vec![2], b"b".to_vec());
    tree.insert(vec![4], b"d".to_vec());

    let top2 = tree.top_k(2);
    assert_eq!(top2.len(), 2);
    assert_eq!(top2[0].1, b"a"); // sort_key=1
    assert_eq!(top2[1].1, b"b"); // sort_key=2

    let top10 = tree.top_k(10);
    assert_eq!(top10.len(), 4); // Only 4 entries exist.
}

#[test]
fn update_existing_key() {
    let mut tree = OrderStatTree::new();
    tree.insert(vec![1], b"alice".to_vec());
    tree.insert(vec![3], b"bob".to_vec());

    assert_eq!(tree.rank(b"alice"), Some(1));
    assert_eq!(tree.rank(b"bob"), Some(2));

    // Update alice's score to 5 (now she's after bob).
    assert!(!tree.insert(vec![1], b"alice".to_vec())); // Same score = no-op, returns false.
    tree.insert(vec![5], b"alice".to_vec()); // New score.

    assert_eq!(tree.count(), 2);
    assert_eq!(tree.rank(b"bob"), Some(1)); // bob(3) is now first.
    assert_eq!(tree.rank(b"alice"), Some(2)); // alice(5) is now second.
}

#[test]
fn remove() {
    let mut tree = OrderStatTree::new();
    tree.insert(vec![1], b"a".to_vec());
    tree.insert(vec![2], b"b".to_vec());
    tree.insert(vec![3], b"c".to_vec());

    assert!(tree.remove(b"b"));
    assert_eq!(tree.count(), 2);
    assert!(tree.rank(b"b").is_none());
    assert_eq!(tree.rank(b"a"), Some(1));
    assert_eq!(tree.rank(b"c"), Some(2));

    // Remove non-existent.
    assert!(!tree.remove(b"z"));
}

#[test]
fn range_query() {
    let mut tree = OrderStatTree::new();
    for i in 0u8..10 {
        tree.insert(vec![i], vec![b'a' + i]);
    }

    // Range [3, 6] (inclusive).
    let range = tree.range(Some(&[3u8]), Some(&[6u8]));
    assert_eq!(range.len(), 4);
    assert_eq!(range[0].0, &[3u8]);
    assert_eq!(range[3].0, &[6u8]);

    // Unbounded start.
    let range = tree.range(None, Some(&[2u8]));
    assert_eq!(range.len(), 3); // 0, 1, 2

    // Unbounded end.
    let range = tree.range(Some(&[8u8]), None);
    assert_eq!(range.len(), 2); // 8, 9
}

#[test]
fn duplicate_scores_different_keys() {
    let mut tree = OrderStatTree::new();
    tree.insert(vec![5], b"alice".to_vec());
    tree.insert(vec![5], b"bob".to_vec());
    tree.insert(vec![5], b"charlie".to_vec());

    assert_eq!(tree.count(), 3);

    // Tiebreak by primary key (lexicographic).
    assert_eq!(tree.rank(b"alice"), Some(1));
    assert_eq!(tree.rank(b"bob"), Some(2));
    assert_eq!(tree.rank(b"charlie"), Some(3));
}

#[test]
fn stress_insert_remove_rank() {
    let mut tree = OrderStatTree::new();
    let n = 1000u32;

    // Insert n entries.
    for i in 0..n {
        let key = i.to_be_bytes().to_vec();
        let pk = format!("player_{i}").into_bytes();
        tree.insert(key, pk);
    }
    assert_eq!(tree.count(), n);

    // Check ranks.
    for i in 0..n {
        let pk = format!("player_{i}").into_bytes();
        assert_eq!(tree.rank(&pk), Some(i + 1));
    }

    // Remove even entries.
    for i in (0..n).step_by(2) {
        let pk = format!("player_{i}").into_bytes();
        assert!(tree.remove(&pk));
    }
    assert_eq!(tree.count(), n / 2);

    // Top-k should return the first n/2 odd entries.
    let top5 = tree.top_k(5);
    assert_eq!(top5.len(), 5);
}

#[test]
fn avl_balance_maintained() {
    // Insert in ascending order (worst case for naive BST).
    let mut tree = OrderStatTree::new();
    for i in 0u32..100 {
        tree.insert(i.to_be_bytes().to_vec(), i.to_be_bytes().to_vec());
    }
    assert_eq!(tree.count(), 100);

    // With AVL balance, height should be O(log N) ≈ 7 for N=100.
    let root_height = tree.nodes[tree.root as usize].height;
    assert!(
        root_height <= 10,
        "height {root_height} too large for 100 nodes"
    );

    // Verify all ranks are correct.
    for i in 0u32..100 {
        let pk = i.to_be_bytes().to_vec();
        assert_eq!(tree.rank(&pk), Some(i + 1));
    }
}

#[test]
fn contains_and_get_sort_key() {
    let mut tree = OrderStatTree::new();
    tree.insert(vec![42], b"alice".to_vec());

    assert!(tree.contains(b"alice"));
    assert!(!tree.contains(b"bob"));
    assert_eq!(tree.get_sort_key(b"alice"), Some([42u8].as_slice()));
    assert_eq!(tree.get_sort_key(b"bob"), None);
}

#[test]
fn range_includes_duplicate_scores_at_min_and_max_boundaries() {
    let mut tree = OrderStatTree::new();
    // Insert enough duplicates at min (2) and max (5) plus interior/exterior
    // keys so AVL rotations place equal-score entries in both subtrees.
    for pk in ["a", "b", "c", "d", "e", "f"] {
        tree.insert(vec![2], format!("min_{pk}").into_bytes());
        tree.insert(vec![5], format!("max_{pk}").into_bytes());
    }
    tree.insert(vec![1], b"below".to_vec());
    tree.insert(vec![3], b"mid_lo".to_vec());
    tree.insert(vec![4], b"mid_hi".to_vec());
    tree.insert(vec![6], b"above".to_vec());

    let got: Vec<(&[u8], &[u8])> = tree.range(Some(&[2]), Some(&[5]));
    let got_pks: Vec<&str> = got
        .iter()
        .map(|(_, pk)| std::str::from_utf8(pk).expect("utf-8 pk"))
        .collect();
    assert_eq!(
        got_pks,
        vec![
            "min_a", "min_b", "min_c", "min_d", "min_e", "min_f", "mid_lo", "mid_hi", "max_a",
            "max_b", "max_c", "max_d", "max_e", "max_f",
        ]
    );

    let exact_min: Vec<&str> = tree
        .range(Some(&[2]), Some(&[2]))
        .iter()
        .map(|(_, pk)| std::str::from_utf8(pk).expect("utf-8 pk"))
        .collect();
    assert_eq!(
        exact_min,
        vec!["min_a", "min_b", "min_c", "min_d", "min_e", "min_f"]
    );

    let exact_max: Vec<&str> = tree
        .range(Some(&[5]), Some(&[5]))
        .iter()
        .map(|(_, pk)| std::str::from_utf8(pk).expect("utf-8 pk"))
        .collect();
    assert_eq!(
        exact_max,
        vec!["max_a", "max_b", "max_c", "max_d", "max_e", "max_f"]
    );
}
