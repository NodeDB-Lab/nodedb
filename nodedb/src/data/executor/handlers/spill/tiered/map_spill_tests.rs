use super::*;

fn space(dir: &std::path::Path) -> SpillSpace {
    SpillSpace::new(dir.join("txn"), "t", 0)
}

type PairKey = (u32, String);

fn pair_key(state: &mut u64) -> PairKey {
    *state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1);
    let a = (*state >> 40) as u32 % 40;
    let b = (*state >> 20) as u32 % 12;
    (a, format!("s{b}"))
}

fn scan_all(
    map: &TieredMap<PairKey, u64>,
    bounds: crate::data::executor::handlers::spill::tiered::ScanBounds,
    reader: &crate::data::executor::handlers::spill::run::BlockReader,
) -> Vec<(PairKey, u64)> {
    map.scan(bounds, reader)
        .map(|item| item.map(|(k, v)| (k, *v)))
        .collect::<crate::Result<_>>()
        .unwrap()
}

#[test]
fn a_map_spilled_at_threshold_zero_answers_like_an_unspilled_map() {
    use crate::data::executor::handlers::spill::tiered::ScanBounds;

    let dir = tempfile::tempdir().unwrap();
    let mut space = space(dir.path());
    let mut never = SpillSpace::never_spills();
    let mut spilled: TieredMap<PairKey, u64> = TieredMap::default();
    let mut resident: TieredMap<PairKey, u64> = TieredMap::default();
    let mut history: std::collections::HashMap<PairKey, Vec<(u64, u64)>> =
        std::collections::HashMap::new();
    // Threshold zero writes one run per insert. 1,000 runs reach three
    // merge levels at fanout 8, and the 480 keys get about two versions
    // each.
    const INSERTS: u64 = 1_000;
    let mut state = 7u64;
    for seq in 0..INSERTS {
        let key = pair_key(&mut state);
        let value = seq * 3;
        history.entry(key.clone()).or_default().push((seq, value));
        spilled.insert(key.clone(), value, seq);
        resident.insert(key, value, seq);
        if spilled.hot_bytes() > space.threshold() {
            spilled.spill(&mut space, "v").unwrap();
        }
        if resident.hot_bytes() > never.threshold() {
            resident.spill(&mut never, "v").unwrap();
        }
    }
    assert!(spilled.has_runs());
    assert!(!resident.has_runs());
    assert!(spilled.runs.len() < MERGE_FANOUT * 4);
    let reader = space.reader();
    let resident_reader = never.reader();

    for a in 0..42u32 {
        for b in 0..13u32 {
            let key = (a, format!("s{b}"));
            let want = resident.get(&key, resident_reader).unwrap().map(|v| *v);
            assert_eq!(spilled.get(&key, reader).unwrap().map(|v| *v), want);
            assert_eq!(spilled.contains(&key, reader).unwrap(), want.is_some());
            for bound in [0u64, 1, INSERTS / 4, INSERTS / 2, INSERTS - 1, u64::MAX] {
                let before = history.get(&key).and_then(|versions| {
                    versions
                        .iter()
                        .rev()
                        .find(|(seq, _)| *seq < bound)
                        .map(|(_, v)| *v)
                });
                assert_eq!(spilled.get_before(&key, bound, reader).unwrap(), before);
            }
        }
    }

    let all = |map: &TieredMap<PairKey, u64>| -> Vec<(PairKey, u64)> {
        map.iter()
            .map(|item| item.map(|(k, v)| (k, *v)))
            .collect::<crate::Result<_>>()
            .unwrap()
    };
    assert_eq!(all(&spilled), all(&resident));

    for a in [0u32, 7, 39, 41] {
        let mut prefix = vec![0x92];
        prefix.extend(encode_key(&a).unwrap());
        let bounds = ScanBounds {
            after: None,
            prefix: Some(prefix),
        };
        assert_eq!(
            scan_all(&spilled, bounds.clone(), reader),
            scan_all(&resident, bounds, resident_reader),
            "prefix {a}"
        );
    }
    for after in [
        (0u32, "s0".to_string()),
        (20, "s5".into()),
        (39, "s9".into()),
    ] {
        let bounds = ScanBounds {
            after: Some(encode_key(&after).unwrap()),
            prefix: None,
        };
        assert_eq!(
            scan_all(&spilled, bounds.clone(), reader),
            scan_all(&resident, bounds, resident_reader),
            "after {after:?}"
        );
    }
}

#[test]
fn spill_then_get_reads_runs_newest_first() {
    let dir = tempfile::tempdir().unwrap();
    let mut space = space(dir.path());
    let mut map: TieredMap<u32, String> = TieredMap::default();
    map.insert(1, "a".into(), 0);
    map.insert(2, "b".into(), 1);
    map.spill(&mut space, "v").unwrap();
    map.insert(1, "c".into(), 2);
    map.spill(&mut space, "v").unwrap();
    assert_eq!(map.hot_bytes(), 0);

    let reader = space.reader();
    assert_eq!(map.get(&1, reader).unwrap().unwrap().as_str(), "c");
    assert_eq!(map.get(&2, reader).unwrap().unwrap().as_str(), "b");
    assert!(map.get(&3, reader).unwrap().is_none());
    assert_eq!(map.get_before(&1, 2, reader).unwrap().unwrap(), "a");
}

#[test]
fn a_lookup_reads_nothing_outside_a_run_and_one_page_and_block_inside() {
    let dir = tempfile::tempdir().unwrap();
    let mut space = space(dir.path());
    let mut map: TieredMap<u32, u32> = TieredMap::default();
    for key in (0..400u32).step_by(2) {
        map.insert(key, key, u64::from(key));
    }
    map.spill(&mut space, "v").unwrap();
    let reader = space.reader();

    // Keys past the run's last key cost no read.
    for key in 10_000..10_200u32 {
        let before = reader.reads();
        assert!(map.get(&key, reader).unwrap().is_none());
        assert!(!map.contains(&key, reader).unwrap());
        assert!(map.get_before(&key, u64::MAX, reader).unwrap().is_none());
        assert_eq!(reader.reads(), before, "key {key} read a block");
    }

    // A key inside the range reads one index page and one block.
    for key in [1u32, 41, 42, 201, 398] {
        let before = reader.reads();
        let found = map.get(&key, reader).unwrap().map(|v| *v);
        assert_eq!(found, (key % 2 == 0).then_some(key));
        assert_eq!(reader.reads() - before, 2, "key {key}");
    }
}

#[test]
fn merging_runs_keeps_every_version_for_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let mut space = space(dir.path());
    let mut map: TieredMap<u32, u32> = TieredMap::default();
    for seq in 0..(MERGE_FANOUT as u64 * 2) {
        map.insert(7, seq as u32, seq);
        map.spill(&mut space, "v").unwrap();
    }
    assert!(map.runs.len() < MERGE_FANOUT);
    let reader = space.reader();
    assert_eq!(*map.get(&7, reader).unwrap().unwrap(), 15);

    map.rollback(5, &mut space, "v").unwrap();
    assert_eq!(*map.get(&7, space.reader()).unwrap().unwrap(), 4);
    map.rollback(0, &mut space, "v").unwrap();
    assert!(map.is_empty());
}
