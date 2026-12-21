use super::super::space::SpillSpace;
use super::*;

#[test]
fn scan_merges_tiers_and_newest_wins() {
    let dir = tempfile::tempdir().unwrap();
    let mut space = SpillSpace::new(dir.path().join("t"), "t", 0);
    let mut map: TieredMap<u32, String> = TieredMap::default();
    for i in 0..100u32 {
        map.insert(i, format!("old{i}"), u64::from(i));
    }
    map.spill(&mut space, "v").unwrap();
    for i in (0..100u32).step_by(2) {
        map.insert(i, format!("mid{i}"), 100 + u64::from(i));
    }
    map.spill(&mut space, "v").unwrap();
    map.insert(4, "hot4".into(), 500);
    map.insert(1_000, "hot1000".into(), 501);

    let all: Vec<(u32, String)> = map
        .iter()
        .map(|item| item.map(|(k, v)| (k, v.into_owned())))
        .collect::<crate::Result<_>>()
        .unwrap();
    assert_eq!(all.len(), 101);
    let get = |k: u32| {
        all.iter()
            .find(|(key, _)| *key == k)
            .map(|(_, v)| v.clone())
    };
    assert_eq!(get(4).unwrap(), "hot4");
    assert_eq!(get(6).unwrap(), "mid6");
    assert_eq!(get(7).unwrap(), "old7");
    assert_eq!(get(1_000).unwrap(), "hot1000");
}

#[test]
fn scan_with_prefix_and_resume_bound() {
    let dir = tempfile::tempdir().unwrap();
    let mut space = SpillSpace::new(dir.path().join("t"), "t", 0);
    let mut map: TieredMap<(String, String, String), u32> = TieredMap::default();
    for (i, src) in ["a", "b", "c"].iter().enumerate() {
        for dst in ["x", "y"] {
            map.insert(
                (src.to_string(), "l".to_string(), dst.to_string()),
                i as u32,
                i as u64,
            );
        }
    }
    map.spill(&mut space, "e").unwrap();
    map.insert(("b".into(), "l".into(), "z".into()), 9, 10);

    let mut prefix = vec![0x93];
    prefix.extend(encode_key(&"b".to_string()).unwrap());
    let b: Vec<_> = map
        .scan(
            ScanBounds {
                after: None,
                prefix: Some(prefix),
            },
            space.reader(),
        )
        .collect::<crate::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(b.len(), 3);
    assert!(b.iter().all(|(k, _)| k.0 == "b"));

    let first = map.iter().next().unwrap().unwrap().0;
    let rest = map
        .scan(
            ScanBounds {
                after: Some(encode_key(&first).unwrap()),
                prefix: None,
            },
            space.reader(),
        )
        .count();
    assert_eq!(rest, 6);
}
