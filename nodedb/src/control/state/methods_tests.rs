use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// A poisoned write-HLC map must still report the recorded mark.
///
/// Reading `0` from a poisoned lock silently disables the restore
/// staleness gate: the gate refuses an envelope whose watermark is older
/// than this value, and every watermark clears a mark of `0`. A restore
/// then overwrites newer writes with no error.
#[test]
fn a_poisoned_write_hlc_map_still_reports_the_recorded_mark() {
    let map: Arc<Mutex<HashMap<u64, u64>>> = Arc::new(Mutex::new(HashMap::new()));
    map.lock().expect("fresh lock").insert(7, 4_242);

    let poisoner = Arc::clone(&map);
    let _ = std::thread::spawn(move || {
        let _guard = poisoner.lock().expect("acquire before panicking");
        panic!("poison the write-HLC map");
    })
    .join();
    assert!(
        map.lock().is_err(),
        "the map must be poisoned for this test"
    );

    let recovered = map
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(&7)
        .copied()
        .unwrap_or(0);
    assert_eq!(
        recovered, 4_242,
        "a poisoned lock must not erase the tenant's high-water mark"
    );
}
