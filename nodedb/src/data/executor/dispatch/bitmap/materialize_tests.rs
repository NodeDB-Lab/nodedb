// SPDX-License-Identifier: BUSL-1.1

use super::*;
use nodedb_types::Surrogate;

fn ids(ids: &[&str]) -> Vec<(String, Vec<u8>)> {
    ids.iter().map(|id| (id.to_string(), Vec::new())).collect()
}

#[test]
fn storage_keys_become_surrogates() {
    let key = StorageKey::for_surrogate(Surrogate::new(0xcafe)).to_string();
    let bm = collect_surrogates(&ids(&[key.as_str(), "00000001"])).expect("storage keys parse");
    assert!(bm.contains(Surrogate::new(0xcafe)));
    assert!(bm.contains(Surrogate::new(1)));
    assert_eq!(bm.len(), 2);
}

#[test]
fn an_id_that_is_no_storage_key_yields_no_bitmap() {
    for id in [
        "cafe",
        "+1",
        "+0000001",
        "0000CAFE",
        "000000001",
        "",
        "0000cafg",
    ] {
        assert!(
            collect_surrogates(&ids(&["00000001", id])).is_none(),
            "{id:?} must not parse as a storage key"
        );
    }
}
