use super::*;

/// A listing entry that fails to read fails the load with a config
/// error naming the directory.
#[test]
fn unreadable_entry_fails_the_load() {
    let dir = Path::new("/etc/nodedb/tls/ca.d");
    let listing = vec![
        Ok(dir.join("a.crt")),
        Err(std::io::Error::other("entry vanished")),
        Ok(dir.join("b.crt")),
    ];
    let err = crt_paths(dir, listing.into_iter()).expect_err("an unreadable entry must fail");
    let crate::Error::Config { detail } = err else {
        panic!("expected a config error, got {err:?}");
    };
    assert!(detail.contains("/etc/nodedb/tls/ca.d"), "detail: {detail}");
    assert!(detail.contains("entry vanished"), "detail: {detail}");
}

/// Only `.crt` entries load, sorted by file name.
#[test]
fn crt_entries_load_sorted() {
    let dir = Path::new("/tls/ca.d");
    let listing = vec![
        Ok(dir.join("b.crt")),
        Ok(dir.join("notes.txt")),
        Ok(dir.join("a.crt")),
    ];
    let paths = crt_paths(dir, listing.into_iter()).expect("readable listing");
    assert_eq!(paths, vec![dir.join("a.crt"), dir.join("b.crt")]);
}
