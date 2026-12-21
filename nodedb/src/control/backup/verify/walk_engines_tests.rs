use std::collections::HashMap;

use super::*;

fn digest(row: &Value, sys_from: i64, sys_to: Option<i64>) -> [u8; 32] {
    columnar_version_hasher(
        row,
        &RestoredVersion {
            sys_from,
            sys_to,
            clone_copy: false,
        },
    )
    .expect("hash")
    .finish()
}

/// The digest of a columnar row covers its stamps: a version restored
/// at another `sys_from` or `sys_to` does not verify.
#[test]
fn a_columnar_digest_covers_the_version_stamps() {
    let row = Value::Object(HashMap::from([
        ("id".to_string(), Value::Integer(1)),
        ("v".to_string(), Value::Integer(10)),
    ]));
    let base = digest(&row, 10, Some(20));
    assert_eq!(base, digest(&row, 10, Some(20)));
    assert_ne!(base, digest(&row, 11, Some(20)), "sys_from differs");
    assert_ne!(base, digest(&row, 10, Some(21)), "sys_to differs");
    assert_ne!(base, digest(&row, 10, None), "an open version differs");
    assert_ne!(digest(&row, 10, None), digest(&row, 11, None));
}
