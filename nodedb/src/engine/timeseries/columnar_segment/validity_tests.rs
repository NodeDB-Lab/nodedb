// SPDX-License-Identifier: BUSL-1.1

use super::{frame, split};

/// Rejects a NULL row that reads back present, and codec bytes shifted by the
/// flags. Mutation: `frame` writes the bitmap of all rows set.
#[test]
fn flags_and_codec_bytes_both_survive_the_frame() {
    let valid: Vec<bool> = (0..2_000).map(|row| row % 7 != 3).collect();
    let file = frame(Some(&valid), b"codec").expect("frame");
    let (flags, body) = split(&file).expect("split");
    assert_eq!(body, b"codec");
    assert_eq!(flags.flags(0..2_000).expect("flags"), Some(valid.clone()));
    assert_eq!(
        flags.flags(1_024..2_000).expect("flags"),
        Some(valid[1_024..].to_vec())
    );
}

#[test]
fn a_column_with_no_null_costs_one_byte() {
    let file = frame(None, b"codec").expect("frame");
    assert_eq!(file.len(), 6);
    let (flags, body) = split(&file).expect("split");
    assert_eq!(body, b"codec");
    assert_eq!(flags.flags(0..9).expect("flags"), None);
}

/// Rejects a truncated file that reads as "no NULL".
/// Mutation: `split` returns `Validity(None)` for a short file.
#[test]
fn a_damaged_frame_is_an_error() {
    assert!(split(&[]).is_err());
    assert!(split(&[9, 1, 2]).is_err());
    assert!(split(&[1, 0, 0]).is_err());
    assert!(split(&[1, 200, 0, 0, 0, 1]).is_err());
    let file = frame(Some(&[true, false]), &[]).expect("frame");
    let (flags, _) = split(&file).expect("split");
    assert!(flags.flags(0..64).is_err());
}
