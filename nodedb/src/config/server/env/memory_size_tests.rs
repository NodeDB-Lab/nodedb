use super::*;

#[test]
fn parse_raw_bytes() {
    assert_eq!(parse_memory_size("1073741824").unwrap(), 1_073_741_824);
    assert_eq!(parse_memory_size("0").unwrap(), 0);
    assert_eq!(parse_memory_size("1").unwrap(), 1);
}

#[test]
fn parse_mib_suffix() {
    assert_eq!(parse_memory_size("512MiB").unwrap(), 512 * 1024 * 1024);
    assert_eq!(parse_memory_size("512M").unwrap(), 512 * 1024 * 1024);
    assert_eq!(parse_memory_size("512MB").unwrap(), 512 * 1024 * 1024);
    assert_eq!(parse_memory_size("1MiB").unwrap(), 1024 * 1024);
}

#[test]
fn parse_gib_suffix() {
    assert_eq!(parse_memory_size("8GiB").unwrap(), 8 * 1024 * 1024 * 1024);
    assert_eq!(parse_memory_size("8G").unwrap(), 8 * 1024 * 1024 * 1024);
    assert_eq!(parse_memory_size("8GB").unwrap(), 8 * 1024 * 1024 * 1024);
    assert_eq!(parse_memory_size("1GiB").unwrap(), 1024 * 1024 * 1024);
}

#[test]
fn parse_kib_suffix() {
    assert_eq!(parse_memory_size("64KiB").unwrap(), 64 * 1024);
    assert_eq!(parse_memory_size("64K").unwrap(), 64 * 1024);
    assert_eq!(parse_memory_size("64KB").unwrap(), 64 * 1024);
}

#[test]
fn parse_bytes_suffix() {
    assert_eq!(parse_memory_size("100B").unwrap(), 100);
}

#[test]
fn parse_case_insensitive() {
    assert_eq!(parse_memory_size("512mib").unwrap(), 512 * 1024 * 1024);
    assert_eq!(parse_memory_size("8gib").unwrap(), 8 * 1024 * 1024 * 1024);
    assert_eq!(parse_memory_size("4g").unwrap(), 4 * 1024 * 1024 * 1024);
}

#[test]
fn parse_trims_whitespace() {
    assert_eq!(parse_memory_size("  512MiB  ").unwrap(), 512 * 1024 * 1024);
    assert_eq!(
        parse_memory_size("  8GiB  ").unwrap(),
        8 * 1024 * 1024 * 1024
    );
}

#[test]
fn parse_unknown_suffix_is_error() {
    assert!(parse_memory_size("512X").is_err());
    assert!(parse_memory_size("8ZiB").is_err());
}

#[test]
fn parse_empty_is_error() {
    assert!(parse_memory_size("").is_err());
    assert!(parse_memory_size("   ").is_err());
}

#[test]
fn parse_non_numeric_is_error() {
    assert!(parse_memory_size("abc").is_err());
    assert!(parse_memory_size("GiB").is_err());
}
