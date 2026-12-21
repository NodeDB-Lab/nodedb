use super::super::super::apply_env_overrides;
use super::*;

/// Direct I/O is the shipped default. Only an explicit opt-out turns it
/// off.
#[test]
fn env_wal_direct_io_override() {
    unsafe { std::env::set_var("NODEDB_WAL_DIRECT_IO", "false") };
    let mut cfg = ServerConfig::default();
    apply_env_overrides(&mut cfg).expect("a valid direct-io toggle must apply");
    assert!(!cfg.tuning.wal.direct_io);
    unsafe { std::env::remove_var("NODEDB_WAL_DIRECT_IO") };
}
