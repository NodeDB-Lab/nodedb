use super::super::super::apply_env_overrides;
use super::*;

#[test]
fn env_memory_limit_overrides() {
    unsafe { std::env::set_var("NODEDB_MEMORY_LIMIT", "2GiB") };
    let mut cfg = ServerConfig::default();
    apply_env_overrides(&mut cfg).expect("a valid memory size must apply");
    assert_eq!(cfg.server.memory_limit, 2 * 1024 * 1024 * 1024);
    unsafe { std::env::remove_var("NODEDB_MEMORY_LIMIT") };
}
