use super::*;
use crate::config::EngineConfig;
use nodedb_mem::EngineId;

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;

#[test]
fn parse_cgroup_v2_max_cases() {
    assert_eq!(parse_cgroup_v2_max("max\n"), None);
    assert_eq!(parse_cgroup_v2_max("  max  "), None);
    assert_eq!(parse_cgroup_v2_max("536870912\n"), Some(512 * MIB));
    assert_eq!(parse_cgroup_v2_max("0\n"), None);
    assert_eq!(parse_cgroup_v2_max(""), None);
    assert_eq!(parse_cgroup_v2_max("invalid"), None);
}

#[test]
fn parse_cgroup_v1_limit_cases() {
    assert_eq!(parse_cgroup_v1_limit("1073741824\n"), Some(GIB));
    assert_eq!(parse_cgroup_v1_limit("9223372036854771712\n"), None);
    assert_eq!(parse_cgroup_v1_limit("9223372036854775807\n"), None);

    let exact_sentinel = format!("{CGROUP_V1_SENTINEL_MIN}\n");
    assert_eq!(parse_cgroup_v1_limit(&exact_sentinel), None);

    let below_sentinel = format!("{}\n", CGROUP_V1_SENTINEL_MIN - 1);
    assert_eq!(
        parse_cgroup_v1_limit(&below_sentinel),
        Some(CGROUP_V1_SENTINEL_MIN - 1)
    );

    assert_eq!(parse_cgroup_v1_limit("0\n"), None);
    assert_eq!(parse_cgroup_v1_limit("not-a-number"), None);
}

#[test]
fn parse_cgroup_v2_self_path_cases() {
    assert_eq!(parse_cgroup_v2_self_path("0::/\n"), None);
    assert_eq!(
        parse_cgroup_v2_self_path("12:memory:/docker/abc\n0::/system.slice/nodedb.service\n"),
        Some("system.slice/nodedb.service")
    );
    assert_eq!(parse_cgroup_v2_self_path("1:name=systemd:/\n"), None);
}

#[test]
fn parse_proc_meminfo_total_cases() {
    let sample = "MemTotal:       16384000 kB\nMemFree:         123456 kB\n";
    assert_eq!(parse_proc_meminfo_total(sample), Some(16_384_000 * 1024));
    assert_eq!(parse_proc_meminfo_total("MemFree: 1024 kB\n"), None);
    assert_eq!(parse_proc_meminfo_total("MemTotal: 0 kB\n"), None);
    assert_eq!(parse_proc_meminfo_total("MemTotal: bad kB\n"), None);
    assert_eq!(parse_proc_meminfo_total("MemTotal: 1024 MiB\n"), None);
}

#[test]
fn compute_limit_precedence_and_fallbacks() {
    // Cgroup limit tighter than host MemTotal -> 75% of cgroup.
    assert_eq!(
        compute_default_limit(Some(2 * GIB), Some(16 * GIB)),
        (1536 * MIB) as usize
    );

    // Host MemTotal tighter than cgroup -> 75% of host.
    assert_eq!(
        compute_default_limit(Some(32 * GIB), Some(8 * GIB)),
        (6 * GIB) as usize
    );

    // Unbounded cgroup ("max" / sentinel) falls back to host MemTotal.
    let cg =
        parse_cgroup_v2_max("max\n").or_else(|| parse_cgroup_v1_limit("9223372036854771712\n"));
    let host = parse_proc_meminfo_total("MemTotal: 4194304 kB\n");
    assert_eq!(compute_default_limit(cg, host), (3 * GIB) as usize);

    // Neither source present -> 1 GiB fallback.
    assert_eq!(compute_default_limit(None, None), FALLBACK_MEMORY_LIMIT);

    // Tiny container -> clamped up to 64 MiB floor.
    assert_eq!(
        compute_default_limit(Some(32 * MIB), Some(16 * GIB)),
        MIN_MEMORY_LIMIT
    );
}

#[test]
fn detected_default_yields_positive_engine_budgets() {
    for limit in [
        default_memory_limit(),
        MIN_MEMORY_LIMIT,
        FALLBACK_MEMORY_LIMIT,
    ] {
        let budgets = EngineConfig::default().to_byte_budgets(limit);
        for &engine in EngineId::ALL {
            assert!(
                budgets.get(engine) > 0,
                "{engine} has a zero byte budget at global limit {limit}"
            );
        }
    }
}
