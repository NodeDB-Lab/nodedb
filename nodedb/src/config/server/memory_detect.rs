// SPDX-License-Identifier: BUSL-1.1

//! Automatic default memory-limit detection from cgroup limits and `/proc/meminfo`.

use std::path::Path;

/// Fallback memory limit (1 GiB) when neither cgroup nor `/proc/meminfo` is readable.
pub(super) const FALLBACK_MEMORY_LIMIT: usize = 1024 * 1024 * 1024;

/// Floor applied to detected memory ceilings (64 MiB).
pub(super) const MIN_MEMORY_LIMIT: usize = 64 * 1024 * 1024;

/// Kernel cgroup v1 sentinel threshold (`LONG_MAX` page-aligned). Values at or above
/// this threshold indicate no memory limit is configured.
const CGROUP_V1_SENTINEL_MIN: u64 = (i64::MAX as u64) - 4096;

/// Parse a cgroup v2 `memory.max` value: `"max"` returns `None`, a positive
/// decimal byte count returns `Some(bytes)`.
pub(super) fn parse_cgroup_v2_max(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed == "max" {
        return None;
    }
    trimmed.parse::<u64>().ok().filter(|&bytes| bytes > 0)
}

/// Parse a cgroup v1 `memory.limit_in_bytes` value, ignoring zero and kernel
/// sentinel values (`>= (i64::MAX as u64) - 4096`).
pub(super) fn parse_cgroup_v1_limit(raw: &str) -> Option<u64> {
    raw.trim()
        .parse::<u64>()
        .ok()
        .filter(|&bytes| bytes > 0 && bytes < CGROUP_V1_SENTINEL_MIN)
}

/// Parse a cgroup v2 unified hierarchy path from `/proc/self/cgroup` (`0::<path>`),
/// returning the relative subpath under `/sys/fs/cgroup` when non-root.
pub(super) fn parse_cgroup_v2_self_path(raw: &str) -> Option<&str> {
    raw.lines().find_map(|line| {
        let path = line.strip_prefix("0::")?.trim();
        let rel = path.trim_start_matches('/');
        (!rel.is_empty()).then_some(rel)
    })
}

/// Parse `MemTotal:` from `/proc/meminfo` (`<kib> kB`) into bytes.
pub(super) fn parse_proc_meminfo_total(raw: &str) -> Option<u64> {
    raw.lines().find_map(|line| {
        let rest = line.strip_prefix("MemTotal:")?;
        let mut parts = rest.split_whitespace();
        let kib = parts.next()?.parse::<u64>().ok()?;
        match parts.next() {
            Some(unit) if !unit.eq_ignore_ascii_case("kb") => return None,
            _ => {}
        }
        kib.checked_mul(1024).filter(|&bytes| bytes > 0)
    })
}

fn read_cgroup_v2_limit() -> Option<u64> {
    if let Some(limit) = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
        .ok()
        .as_deref()
        .and_then(parse_cgroup_v2_max)
    {
        return Some(limit);
    }

    let proc_cgroup = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let rel = parse_cgroup_v2_self_path(&proc_cgroup)?;
    let path = Path::new("/sys/fs/cgroup").join(rel).join("memory.max");
    std::fs::read_to_string(path)
        .ok()
        .as_deref()
        .and_then(parse_cgroup_v2_max)
}

fn read_cgroup_v1_limit() -> Option<u64> {
    std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes")
        .ok()
        .as_deref()
        .and_then(parse_cgroup_v1_limit)
}

fn read_host_memtotal() -> Option<u64> {
    std::fs::read_to_string("/proc/meminfo")
        .ok()
        .as_deref()
        .and_then(parse_proc_meminfo_total)
}

/// Compute 75% of `min(cgroup_limit, host_memtotal)` floored at [`MIN_MEMORY_LIMIT`],
/// or [`FALLBACK_MEMORY_LIMIT`] when neither source provides a limit.
pub(super) fn compute_default_limit(
    cgroup_limit: Option<u64>,
    host_memtotal: Option<u64>,
) -> usize {
    let ceiling = match (cgroup_limit, host_memtotal) {
        (Some(cg), Some(host)) => cg.min(host),
        (Some(cg), None) => cg,
        (None, Some(host)) => host,
        (None, None) => return FALLBACK_MEMORY_LIMIT,
    };

    let seventy_five_pct = (u128::from(ceiling) * 3) / 4;
    let floored = seventy_five_pct.max(MIN_MEMORY_LIMIT as u128);
    usize::try_from(floored).unwrap_or(usize::MAX)
}

/// Detect the default global memory ceiling from cgroup v2/v1 and `/proc/meminfo`.
pub(super) fn default_memory_limit() -> usize {
    let cgroup_limit = read_cgroup_v2_limit().or_else(read_cgroup_v1_limit);
    let host_memtotal = read_host_memtotal();
    compute_default_limit(cgroup_limit, host_memtotal)
}

#[cfg(test)]
mod tests {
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
}
