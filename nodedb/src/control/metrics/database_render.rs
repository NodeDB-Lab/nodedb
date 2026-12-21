// SPDX-License-Identifier: BUSL-1.1

//! Prometheus text rendering for `DatabaseMetricsRegistry`.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use nodedb_types::DatabaseId;

use super::database::{DatabaseCounters, DatabaseMetricsRegistry};

/// Escape a label value per the Prometheus text format.
pub(crate) fn escape_label(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn emit(
    out: &mut String,
    name: &str,
    help: &str,
    kind: &str,
    rows: &[(String, Arc<DatabaseCounters>)],
    value: impl Fn(&mut String, &DatabaseCounters),
) {
    let _ = write!(out, "# HELP {name} {help}\n# TYPE {name} {kind}\n");
    for (label, c) in rows {
        let _ = write!(out, r#"{name}{{database="{label}"}} "#);
        value(out, c);
        out.push('\n');
    }
    out.push('\n');
}

fn load(
    f: impl Fn(&DatabaseCounters) -> &std::sync::atomic::AtomicU64,
) -> impl Fn(&mut String, &DatabaseCounters) {
    move |out, c| {
        let _ = write!(out, "{}", f(c).load(Ordering::Relaxed));
    }
}

/// Render `nodedb_tenant_qps_total`, one series per database and tenant.
fn emit_tenant_qps(out: &mut String, rows: &[(String, Arc<DatabaseCounters>)]) {
    let name = "nodedb_tenant_qps_total";
    let _ = write!(
        out,
        "# HELP {name} Cumulative requests admitted per database and tenant\n\
         # TYPE {name} counter\n"
    );
    for (label, counters) in rows {
        let tenants = counters
            .tenant_qps_total
            .read()
            .unwrap_or_else(|p| p.into_inner());
        let mut series: Vec<(u64, u64)> = tenants.iter().map(|(t, n)| (*t, *n)).collect();
        series.sort_unstable();
        for (tenant_id, total) in series {
            let _ = writeln!(
                out,
                r#"{name}{{tenant_id="{tenant_id}",database="{label}"}} {total}"#
            );
        }
    }
    out.push('\n');
}

impl DatabaseMetricsRegistry {
    /// Render all series as Prometheus text format 0.0.4.
    ///
    /// `names` maps each id to its current database name. An entry whose id
    /// has no name is not rendered. Labels: `database="<name>"`.
    pub fn render_prometheus(&self, names: &HashMap<DatabaseId, String>, out: &mut String) {
        let mut rows: Vec<(String, Arc<DatabaseCounters>)> = {
            let r = self.counters.read().unwrap_or_else(|p| p.into_inner());
            r.iter()
                .filter_map(|(id, c)| names.get(id).map(|n| (escape_label(n), Arc::clone(c))))
                .collect()
        };
        if rows.is_empty() {
            return;
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        emit(
            out,
            "nodedb_database_qps_total",
            "Cumulative requests admitted per database",
            "counter",
            &rows,
            load(|c| &c.qps_total),
        );
        emit_tenant_qps(out, &rows);
        emit(
            out,
            "nodedb_database_errors_total",
            "Cumulative query errors per database",
            "counter",
            &rows,
            load(|c| &c.errors_total),
        );
        emit(
            out,
            "nodedb_database_collections_total",
            "Collections registered per database",
            "gauge",
            &rows,
            load(|c| &c.collections),
        );
        emit(
            out,
            "nodedb_database_tenants_total",
            "Tenants registered per database",
            "gauge",
            &rows,
            load(|c| &c.tenants),
        );
        emit(
            out,
            "nodedb_database_memory_bytes",
            "Memory used per database in bytes",
            "gauge",
            &rows,
            load(|c| &c.memory_bytes),
        );
        emit(
            out,
            "nodedb_database_storage_bytes",
            "Storage used per database in bytes",
            "gauge",
            &rows,
            load(|c| &c.storage_bytes),
        );
        emit(
            out,
            "nodedb_database_connections",
            "Active connections per database",
            "gauge",
            &rows,
            load(|c| &c.connections),
        );
        emit(
            out,
            "nodedb_database_bridge_queue_depth",
            "SPSC bridge virtual-queue depth per database",
            "gauge",
            &rows,
            load(|c| &c.bridge_queue_depth),
        );
        emit(
            out,
            "nodedb_database_wal_commit_latency_p99_us",
            "WAL commit latency P99 in microseconds per database over the last sampling window",
            "gauge",
            &rows,
            load(|c| &c.wal_commit_latency_p99_us),
        );
        emit(
            out,
            "nodedb_database_maintenance_lease_seconds_total",
            "Cumulative wall seconds each database held a maintenance lease",
            "counter",
            &rows,
            |out, c| {
                let us = c.maintenance_lease_micros_total.load(Ordering::Relaxed);
                let _ = write!(out, "{:.6}", us as f64 / 1_000_000.0);
            },
        );
        emit(
            out,
            "nodedb_database_mirror_lag_ms",
            "Mirror replication lag in milliseconds (wall-clock now minus last apply); zero for non-mirror or promoted databases",
            "gauge",
            &rows,
            load(|c| &c.mirror_lag_ms),
        );
    }
}

#[cfg(test)]
#[path = "database_render_tests.rs"]
mod tests;
