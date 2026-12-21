// SPDX-License-Identifier: BUSL-1.1

//! Background log compaction for change streams.
//!
//! Periodically scans all compaction-enabled streams and deduplicates
//! their buffers by key field, keeping only the latest event per key.
//! DELETE events are retained as tombstones until their grace period expires.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tracing::{debug, trace};

use super::registry::StreamRegistry;
use super::router::CdcRouter;

/// Compaction interval: how often the background task runs.
const COMPACTION_INTERVAL: Duration = Duration::from_secs(60);

/// Spawn the background compaction task.
pub fn spawn_compaction_task(
    registry: Arc<StreamRegistry>,
    router: Arc<CdcRouter>,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        debug!("CDC compaction task started");

        loop {
            tokio::select! {
                _ = tokio::time::sleep(COMPACTION_INTERVAL) => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        debug!("CDC compaction task shutting down");
                        return;
                    }
                }
            }

            if *shutdown.borrow() {
                return;
            }

            // Scan all streams with compaction enabled, grouped by tenant.
            // Round-robin across tenants: process one stream per tenant in
            // rotation so a tenant with many streams doesn't starve others.
            let stats = router.buffer_stats();

            // Group by tenant_id.
            let mut by_tenant: std::collections::HashMap<u64, Vec<_>> =
                std::collections::HashMap::new();
            for stat in stats {
                by_tenant.entry(stat.tenant_id).or_default().push(stat);
            }

            // Interleave: process one stream from each tenant, then repeat.
            let max_streams = by_tenant.values().map(|v| v.len()).max().unwrap_or(0);
            for round in 0..max_streams {
                for streams in by_tenant.values() {
                    let Some(stat) = streams.get(round) else {
                        continue;
                    };
                    let def = registry.get(stat.database_id, stat.tenant_id, &stat.stream_name);
                    let def = match def {
                        Some(d) if d.compaction.enabled => d,
                        _ => continue,
                    };

                    if let Some(buffer) =
                        router.get_buffer(stat.database_id, stat.tenant_id, &stat.stream_name)
                    {
                        let removed = buffer.compact(
                            &def.compaction.key_field,
                            def.compaction.tombstone_grace_secs,
                        );
                        if removed > 0 {
                            debug!(
                                stream = %stat.stream_name,
                                tenant = stat.tenant_id,
                                removed,
                                remaining = buffer.len(),
                                key = %def.compaction.key_field,
                                "compacted stream buffer"
                            );
                        } else {
                            trace!(stream = %stat.stream_name, "compaction: nothing to compact");
                        }
                    }
                }
            }
        }
    })
}

#[cfg(test)]
#[path = "compaction_tests.rs"]
mod tests;
