// SPDX-License-Identifier: BUSL-1.1

//! Continuous-aggregate state for a copy that re-issues a root's rows.
//!
//! A source captures the state, and a mirror's bootstrap installs it after the
//! root's rows. See `engine::timeseries::continuous_agg::copy` for the rules.

use std::collections::HashSet;

use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::engine::timeseries::continuous_agg::{RefreshSource, decode_image, encode_image};
use crate::types::{DatabaseId, TenantId};

use super::cagg_fold::CaggRoot;

impl CoreLoop {
    /// The copy image of `root`, from its encoded image `bytes`. Every applied
    /// cut has folded. The rows of every partition and memtable no aggregate
    /// folded join the image, in the same core turn the capture reads them.
    pub(in crate::data::executor) fn cagg_copy_image(
        &self,
        database_id: u64,
        tenant_id: u64,
        root: &str,
        bytes: &[u8],
    ) -> crate::Result<Vec<u8>> {
        let mut image = decode_image(bytes)?;
        let target = CaggRoot {
            database_id,
            tenant_id,
            root,
        };
        let key = (
            DatabaseId::new(database_id),
            TenantId::new(tenant_id),
            root.to_string(),
        );
        // A partition a TRUNCATE ended holds no current row.
        let current: Vec<String> = self
            .ts_registries
            .get(&key)
            .map(|registry| {
                registry
                    .current_partitions()
                    .map(|entry| entry.dir_name.clone())
                    .collect()
            })
            .unwrap_or_default();
        let mgr = &self.continuous_agg_mgr;
        for entry in &mut image.entries {
            let folded: HashSet<String> = entry.folded.iter().cloned().collect();
            for dir in current.iter().filter(|dir| !folded.contains(*dir)) {
                let rows = self.read_cagg_source(target, dir)?;
                mgr.absorb_unfolded(database_id, tenant_id, entry, &rows.source());
            }
            if let Some(memtable) = self.columnar_memtables.get(&key) {
                let view = memtable.flush_view();
                let src = RefreshSource::of_view(&view);
                mgr.absorb_unfolded(database_id, tenant_id, entry, &src);
            }
        }
        image.seal_for_copy();
        Ok(encode_image(&image.view())?)
    }

    /// `MetaOp::InstallAggregateImage`.
    pub(in crate::data::executor) fn execute_cagg_copy_install(
        &mut self,
        task: &ExecutionTask,
        root: &str,
        image: &[u8],
    ) -> Response {
        let installed = self.install_cagg_copy_image(
            task.request.database_id,
            task.request.tenant_id,
            root,
            image,
        );
        match installed {
            Ok(()) => self.response_ok(task),
            Err(e) => self.response_error(task, e),
        }
    }

    /// Flush `root`, count every partition it holds as folded, and take the
    /// image's state. The image reaches disk before the apply answers.
    fn install_cagg_copy_image(
        &mut self,
        database_id: DatabaseId,
        tenant_id: TenantId,
        root: &str,
        bytes: &[u8],
    ) -> crate::Result<()> {
        let (db, tid) = (database_id.as_u64(), tenant_id.as_u64());
        if !self.owns_cagg_root(db, root) {
            return Ok(());
        }
        let image = decode_image(bytes)?;
        let now_ms = self.ingest_now_ms();
        self.ensure_ts_registry(tenant_id, database_id, root)?;
        self.flush_ts_collection(tenant_id, database_id, root, now_ms)?;
        let live = self.ts_live_partitions(database_id, tenant_id, root);
        self.continuous_agg_mgr
            .install_copy_image(db, tid, root, image, &live);
        if let Err(e) = self.persist_cagg_image(db, tid, root) {
            self.continuous_agg_mgr.mark_image_dirty(db, tid, root);
            crate::diag::continuous_aggregate_state_fault(&e, "image_write", db, tid, root);
            return Err(e);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "cagg_copy_tests.rs"]
mod tests;
