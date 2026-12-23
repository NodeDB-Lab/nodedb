// SPDX-License-Identifier: BUSL-1.1

//! Recording implementation of capture sites outside the WAL, grouped by the
//! subsystem that detects them.
//!
//! Each function is called only from the one site that detects its failure,
//! never re-emitted as the error propagates. `Capture::emit` never panics
//! and returns `None` when unrecorded, so the result is deliberately
//! discarded.

mod array_sync;
mod audit;
mod boot_judge;
mod calvin_frozen;
mod catalog;
mod change_feed;
mod columnar;
mod continuous_agg;
mod crdt;
mod crs;
mod cut_barrier;
mod data_plane;
mod event_image;
mod held_entry;
mod index_rebuild;
mod index_rollback;
mod ingest;
mod install_fence;
mod kv_expiry;
mod lease;
mod mirror;
mod outcome_floor;
mod quota;
mod raft_apply;
mod read_cut;
mod recovery;
mod redo_stream;
mod retention;
mod shared;
mod spill;
mod storage_bytes;
mod sync_frame;
mod vector;
mod vector_build;
mod version_cleanup;
mod vshard_departure;

pub use array_sync::array_snapshot_buffer_poisoned;
pub use audit::{
    audit_flush_not_persisted, audit_prune_not_applied, audit_wal_append_failed,
    audit_wal_not_truncated, security_bus_lagged, security_bus_rows_not_recorded,
};
pub use boot_judge::{redo_boundary_missing, redo_event_source_unknown};
pub use calvin_frozen::calvin_frozen_reply_store_failed;
pub use catalog::{
    catalog_apply_orphan_row, consumer_group_offsets_retained, metadata_apply_wedged,
    permission_tree_source_reload_failed, purge_log_prune_not_proposed, registry_row_unread,
    synonym_group_not_applied,
};
pub use change_feed::{change_journal_failed, change_journal_halted, change_run_rejected};
pub use columnar::{
    columnar_segment_corrupt, quarantine_record_evicted, timeseries_flush_not_installed,
    timeseries_idle_flush_failed, timeseries_partition_unreadable,
};
pub use continuous_agg::{continuous_aggregate_not_applied, continuous_aggregate_state_fault};
pub use crdt::{
    constraint_install_deferred, crdt_dead_letter_not_enqueued, crdt_dead_letter_not_restored,
    crdt_dead_letter_not_stored, history_compaction_not_applied,
};
pub use crs::{custom_crs_set_digest_unencoded, custom_crs_set_not_applied};
pub use cut_barrier::cut_barrier_not_placed;
pub use data_plane::{
    calvin_apply_halted, calvin_completion_timeout, calvin_stage_refused_internal,
    data_plane_core_fail_stopped, data_plane_response_lost, data_plane_responses_lost,
    redo_note_misnamed, vector_payload_undecodable,
};
pub use event_image::{strict_row_image_unrendered, timeseries_row_image_undecodable};
pub use held_entry::{apply_panicked, held_entry_debt_not_recorded, redo_entry_malformed};
pub use index_rebuild::{
    DocIndexStepTarget, IndexRebuildTarget, TextIndexStepTarget, doc_index_step_deferred,
    index_rebuild_not_installed, text_index_step_owed,
};
pub use index_rollback::index_rollback_failed;
pub use ingest::{
    ilp_invalid_utf8_drop, ilp_killed_session_lines_refused, ilp_line_read_drop,
    wal_catchup_record_misnamed,
};
pub use install_fence::{stored_collection_name_malformed, stream_key_undeclared};
pub use kv_expiry::kv_reap_entry_unusable;
pub use lease::{
    ddl_cleanup_not_completed, descriptor_drain_not_ended, descriptor_lease_not_renewed,
    descriptor_lease_release_dropped,
};
pub use mirror::{mirror_link_stopped, mirror_status_unread};
pub use outcome_floor::{write_window_held, write_window_leaked};
pub use quota::{
    quota_row_invalid, quota_row_undecodable, quota_row_write_failed, quota_scope_purge_incomplete,
    quota_scope_replay_aborted, scope_quota_not_installed,
};
pub use raft_apply::{
    calvin_barrier_log_store_failed, calvin_left_state_not_forgotten, raft_entries_reapplied,
    raft_entry_reapplied,
};
pub use read_cut::ordinal_reservation_leaked;
pub use recovery::{
    batch_insert_without_surrogates, fts_index_update_failed, orphaned_index_entry_after_delete,
    strict_row_undecodable, wal_archival_failed_truncation_held, write_acked_without_durability,
};
pub use redo_stream::{
    redo_abandon_given_up, redo_changes_unstaged, redo_snapshot_debt_not_recorded,
    redo_stream_lost_here,
};
pub use retention::{retention_autowire_orphaned, sequence_restart_failed};
pub use shared::entry_kind;
pub use spill::spill_cleanup_failed;
pub use storage_bytes::{
    storage_bytes_residue, storage_bytes_sample_failed, storage_bytes_underflow,
    storage_share_peer_skipped,
};
pub use sync_frame::{sync_frame_body_undecodable, sync_frame_undecodable};
pub use vector::vector_index_not_applied;
pub use vector_build::{
    VectorBuildTarget, vector_build_failed, vector_builder_disconnected,
    vector_builder_spawn_failed, vector_codec_not_built, vector_rebuild_unreadable,
};
pub use version_cleanup::{history_charge_stale, version_cleanup_failed};
pub use vshard_departure::vshard_departure_purge_failed;
