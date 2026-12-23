// SPDX-License-Identifier: BUSL-1.1

//! Black-box recorder wiring for capture sites outside the WAL. One report
//! per root cause, filed at the detecting site, never re-emitted. This
//! crate hosts the recorder (`bootstrap::diagnostics` calls `faultbox::init`),
//! so these entry points are unconditional — no feature gate, no fallback.

mod context;
mod recording;

pub use context::{DATABASE_SCOPE, IlpFlushOutcome, LostResponseWrite, TENANT_SCOPE};
pub use recording::{
    DocIndexStepTarget, IndexRebuildTarget, TextIndexStepTarget, VectorBuildTarget, apply_panicked,
    array_snapshot_buffer_poisoned, audit_flush_not_persisted, audit_prune_not_applied,
    audit_wal_append_failed, audit_wal_not_truncated, batch_insert_without_surrogates,
    calvin_apply_halted, calvin_barrier_log_store_failed, calvin_completion_timeout,
    calvin_frozen_reply_store_failed, calvin_left_state_not_forgotten,
    calvin_stage_refused_internal, catalog_apply_orphan_row, change_journal_failed,
    change_journal_halted, change_run_rejected, columnar_segment_corrupt,
    constraint_install_deferred, consumer_group_offsets_retained, continuous_aggregate_not_applied,
    continuous_aggregate_state_fault, crdt_dead_letter_not_enqueued, crdt_dead_letter_not_restored,
    crdt_dead_letter_not_stored, custom_crs_set_digest_unencoded, custom_crs_set_not_applied,
    cut_barrier_not_placed, data_plane_core_fail_stopped, data_plane_response_lost,
    data_plane_responses_lost, ddl_cleanup_not_completed, descriptor_drain_not_ended,
    descriptor_lease_not_renewed, descriptor_lease_release_dropped, doc_index_step_deferred,
    entry_kind, fts_index_update_failed, held_entry_debt_not_recorded, history_charge_stale,
    history_compaction_not_applied, ilp_invalid_utf8_drop, ilp_killed_session_lines_refused,
    ilp_line_read_drop, index_rebuild_not_installed, index_rollback_failed, kv_reap_entry_unusable,
    metadata_apply_wedged, mirror_link_stopped, mirror_status_unread, ordinal_reservation_leaked,
    orphaned_index_entry_after_delete, permission_tree_source_reload_failed,
    purge_log_prune_not_proposed, quarantine_record_evicted, quota_row_invalid,
    quota_row_undecodable, quota_row_write_failed, quota_scope_purge_incomplete,
    quota_scope_replay_aborted, raft_entries_reapplied, raft_entry_reapplied,
    redo_abandon_given_up, redo_boundary_missing, redo_changes_unstaged, redo_entry_malformed,
    redo_event_source_unknown, redo_note_misnamed, redo_snapshot_debt_not_recorded,
    redo_stream_lost_here, registry_row_unread, retention_autowire_orphaned,
    scope_quota_not_installed, security_bus_lagged, security_bus_rows_not_recorded,
    sequence_restart_failed, spill_cleanup_failed, storage_bytes_residue,
    storage_bytes_sample_failed, storage_bytes_underflow, storage_share_peer_skipped,
    stored_collection_name_malformed, stream_key_undeclared, strict_row_image_unrendered,
    strict_row_undecodable, sync_frame_body_undecodable, sync_frame_undecodable,
    synonym_group_not_applied, text_index_step_owed, timeseries_flush_not_installed,
    timeseries_idle_flush_failed, timeseries_partition_unreadable,
    timeseries_row_image_undecodable, vector_build_failed, vector_builder_disconnected,
    vector_builder_spawn_failed, vector_codec_not_built, vector_index_not_applied,
    vector_payload_undecodable, vector_rebuild_unreadable, version_cleanup_failed,
    vshard_departure_purge_failed, wal_archival_failed_truncation_held,
    wal_catchup_record_misnamed, write_acked_without_durability, write_window_held,
    write_window_leaked,
};
