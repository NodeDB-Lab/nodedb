// SPDX-License-Identifier: BUSL-1.1

//! `SharedState::open` — production constructor loading from disk.

use std::sync::Arc;

use nodedb_types::config::TuningConfig;

use crate::wal::WalManager;

use super::handles::DataPlaneHandles;
use crate::control::state::SharedState;
use crate::control::state::init_assemble_parts::{
    AssembleParts, AuthInputs, BusParts, CoreParts, RegistryParts, StoreParts,
};

impl SharedState {
    /// Create shared state with persistent credential store (for production).
    ///
    /// `is_cluster` is the static, deployment-time choice (from
    /// `config.cluster.is_some()` — presence of a `[cluster]` section,
    /// not seed-list length) between `Local` and `Cluster`
    /// surrogate-registry mode — see `SurrogateRegistryMode`.
    pub fn open(
        handles: DataPlaneHandles,
        wal: Arc<WalManager>,
        catalog_path: &std::path::Path,
        config: super::open_config::OpenConfig<'_>,
        tuning: TuningConfig,
        is_cluster: bool,
        governor: Arc<nodedb_mem::MemoryGovernor>,
    ) -> crate::Result<Arc<Self>> {
        let DataPlaneHandles {
            dispatcher,
            quiesce,
            array_catalog,
            system_metrics,
        } = handles;
        let super::open_config::OpenConfig {
            auth: auth_config,
            egress,
            max_active_sessions,
            emergency: emergency_settings,
        } = config;
        let remote_sources =
            crate::control::security::egress::RemoteSources::new(egress).map_err(|e| {
                crate::Error::Config {
                    detail: format!("outbound HTTP client: {e}"),
                }
            })?;
        let super::bootstrap::ProdBootstrap {
            credentials,
            producer_registry,
            api_keys,
            roles,
            permissions,
            blacklist,
            trigger_registry,
            stream_registry,
            group_registry,
            schedule_registry,
            synonym_registry,
            custom_type_registry,
            retention_policy_registry,
            alert_registry,
            alert_hysteresis,
            ep_topic_registry,
            mv_registry,
            sequence_registry,
            rls_store,
            redaction_store,
            shared_audit,
            database_registry,
            surrogate_registry_handle,
            surrogate_assigner,
            permission_cache,
            shutdown,
            loop_registry,
            startup_gate,
            prod_session_registry,
            si_bus,
            uc_bus,
            bus_consumer_handle,
        } = super::bootstrap::run(
            &wal,
            catalog_path,
            auth_config,
            is_cluster,
            max_active_sessions,
        )?;

        let super::auth_parts::AuthParts {
            metering_config,
            rate_limit_config,
            siem,
            risk_scorer,
            escalation,
            tls_policy,
            auth_users,
            scope_grants,
            quota_manager,
        } = super::auth_parts::build(auth_config, &remote_sources, &credentials, &shared_audit)?;

        let super::stores::DiskStores {
            data_dir,
            array_sync_op_log,
            array_ack_registry,
            array_snapshot_store,
            array_sync_schemas,
            array_subscriber_cursors,
            offset_store,
            job_history,
            mv_persistence,
        } = super::stores::open_disk_stores(catalog_path)?;
        let super::stores::SecurityStores {
            orgs,
            scope_defs,
            usage_counter,
            usage_store,
            auth_api_keys,
            impersonation,
            emergency,
            auth_metrics,
            ceilings,
        } = super::stores::security_stores_with_catalog(
            &metering_config,
            credentials.catalog(),
            &emergency_settings,
        )?;
        let super::stores::SessionControls {
            rate_limiter,
            session_handles,
        } = super::stores::session_controls(auth_config, &rate_limit_config);

        let state = Self::assemble(AssembleParts {
            core: CoreParts {
                dispatcher,
                wal,
                quiesce,
                array_catalog,
                system_metrics,
                governor,
                tuning,
                credentials,
                shutdown,
                loop_registry,
                startup_gate,
                shuffle_dir: data_dir.clone(),
                data_dir,
                test_state_dir: None,
            },
            registries: RegistryParts {
                api_keys,
                roles,
                permissions,
                blacklist,
                rls: rls_store,
                redaction: redaction_store,
                trigger_registry,
                stream_registry,
                group_registry,
                schedule_registry,
                synonym_registry,
                custom_type_registry,
                retention_policy_registry,
                alert_registry,
                alert_hysteresis,
                ep_topic_registry,
                mv_registry,
                sequence_registry,
                database_registry,
                surrogate_registry: surrogate_registry_handle,
                surrogate_assigner,
                producer_registry,
            },
            buses: BusParts {
                audit: shared_audit,
                session_registry: prod_session_registry,
                si_bus,
                uc_bus,
                bus_consumer_handle,
                permission_cache,
            },
            auth: AuthInputs {
                metering_config,
                siem,
                risk_scorer,
                escalation,
                tls_policy,
                auth_users,
                scope_grants,
                quota_manager,
                rate_limiter,
                session_handles,
                remote_sources,
                audit_retention_days: auth_config.audit_retention_days,
                audit_max_entries: auth_config.audit_max_entries,
                idle_timeout_secs: auth_config.idle_timeout_secs,
                session_absolute_timeout_secs: auth_config.session_absolute_timeout_secs,
                ddl_authorization: auth_config.ddl_authorization,
            },
            stores: StoreParts {
                orgs,
                scope_defs,
                usage_counter,
                usage_store,
                auth_api_keys,
                impersonation,
                emergency,
                auth_metrics,
                ceilings,
                array_sync_op_log,
                array_ack_registry,
                array_snapshot_store,
                array_sync_schemas,
                array_subscriber_cursors,
                offset_store,
                job_history,
                mv_persistence,
            },
        })?;

        crate::control::security::emergency_latch::refresh_enrollment(&state, true);
        if state.emergency.boot_override() {
            state.audit_record(
                crate::control::security::audit::AuditEvent::AdminAction,
                None,
                "boot",
                &format!(
                    "{}=1: this boot ignores the stored emergency lockdown",
                    super::stores::IGNORE_LOCKDOWN_ENV
                ),
            );
        }
        crate::event::topic::hydrate_topic_buffers(&state)?;
        super::post_init::hydrate_caches(&state)?;
        crate::control::cluster::metadata_applier::seed_host_tables(&state)?;
        super::post_init::spawn_array_gc(&state);

        Ok(state)
    }
}

#[cfg(test)]
#[path = "open_tests.rs"]
mod tests;
