// SPDX-License-Identifier: BUSL-1.1

//! `impl SqlCatalog for OriginCatalog` — relation/collection/array lookups.

use nodedb_cluster::{DescriptorId, DescriptorKind};
use nodedb_sql::{
    SqlCatalog, SqlCatalogError,
    types::{ArrayCatalogView, CollectionInfo},
};

use super::adapter::OriginCatalog;
use super::type_convert::convert_collection_type;

impl SqlCatalog for OriginCatalog {
    fn is_describing(&self) -> bool {
        self.describing
    }

    /// The built-in registry plus the user-defined CRSs of this catalog.
    fn crs_context(&self) -> nodedb_crs::CrsContext<'_> {
        crate::control::crs_context::catalog_crs_context(self.credentials.catalog())
    }

    fn session_context(&self) -> nodedb_sql::SessionEvalContext {
        let catalog = self.credentials.catalog();
        let current_database = catalog
            .get_database_name_by_id(self.database_id)
            .ok()
            .flatten()
            .unwrap_or_else(|| "default".to_owned());
        let stored_udfs: Vec<_> = catalog
            .load_functions_for_tenant(self.tenant_id)
            .unwrap_or_default()
            .into_iter()
            .filter(|f| {
                f.database_id == self.database_id
                    && matches!(
                        f.language,
                        crate::control::security::catalog::FunctionLanguage::Sql
                    )
            })
            .collect();
        if !stored_udfs.is_empty() {
            let mut versions = self
                .recorded_versions
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            for f in &stored_udfs {
                versions.record_unleased(
                    DescriptorId::new(
                        self.database_id.as_u64(),
                        self.tenant_id,
                        DescriptorKind::Function,
                        f.name.clone(),
                    ),
                    crate::control::planner::descriptor_set::DescriptorStamp::version_only(
                        f.descriptor_version.max(1),
                    ),
                );
            }
        }
        let udfs = stored_udfs
            .into_iter()
            .map(|f| nodedb_sql::catalog::UserFunctionDef {
                name: f.name,
                params: f.parameters.into_iter().map(|p| p.name).collect(),
                body_sql: f.compiled_body_sql.unwrap_or(f.body_sql),
            })
            .collect();
        nodedb_sql::resolver::udf::set_active_user_functions(udfs);
        nodedb_sql::SessionEvalContext::default()
            .with_current_user(&self.current_user)
            .with_session_user(&self.session_user)
            .with_current_database(current_database)
            .with_client_encoding(&self.client_encoding)
            .with_backend_pid(self.backend_pid)
            .with_jwt_claims(self.jwt_claims.clone())
    }

    /// Resolve any relation name to planner metadata. Catalog tables
    /// (pg_class, information_schema.*, _system.*, etc.) are returned
    /// directly from the static schema registry without a catalog round-trip.
    /// All other names fall through to `get_collection`.
    fn resolve_relation(
        &self,
        _database_id: nodedb_types::DatabaseId,
        name: &str,
    ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
        if let Some(info) =
            crate::control::server::pgwire::catalog::schema::catalog_collection_info(name)
        {
            return Ok(Some(info));
        }
        self.get_collection(_database_id, name)
    }

    fn get_collection(
        &self,
        _database_id: nodedb_types::DatabaseId,
        name: &str,
    ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
        // Read through the local `SystemCatalog` redb. On cluster
        // followers, the `MetadataCommitApplier` has already
        // written the replicated record here via
        // `CatalogEntry::apply_to`, so a single read path works
        // for both single-node and cluster modes.
        //
        // Use `self.database_id` (the session-bound database) rather than
        // the `_database_id` parameter, which is always `DatabaseId::DEFAULT`
        // from the nodedb-sql planner. This enforces per-database namespace
        // isolation at plan time: a query in `db_alpha` cannot resolve a
        // collection that lives in `db_beta`.
        let catalog = self.credentials.catalog();
        let Some(stored) = catalog
            .get_collection(self.database_id, self.tenant_id, name)
            .ok()
            .flatten()
        else {
            // Collections, continuous aggregates, and streaming MVs share one
            // relation namespace.
            if let Some(info) = super::cagg_relation::continuous_aggregate_relation(
                catalog,
                self.database_id,
                self.tenant_id,
                name,
            )? {
                return Ok(Some(info));
            }
            return super::streaming_mv_relation::streaming_mv_relation(
                catalog,
                self.database_id,
                self.tenant_id,
                name,
            );
        };
        if !stored.is_active {
            // Soft-deleted: surface a distinct error so the pgwire
            // handler renders the UNDROP hint instead of "unknown
            // table". The window uses the default retention.
            let retention_expires_at_ns =
                crate::control::server::exchange::full_scan::deactivated_retention_expires_at_ns(
                    &stored,
                );
            return Err(SqlCatalogError::CollectionDeactivated {
                name: name.to_string(),
                retention_expires_at_ns,
            });
        }

        // Record the observed descriptor version so the caller
        // can use the resulting set as a per-descriptor plan
        // cache key. The set is drained via
        // `take_recorded_versions` once planning finishes.
        //
        // Version 0 is the pre-B.1 sentinel; we record it as 1
        // so the cache's freshness check uses the same floor
        // that the drain gate uses. If the descriptor later
        // stamps its first real version 1, the cache stays
        // valid; if it bumps to 2+, the cache correctly
        // invalidates.
        let descriptor_id = DescriptorId::new(
            self.database_id.as_u64(),
            self.tenant_id,
            DescriptorKind::Collection,
            stored.name.clone(),
        );
        let version = stored.descriptor_version.max(1);
        let index_descriptor_id = DescriptorId::new(
            self.database_id.as_u64(),
            self.tenant_id,
            DescriptorKind::Index,
            stored.name.clone(),
        );
        let index_epoch = self.credentials.catalog().collection_index_epoch(
            self.database_id.as_u64(),
            self.tenant_id,
            &stored.name,
        );
        {
            let mut guard = self
                .recorded_versions
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            guard.record(
                descriptor_id.clone(),
                crate::control::planner::descriptor_set::DescriptorStamp::new(
                    version,
                    stored.incarnation,
                ),
            );
            guard.record_unleased(
                index_descriptor_id,
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(index_epoch),
            );
        }

        // Drain observation: if a DDL is currently draining
        // this descriptor at the version we read, return
        // `RetryableSchemaChanged` so the pgwire handler's
        // retry loop re-plans. Without this check the planner
        // will compile a plan against a version that's about
        // to be retired, and only the post-plan lease acquisition
        // will notice — or (worse) it will succeed on first
        // holder because the drain finished right before the
        // refcount check. Catching it here keeps the common case
        // cheap; the acquisition sits inside the same retry unit
        // for the drain that starts after this read.
        //
        // Leases themselves are NOT acquired here.
        // The handler calls
        // `SharedState::acquire_plan_lease_scope` after
        // planning finishes (or after a cache hit returns a
        // pre-recorded version set), which increments
        // refcounts, performs a single raft acquire per
        // descriptor (on first-holder), and returns a
        // `QueryLeaseScope` the handler holds through execute.
        if let Some(drain) = &self.drain_tracker {
            let owners = drain.draining_owners(&descriptor_id, version);
            if !owners.is_empty() {
                return Err(SqlCatalogError::RetryableSchemaChanged {
                    descriptor: format!(
                        "collection {name}: {}",
                        crate::control::lease::drain_owner_list(&owners)
                    ),
                });
            }
        }

        let (engine, columns, primary_key) = convert_collection_type(&stored);
        let auto_tier = self.has_auto_tier(name);
        let indexes = stored
            .indexes
            .iter()
            .map(|i| nodedb_sql::types::IndexSpec {
                name: i.name.clone(),
                field: i.field.clone(),
                unique: i.unique,
                case_insensitive: i.case_insensitive,
                state: match i.state {
                    crate::control::security::catalog::IndexBuildState::Building => {
                        nodedb_sql::types::IndexState::Building
                    }
                    crate::control::security::catalog::IndexBuildState::Ready => {
                        nodedb_sql::types::IndexState::Ready
                    }
                },
                predicate: i.predicate.clone(),
            })
            .collect();
        // The overlay-aware listing makes a full-text index created earlier
        // in the same transaction visible here.
        let index_records = catalog
            .list_index_records_for_collection(
                self.database_id.as_u64(),
                self.tenant_id,
                &stored.name,
            )
            .map_err(|e| SqlCatalogError::Unreadable {
                relation: name.to_string(),
                detail: e.to_string(),
            })?;
        let text_indexes = Some(super::text_index_fields::text_index_fields(
            &index_records,
            &stored.name,
        ));
        let vector_indexes = Some(super::vector_index_specs::collect_vector_index_specs(
            catalog,
            self.database_id.as_u64(),
            self.tenant_id,
            &stored,
            &index_records,
        )?);

        Ok(Some(CollectionInfo {
            name: stored.name,
            engine,
            columns,
            primary_key,
            has_auto_tier: auto_tier,
            indexes,
            bitemporal: stored.bitemporal,
            primary: stored.primary,
            vector_primary: stored.vector_primary,
            partition_strategy: stored.partition_strategy,
            open_schema: CollectionInfo::open_schema_for(engine),
            text_indexes,
            vector_indexes,
        }))
    }

    /// The time key the collection stores, as `CREATE COLLECTION` designated
    /// it. A later `ALTER ADD COLUMN` cannot change it.
    fn timeseries_time_key(
        &self,
        _database_id: nodedb_types::DatabaseId,
        name: &str,
    ) -> std::result::Result<Option<String>, SqlCatalogError> {
        let stored = self
            .credentials
            .catalog()
            .get_collection(self.database_id, self.tenant_id, name)
            .map_err(|e| SqlCatalogError::Unreadable {
                relation: name.to_string(),
                detail: e.to_string(),
            })?;
        Ok(stored.and_then(|stored| {
            if let nodedb_types::CollectionType::Columnar(
                nodedb_types::columnar::ColumnarProfile::Timeseries { time_key, .. },
            ) = stored.collection_type
            {
                Some(time_key)
            } else {
                None
            }
        }))
    }

    fn resolve_regclass(
        &self,
        _database_id: nodedb_types::DatabaseId,
        _tenant_id: u64,
        name: &str,
    ) -> Option<i64> {
        let name = nodedb_sql::catalog::normalize_regclass_name(name)?;

        // Check system/catalog relation OIDs first.
        if let Some(&oid) = crate::control::server::pgwire::catalog::oid::SYSTEM_REL_OIDS
            .iter()
            .find(|(relation, _)| *relation == name)
            .map(|(_, oid)| oid)
        {
            return Some(oid);
        }

        // A hash-derived OID is stable only after catalog existence has been
        // established. Fabricating one for an unknown name makes regclass
        // predicates silently compare against a relation that does not exist.
        let stored = self
            .credentials
            .catalog()
            .get_collection(self.database_id, self.tenant_id, &name)
            .ok()
            .flatten()
            .filter(|stored| stored.is_active)?;

        // A folded regclass literal is a schema dependency like a scan of
        // the relation. Record it so dropping or altering the target invalidates
        // a cached physical plan that embeds its OID.
        let descriptor_id = DescriptorId::new(
            self.database_id.as_u64(),
            self.tenant_id,
            DescriptorKind::Collection,
            stored.name.clone(),
        );
        let index_descriptor_id = DescriptorId::new(
            self.database_id.as_u64(),
            self.tenant_id,
            DescriptorKind::Index,
            stored.name.clone(),
        );
        let index_epoch = self.credentials.catalog().collection_index_epoch(
            self.database_id.as_u64(),
            self.tenant_id,
            &stored.name,
        );
        {
            let mut guard = self
                .recorded_versions
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            guard.record(
                descriptor_id,
                crate::control::planner::descriptor_set::DescriptorStamp::new(
                    stored.descriptor_version.max(1),
                    stored.incarnation,
                ),
            );
            guard.record_unleased(
                index_descriptor_id,
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(index_epoch),
            );
        }

        Some(
            crate::control::server::pgwire::catalog::oid::stable_collection_oid(
                self.tenant_id,
                &name,
            ),
        )
    }

    /// Database and tenant come from the adapter's own scope, mirroring
    /// `resolve_regclass`; the trait's arguments are the caller's plan-time
    /// defaults and carry no session scope.
    fn sequence_nextval(
        &self,
        _database_id: nodedb_types::DatabaseId,
        _tenant_id: u64,
        name: &str,
    ) -> Result<i64, nodedb_sql::SqlError> {
        self.advance_sequence(name)
    }

    fn sequence_currval(
        &self,
        _database_id: nodedb_types::DatabaseId,
        _tenant_id: u64,
        name: &str,
    ) -> Result<i64, nodedb_sql::SqlError> {
        self.session_sequence_value(name)
    }

    fn sequence_setval(
        &self,
        _database_id: nodedb_types::DatabaseId,
        _tenant_id: u64,
        name: &str,
        value: i64,
    ) -> Result<i64, nodedb_sql::SqlError> {
        self.position_sequence(name, value)
    }

    fn resolve_regtype(&self, name: &str) -> Option<i64> {
        crate::control::server::pgwire::catalog::tables::pg_type::type_oid_map()
            .get(name)
            .copied()
    }

    fn lookup_array(&self, name: &str) -> Option<ArrayCatalogView> {
        use nodedb_array::schema::{ArraySchema, DimType as EDT};
        use nodedb_array::types::domain::DomainBound;
        use nodedb_sql::types_array::{ArrayAttrAst, ArrayDimAst, ArrayDimType, ArrayDomainBound};

        let entry = {
            // A poisoned lock still holds a consistent mirror: every writer
            // replaces whole entries. Every other reader recovers it too.
            let cat = self
                .array_catalog
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            cat.lookup_by_name_in_database(
                nodedb_types::TenantId::new(self.tenant_id),
                self.database_id,
                name,
            )?
        };
        // A plan built from this view (its georef, attrs, schema hash) is
        // cached against the array's version, so an ALTER, DROP, or
        // re-CREATE stops it matching.
        self.recorded_versions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .record_unleased(
                DescriptorId::new(
                    self.database_id.as_u64(),
                    self.tenant_id,
                    DescriptorKind::Array,
                    entry.name.clone(),
                ),
                crate::control::planner::descriptor_set::DescriptorStamp::new(
                    entry.catalog_version(),
                    entry.incarnation,
                ),
            );
        let schema: ArraySchema = zerompk::from_msgpack(&entry.schema_msgpack).ok()?;

        let dims = schema
            .dims
            .iter()
            .map(|d| ArrayDimAst {
                name: d.name.clone(),
                dtype: match d.dtype {
                    EDT::Int64 => ArrayDimType::Int64,
                    EDT::Float64 => ArrayDimType::Float64,
                    EDT::TimestampMs => ArrayDimType::TimestampMs,
                    EDT::String => ArrayDimType::String,
                },
                lo: bound_engine_to_ast(&d.domain.lo),
                hi: bound_engine_to_ast(&d.domain.hi),
            })
            .collect();

        let attrs = schema
            .attrs
            .iter()
            .map(|a| ArrayAttrAst {
                name: a.name.clone(),
                dtype: crate::control::planner::sql_plan_convert::array_convert::sql_attr_type(
                    a.dtype,
                ),
                nullable: a.nullable,
                meta: crate::control::array_catalog::attr_meta::meta_ast(&a.meta),
            })
            .collect();

        let tile_extents = schema.tile_extents.iter().map(|n| *n as i64).collect();

        // Closure-local helper.
        fn bound_engine_to_ast(b: &DomainBound) -> ArrayDomainBound {
            match b {
                DomainBound::Int64(v) => ArrayDomainBound::Int64(*v),
                DomainBound::Float64(v) => ArrayDomainBound::Float64(*v),
                DomainBound::TimestampMs(v) => ArrayDomainBound::TimestampMs(*v),
                DomainBound::String(v) => ArrayDomainBound::String(v.clone()),
            }
        }

        let georef = crate::control::array_catalog::georef::georef_ast(&schema);
        Some(ArrayCatalogView {
            name: schema.name,
            dims,
            attrs,
            tile_extents,
            georef,
        })
    }
}
