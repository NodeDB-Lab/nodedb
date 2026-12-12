// SPDX-License-Identifier: Apache-2.0

//! Collection and column metadata types for query planning.

use nodedb_types::text_search::TextColumnFault;

use super::query::EngineType;
use crate::types_expr::SqlDataType;

/// Metadata about a collection for query planning.
#[derive(Debug, Clone)]
pub struct CollectionInfo {
    pub name: String,
    pub engine: EngineType,
    pub columns: Vec<ColumnInfo>,
    pub primary_key: Option<String>,
    pub has_auto_tier: bool,
    /// Secondary indexes available for planner rewrites. Populated by the
    /// catalog adapter from `StoredCollection.indexes`. `Building` entries
    /// are included so the planner can see them but MUST be skipped when
    /// choosing an index lookup — only `Ready` indexes back query rewrites.
    pub indexes: Vec<IndexSpec>,
    /// When `true`, this collection stores every write as an immutable
    /// version keyed by its system time. Enables `FOR SYSTEM_TIME AS OF`
    /// and `FOR VALID_TIME` queries. Only meaningful for document engines
    /// today; other engines ignore this flag.
    pub bitemporal: bool,
    /// Primary engine hint from the catalog.
    pub primary: nodedb_types::PrimaryEngine,
    /// Vector-primary configuration. `Some` only when
    /// `primary == PrimaryEngine::Vector`.
    pub vector_primary: Option<nodedb_types::VectorPrimaryConfig>,
    /// How this collection's rows are distributed across vShards.
    ///
    /// Authoritative per-collection partition metadata. Future routing layers
    /// read this instead of inferring distribution from engine type.
    pub partition_strategy: nodedb_types::PartitionStrategy,
    /// Whether a name outside `columns` resolves in this relation.
    ///
    /// A stored collection derives it from its engine. A synthesized relation
    /// sets it independently: a derived, LATERAL, or CTE alias is closed when
    /// its projection list is inferable, open only when it is `*` over an open
    /// source. `pg_catalog` relations are open because NodeDB models a subset
    /// of the columns clients ask for.
    pub open_schema: bool,
    /// The full-text index declarations a text read checks.
    ///
    /// `Some` when the catalog reports them: a text read then needs a ready
    /// full-text index covering its field. The Origin catalog adapter always
    /// reports them for a stored collection. `None` for a relation with no
    /// such report: a synthesized relation, or a catalog that tracks no text
    /// index state. The planner then leaves the check to execution.
    pub text_indexes: Option<TextIndexFields>,
    /// Vector indexes declared for this collection (`CREATE VECTOR INDEX`,
    /// `vector_primary`, or `VECTOR(dim, metric)` schema fields).
    ///
    /// `Some` when the catalog reports them (including empty `vec![]` when a
    /// collection has no vector index). `None` for catalogs or synthesized
    /// relations that do not track vector index metadata.
    pub vector_indexes: Option<Vec<VectorIndexSpec>>,
}

/// Vector index metadata surfaced to the SQL planner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorIndexSpec {
    /// Indexed column name, or `""` for a collection-level index.
    pub field: String,
    /// Configured distance metric for this index.
    pub metric: nodedb_types::vector_distance::DistanceMetric,
    /// Declared vector dimension (`0` when unspecified).
    pub dim: usize,
}

/// The fields a collection's full-text indexes cover, by build state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TextIndexFields {
    /// Fields a ready full-text index covers. Only these serve reads.
    pub ready: Vec<String>,
    /// Fields a building full-text index covers and no ready index covers.
    pub building: Vec<String>,
}

impl TextIndexFields {
    /// Why a full-text read of `field` cannot run, or `None` when a ready
    /// index serves it. A `None` field reads the whole document, which any
    /// ready index serves.
    pub fn read_fault(&self, field: Option<&str>) -> Option<TextColumnFault> {
        let (ready, building) = match field {
            None => (!self.ready.is_empty(), !self.building.is_empty()),
            Some(name) => (
                self.ready.iter().any(|f| f == name),
                self.building.iter().any(|f| f == name),
            ),
        };
        if ready {
            None
        } else if building {
            Some(TextColumnFault::IndexBuilding)
        } else {
            Some(TextColumnFault::NotIndexed)
        }
    }
}

impl CollectionInfo {
    /// The openness a stored collection on `engine` carries.
    pub fn open_schema_for(engine: EngineType) -> bool {
        crate::engine_rules::resolve_engine_rules(engine).accepts_undeclared_columns()
    }

    /// True when every row stores `_ts_system`, `_ts_valid_from` and
    /// `_ts_valid_until` at positions 0 to 2, ahead of `columns`.
    pub fn stores_bitemporal_columns(&self) -> bool {
        self.bitemporal
            && crate::engine_rules::resolve_engine_rules(self.engine).stores_bitemporal_columns()
    }

    /// The field a read row carries the stored key under, when that field
    /// is not the key column's own name.
    pub fn row_key_field(&self) -> Option<&'static str> {
        crate::engine_rules::resolve_engine_rules(self.engine).row_key_field()
    }

    /// Return the single declared `VECTOR` column name on this collection, if
    /// there is exactly one.
    fn single_declared_vector_field(&self) -> Option<&str> {
        let mut iter = self
            .columns
            .iter()
            .filter(|c| matches!(c.data_type, SqlDataType::Vector(_)))
            .map(|c| c.name.as_str());
        match (iter.next(), iter.next()) {
            (Some(only), None) => Some(only),
            _ => None,
        }
    }

    /// Whether `field` is covered by a declared vector index on this
    /// collection.
    ///
    /// Returns `None` when vector index metadata is absent (`vector_indexes` is
    /// `None` and not `vector_primary`), allowing planner callers to leave
    /// index existence to execution.
    pub fn has_vector_index(&self, field: &str) -> Option<bool> {
        if let Some(vp) = &self.vector_primary
            && (field.is_empty() || vp.vector_field == field)
        {
            return Some(true);
        }
        let specs = self.vector_indexes.as_ref()?;
        if field.is_empty() {
            return Some(!specs.is_empty());
        }
        Some(specs.iter().any(|v| {
            v.field == field || (v.field.is_empty() && self.default_vector_field_is(field))
        }))
    }

    /// Whether `field` is the column a collection-level vector index (one
    /// with no field name) covers: `embedding`, or the one declared `VECTOR`
    /// column. Any other name has no index of its own.
    fn default_vector_field_is(&self, field: &str) -> bool {
        field == "embedding" || self.single_declared_vector_field() == Some(field)
    }

    /// Configured distance metric for `field`, checked in priority order:
    /// matching field index, collection-level (`""`) index, `vector_primary`,
    /// or single declared `VECTOR` column.
    pub fn vector_index_metric(
        &self,
        field: &str,
    ) -> Option<nodedb_types::vector_distance::DistanceMetric> {
        if let Some(specs) = &self.vector_indexes {
            if !field.is_empty()
                && let Some(spec) = specs.iter().find(|v| v.field == field)
            {
                return Some(spec.metric);
            }
            if let Some(spec) = specs.iter().find(|v| v.field.is_empty()) {
                return Some(spec.metric);
            }
            if field.is_empty()
                && let Some(only) = self.single_declared_vector_field()
                && let Some(spec) = specs.iter().find(|v| v.field == only)
            {
                return Some(spec.metric);
            }
        }
        if let Some(vp) = &self.vector_primary
            && (field.is_empty() || vp.vector_field == field)
        {
            return Some(vp.metric);
        }
        None
    }
}

/// Secondary index metadata surfaced to the SQL planner.
#[derive(Debug, Clone)]
pub struct IndexSpec {
    pub name: String,
    /// Canonical field path (`$.email`, `$.user.name`, or plain column name
    /// for strict documents — the catalog layer stores them uniformly).
    pub field: String,
    pub unique: bool,
    pub case_insensitive: bool,
    /// Build state. Only `Ready` indexes drive query rewrites.
    pub state: IndexState,
    /// Partial-index predicate as raw SQL text (`WHERE <expr>` body
    /// without the keyword), or `None` for full indexes. The planner
    /// uses this to reject rewrites whose WHERE clause doesn't entail
    /// the predicate — matching against such a partial index would
    /// omit rows the index didn't cover.
    pub predicate: Option<String>,
}

/// Planner-facing index state. Mirrors the catalog variant but lives here
/// so the SQL crate doesn't depend on `nodedb` internals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexState {
    Building,
    Ready,
}

/// Metadata about a single column.
#[derive(Debug, Clone)]
pub struct ColumnInfo {
    pub name: String,
    pub data_type: SqlDataType,
    pub nullable: bool,
    pub is_primary_key: bool,
    /// Default value expression (e.g. "UUID_V7", "ULID", "NANOID(10)", "0", "'active'").
    pub default: Option<String>,
    /// Raw type string as stored in the catalog (e.g. `"JSON"`, `"TEXT"`, `"FLOAT64"`).
    /// `None` for columns synthesized by the planner (e.g. auto-injected `id`).
    /// Columnar INSERT converters use this to reconstruct the exact `ColumnType`
    /// so JSON / Geometry / UUID columns are not incorrectly inferred as String.
    /// Write coercion reads a `VECTOR(dim)` declaration from it on a column
    /// whose `data_type` advertises text.
    pub raw_type: Option<String>,
    /// Declared width of an integer column, resolved once from the catalog at
    /// adapter-construction time. `None` for non-integer columns and for
    /// integer columns whose declared type carried no width.
    ///
    /// This is deliberately a resolved [`IntWidth`] rather than another raw
    /// string: it is read on both the write path (range validation) and the
    /// read path (`RowDescription` OID and binary payload width), and those
    /// two must agree exactly. Resolving once at the catalog boundary is what
    /// makes disagreement unrepresentable.
    pub int_width: Option<nodedb_types::columnar::IntWidth>,
    /// Declared width of a floating-point column, resolved once from the
    /// catalog at adapter-construction time. `None` for non-float columns and
    /// for float columns whose declared type the catalog never recorded.
    ///
    /// The float analogue of [`ColumnInfo::int_width`], and resolved from the
    /// same source. Read on the read path to select the `RowDescription` OID
    /// (700 vs 701) and the binary payload width (4 vs 8 bytes), and read on
    /// the write path by `check_declared_float_ranges` — but only for the
    /// narrower failure mode a float has: narrowing an `f64` to `f32` rounds
    /// rather than wraps (PostgreSQL accepts-and-rounds a `double` literal
    /// into a `real` column, and so does nodedb), so only a finite value
    /// that would overflow to infinity is rejected, not the full out-of-range
    /// check `int_width` gets.
    pub float_width: Option<nodedb_types::columnar::FloatWidth>,
}
