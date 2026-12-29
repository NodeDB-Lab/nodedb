// SPDX-License-Identifier: BUSL-1.1

//! Planner-authoritative output schema types, plus the type mapping from the
//! planner's `SqlDataType` to the response shaper's wire-facing `DdlColType`.
//!
//! The planner builds one [`OutputSchema`] per statement. Every protocol
//! hands it to the response shaper once per result.

/// One output column of a resolved query, as known by the planner.
///
/// `display_name` is the client-facing column label; `lookup_key` is the key
/// used to find the value in the flat row object emitted by the Data Plane
/// (for qualified `table.column` refs this is the full dot-joined form the
/// join executor prefixes). `ty` is the column's resolved type.
#[derive(Clone, Debug)]
pub struct OutputColumn {
    pub display_name: String,
    pub lookup_key: String,
    pub ty: super::types::DdlColType,
}

/// A SELECT-list column the Control Plane computes per output row after
/// the Data Plane returns the rows. `expr` is the bridge form; sequence
/// accessor calls inside it are resolved against the session's registry.
#[derive(Debug, Clone)]
pub struct CpComputedColumn {
    /// The output name the evaluated value is written under.
    pub alias: String,
    /// The expression to evaluate against the flat row.
    pub expr: crate::bridge::expr_eval::SqlExpr,
}

/// The authoritative output schema of a query, resolved by the planner.
///
/// `columns` is the ordered projected column list. `is_star` marks a
/// projection with a `*`. `star` places each `*` among the columns.
/// `cp_computed` lists the columns the response shaper evaluates on the
/// Control Plane before the projection runs. Each one also appears in
/// `columns` under its alias. `declared_key` decides the column a scan row's
/// identity renders under (see [`OutputSchema::identity_column`]).
#[derive(Clone, Debug, Default)]
pub struct OutputSchema {
    pub columns: Vec<OutputColumn>,
    pub is_star: bool,
    /// The span of `columns` each `*` announces, and the row keys it reaches.
    pub star: super::star_layout::StarLayout,
    pub cp_computed: Vec<CpComputedColumn>,
    /// The scanned collection's declared key column. `None` when the plan
    /// reads no collection with a declared key: the identity then renders
    /// under the implicit `id`.
    pub declared_key: Option<String>,
}

impl OutputSchema {
    /// The column a scan row's identity renders under: the declared key,
    /// else the implicit `id`.
    pub fn identity_column(schema: Option<&OutputSchema>) -> &str {
        schema
            .and_then(|s| s.declared_key.as_deref())
            .unwrap_or(nodedb_types::DEFAULT_IDENTITY_COLUMN)
    }
}

/// Maps the planner's resolved SQL column type to the response shaper's
/// protocol-neutral wire type.
///
/// `Decimal` is `Numeric`, `Uuid` is `Uuid`, and a `Vector` is a `float4`
/// array, because a vector stores `f32` elements. `Json` is `Json`: its
/// cells render as JSON text. `Geometry` and an undeclared type are `Text`.
pub fn sql_data_type_to_ddl_col_type(
    ty: &nodedb_sql::types_expr::SqlDataType,
) -> super::types::DdlColType {
    use super::types::DdlColType;
    use nodedb_sql::types_expr::SqlDataType;

    match ty {
        SqlDataType::Int64 => DdlColType::Int8,
        SqlDataType::Float64 => DdlColType::Float8,
        SqlDataType::String => DdlColType::Text,
        SqlDataType::Bool => DdlColType::Bool,
        SqlDataType::Bytes => DdlColType::Bytea,
        SqlDataType::Timestamp => DdlColType::Timestamp,
        SqlDataType::Timestamptz => DdlColType::Timestamptz,
        SqlDataType::Decimal(_) => DdlColType::Numeric,
        SqlDataType::Uuid => DdlColType::Uuid,
        SqlDataType::Vector(_) => DdlColType::Float4Array,
        SqlDataType::Json => DdlColType::Json,
        // Geometry renders as GeoJSON text; Duration renders as PG interval text.
        SqlDataType::Geometry | SqlDataType::Duration => DdlColType::Text,
        // No declared type at all; the column resolves by name only.
        SqlDataType::Unknown => DdlColType::Text,
    }
}

/// Like [`sql_data_type_to_ddl_col_type`], but narrows the result to the
/// column's declared numeric width — `Int8` to the declared
/// [`IntWidth`](nodedb_types::columnar::IntWidth), `Float8` to the declared
/// [`FloatWidth`](nodedb_types::columnar::FloatWidth) — when the catalog
/// recorded one.
///
/// # Why only `Int8` and `Float8` are narrowed
///
/// `SqlDataType::Int64` is the single planner-facing type for every integer
/// width — `SMALLINT`/`INT2`, `INTEGER`/`INT4`, and `BIGINT`/`INT8` all resolve
/// to it — and `SqlDataType::Float64` is likewise the single type for every
/// float width, with `REAL`/`FLOAT4` and `DOUBLE`/`FLOAT8`/`FLOAT` all
/// resolving to it (see `catalog_adapter::type_convert::parse_type_str` and
/// `nodedb_types::columnar::ColumnType::from_str`). nodedb's storage —
/// columnar, strict, and kv alike — always keeps integers as a full `i64` and
/// floats as a full `f64`. The declared width therefore carries no storage
/// meaning; it is authoritative for the wire contract: a client that declared
/// `SMALLINT` expects OID 21 and, in binary format, exactly two bytes, and one
/// that declared `REAL` expects OID 700 and exactly four. Silently widening
/// every integer to `BIGINT`'s OID 20, or every float to `double precision`'s
/// OID 701, breaks ORMs and typed client libraries that trust the advertised
/// OID. Every other `SqlDataType` variant passes through
/// unchanged with both widths ignored — there is no other wire-ambiguous case
/// to resolve.
///
/// # Why this takes resolved widths rather than a type string
///
/// One function resolves both numeric families so no call site can thread a
/// declared width for one and forget the other. Both widths are resolved once
/// at the catalog boundary by `catalog_adapter::type_convert` from the same
/// `fields` entries that catalog introspection (`\d`) reads, so the two
/// descriptions of a column's type cannot disagree.
///
/// For integers the resolved width is *also* enforced on the write path
/// (`nodedb_sql::planner::dml_helpers::check_declared_int_ranges`), because
/// narrowing an out-of-range `i64` wraps. Floats have no write-path
/// counterpart: narrowing rounds rather than wraps, and PostgreSQL itself
/// accepts-and-rounds a `double` literal into a `real` column. The one float
/// failure mode — a finite `f64` beyond `f32`'s range overflowing to infinity
/// — is caught at encode time by the pgwire shape encoder.
///
/// A `None` width means the catalog has no record of the declared type (for
/// example a planner-synthesized column) and leaves the base `Int8` / `Float8`
/// — the widest, and so the only lossless, fallback.
pub fn sql_data_type_to_ddl_col_type_with_width(
    ty: &nodedb_sql::types_expr::SqlDataType,
    int_width: Option<nodedb_types::columnar::IntWidth>,
    float_width: Option<nodedb_types::columnar::FloatWidth>,
) -> super::types::DdlColType {
    use super::types::DdlColType;
    use nodedb_types::columnar::{FloatWidth, IntWidth};

    let base = sql_data_type_to_ddl_col_type(ty);

    if let (DdlColType::Int8, Some(width)) = (base, int_width) {
        return match width {
            IntWidth::I16 => DdlColType::Int2,
            IntWidth::I32 => DdlColType::Int4,
            IntWidth::I64 => DdlColType::Int8,
        };
    }

    if let (DdlColType::Float8, Some(width)) = (base, float_width) {
        return match width {
            FloatWidth::F32 => DdlColType::Float4,
            FloatWidth::F64 => DdlColType::Float8,
        };
    }

    base
}

#[cfg(test)]
#[path = "schema_tests.rs"]
mod tests;
