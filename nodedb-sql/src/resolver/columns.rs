// SPDX-License-Identifier: Apache-2.0

//! Column and table resolution against the catalog.

use std::collections::HashMap;

use nodedb_types::columnar::schema::TS_AUDIT_COLUMNS;

use crate::error::{Result, SqlError};
use crate::types::{CollectionInfo, ColumnInfo};

pub use super::column_naming::{BareColumn, ColumnNaming};

/// Resolved table reference: name, alias, and catalog info.
#[derive(Debug, Clone)]
pub struct ResolvedTable {
    pub name: String,
    pub alias: Option<String>,
    pub info: CollectionInfo,
}

impl ResolvedTable {
    /// The name to use for qualified column references.
    pub fn ref_name(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.name)
    }
}

/// Context built during FROM clause resolution.
#[derive(Debug, Default, Clone)]
pub struct TableScope {
    /// Tables by reference name (alias or table name).
    pub tables: HashMap<String, ResolvedTable>,
    /// Insertion order for unambiguous column resolution.
    pub(super) order: Vec<String>,
    /// Names resolvable here that belong to no relation: SELECT output
    /// aliases visible to ORDER BY, GROUP BY, and HAVING, plus the output
    /// names substituted for aggregate calls.
    output_names: Vec<String>,
    /// Plan-time column types for output columns that belong to no input
    /// relation (finalized aggregates and computed/aliased GROUP BY keys).
    output_column_types: HashMap<String, ColumnInfo>,
    /// The enclosing query's scope, for a correlated subquery. A qualifier
    /// naming no relation here resolves there instead. Boxed rather than
    /// borrowed: a lifetime on `TableScope` would ripple through every
    /// planner signature that stores or returns one.
    outer: Option<Box<TableScope>>,
    /// Relations a bare column name never resolves against, reachable only
    /// through their qualifier. A MERGE source and the `excluded` relation of
    /// `ON CONFLICT DO UPDATE` are both qualified-only, so a bare name in a
    /// WHEN or SET clause names the target column.
    pub(super) qualified_only: Vec<String>,
    /// Whether the SELECT this scope backs produces the statement's result
    /// rows. Only such a SELECT list may hold a Control-Plane-computed item:
    /// the Control Plane evaluates the statement's output rows and nothing
    /// deeper. A subquery, CTE, UNION branch, derived table, INSERT source,
    /// or MERGE source keeps the default. A scope nested inside this one
    /// never inherits the flag.
    statement_output: bool,
    /// Whether a sequence accessor resolves here although rows are in scope.
    /// Set for a SELECT-list item over a relation: the Control Plane
    /// evaluates that item once per output row. Every other row-scope clause
    /// keeps the default and refuses the call. A scope nested inside this one
    /// never inherits the flag.
    cp_functions: bool,
    /// How a column reference to one of this scope's relations names its
    /// field. A scope nested inside this one never inherits it.
    column_naming: ColumnNaming,
    /// Columns coalesced by `JOIN ... USING (...)` in this FROM clause.
    pub(super) using_columns: HashMap<String, crate::resolver::using_columns::UsingBinding>,
    /// What the query text of a derived table says beyond its columns, by
    /// reference name.
    derived: HashMap<String, DerivedFacts>,
}

/// What a scope records of a derived table or CTE beside its relation.
#[derive(Debug, Default, Clone)]
struct DerivedFacts {
    /// The columns a star over it lists, when they differ from the
    /// relation's columns.
    star: Option<Vec<ColumnInfo>>,
    /// Whether its rows mix two open schemas, so no relation is known to hold
    /// a field that none declares.
    mixed: bool,
}

impl TableScope {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a resolved table. Returns error if name conflicts.
    pub fn add(&mut self, table: ResolvedTable) -> Result<()> {
        let key = table.ref_name().to_string();
        if self.tables.contains_key(&key) {
            return Err(SqlError::Parse {
                detail: format!("duplicate table reference: {key}"),
            });
        }
        self.order.push(key.clone());
        self.tables.insert(key, table);
        Ok(())
    }

    /// Add a derived table, whose star lists `star`. `mixed` holds when its
    /// rows hold the fields of two or more relations with an open schema.
    pub(super) fn add_derived(
        &mut self,
        table: ResolvedTable,
        star: Vec<ColumnInfo>,
        mixed: bool,
    ) -> Result<()> {
        let key = table.ref_name().to_string();
        self.add(table)?;
        let star = Some(star);
        self.derived.insert(key, DerivedFacts { star, mixed });
        Ok(())
    }

    /// Record that the rows of the relation referenced as `key` mix two open
    /// schemas.
    pub(super) fn mark_mixed(&mut self, key: &str) {
        self.derived.entry(key.to_string()).or_default().mixed = true;
    }

    /// The columns a star over `table` lists, when this scope recorded them.
    pub(super) fn derived_star(&self, table: &ResolvedTable) -> Option<&[ColumnInfo]> {
        self.derived.get(table.ref_name())?.star.as_deref()
    }

    /// Whether the rows of `table` mix two open schemas.
    pub(super) fn is_mixed(&self, table: &ResolvedTable) -> bool {
        self.derived
            .get(table.ref_name())
            .is_some_and(|facts| facts.mixed)
    }

    /// Whether `column` is a field of `table` whose owner is not known.
    fn has_no_owner(&self, table: &ResolvedTable, column: &str) -> bool {
        self.is_mixed(table) && !table.info.columns.iter().any(|c| c.name == column)
    }

    /// Add a relation that only a qualified reference reaches.
    ///
    /// A bare column name skips it, so a name both this relation and a
    /// bare-resolvable one declare is not ambiguous.
    pub fn add_qualified_only(&mut self, table: ResolvedTable) -> Result<()> {
        let key = table.ref_name().to_string();
        self.add(table)?;
        self.qualified_only.push(key);
        Ok(())
    }

    pub(super) fn table_accepts_column(&self, table: &ResolvedTable, column: &str) -> bool {
        self.column_exists(table, column)
    }

    pub(super) fn has_output_name(&self, column: &str) -> bool {
        self.output_names.iter().any(|n| n == column)
    }

    pub(super) fn column_exists(&self, table: &ResolvedTable, column: &str) -> bool {
        if table.info.open_schema {
            return true;
        }
        // An audit read injects the temporal columns into every version row.
        // They are not declared columns, so a bitemporal relation resolves
        // them by name.
        if table.info.bitemporal && TS_AUDIT_COLUMNS.contains(&column) {
            return true;
        }
        let rules = crate::engine_rules::resolve_engine_rules(table.info.engine);
        if rules.implicit_columns().contains(&column) {
            return true;
        }
        // A key-only collection on an engine with a free value-column name
        // has not fixed that name yet, so any name resolves.
        if rules.value_column_name_is_free()
            && !table.info.columns.iter().any(|c| !c.is_primary_key)
        {
            return true;
        }
        table.info.columns.iter().any(|c| c.name == column)
    }

    pub(super) fn is_ambiguous_in_table(table: &ResolvedTable, column: &str) -> bool {
        table
            .info
            .columns
            .iter()
            .filter(|c| c.name == column)
            .count()
            > 1
    }

    fn validate_column(&self, table: &ResolvedTable, column: &str) -> Result<()> {
        if Self::is_ambiguous_in_table(table, column) || self.has_no_owner(table, column) {
            return Err(SqlError::AmbiguousColumn {
                column: column.into(),
            });
        }
        if self.column_exists(table, column) {
            Ok(())
        } else {
            Err(SqlError::UnknownColumn {
                table: table.name.clone(),
                column: column.into(),
            })
        }
    }

    /// Get the single table in scope (for single-table queries).
    pub fn single_table(&self) -> Option<&ResolvedTable> {
        if self.tables.len() == 1 {
            self.tables.values().next()
        } else {
            Option::None
        }
    }

    /// Resolve the [`ResolvedTable`] owning `qualifier.column` (or bare
    /// `column`), walking enclosing scopes for correlated references.
    pub fn resolve_table_for_column(
        &self,
        qualifier: Option<&str>,
        column: &str,
    ) -> Option<&ResolvedTable> {
        let col = column;
        if let Some(tref) = qualifier {
            let tref_lower = tref.to_lowercase();
            return match self.tables.get(&tref_lower) {
                Some(table)
                    if !Self::is_ambiguous_in_table(table, col)
                        && self.column_exists(table, col) =>
                {
                    Some(table)
                }
                Some(_) => None,
                None => self
                    .outer
                    .as_deref()
                    .and_then(|outer| outer.resolve_table_for_column(Some(&tref_lower), col)),
            };
        }
        match self.resolve_bare(col) {
            Ok(BareColumn::Relation(table)) => Some(table),
            Ok(BareColumn::Outer) => self
                .outer
                .as_deref()
                .and_then(|outer| outer.resolve_table_for_column(None, col)),
            Ok(BareColumn::Output) | Err(_) => None,
        }
    }

    /// Whether an expression here is evaluated once per row of some relation.
    ///
    /// A scope with no relation of its own and no enclosing query stands
    /// behind a FROM-less `SELECT`, which produces exactly one row and
    /// evaluates its projection at plan time.
    pub fn is_row_scope(&self) -> bool {
        !self.tables.is_empty() || self.outer.is_some()
    }

    /// A copy of this scope nested inside `outer`, for planning a correlated
    /// subquery body. The body's own clauses refuse a sequence accessor even
    /// when the enclosing SELECT list allows one.
    pub fn nested_in(mut self, outer: TableScope) -> Self {
        self.outer = Some(Box::new(outer));
        self.statement_output = false;
        self.cp_functions = false;
        self.column_naming = ColumnNaming::AsWritten;
        self
    }

    /// This scope marked as backing the SELECT that produces the statement's
    /// result rows.
    pub fn as_statement_output(mut self) -> Self {
        self.statement_output = true;
        self
    }

    /// Whether the SELECT this scope backs produces the statement's result
    /// rows.
    pub fn is_statement_output(&self) -> bool {
        self.statement_output
    }

    /// This scope with sequence accessors allowed: the expression it resolves
    /// is a SELECT-list item the Control Plane evaluates per output row.
    pub fn allowing_cp_functions(mut self) -> Self {
        self.cp_functions = true;
        self
    }

    /// Whether a sequence accessor resolves here despite rows being in scope.
    pub fn allows_cp_functions(&self) -> bool {
        self.cp_functions
    }

    /// A copy of this scope widened with output column names.
    ///
    /// An ORDER BY, GROUP BY, or HAVING identifier resolves against input
    /// columns first and output names second, so this only widens: a name
    /// that already resolves to a column keeps resolving to it.
    pub fn with_output_names(&self, names: impl IntoIterator<Item = String>) -> Self {
        let mut out = self.clone();
        out.output_names.extend(names);
        out
    }

    /// A copy of this scope widened with plan-time types for output columns
    /// such as finalized aggregates and computed GROUP BY keys.
    pub fn with_typed_output_columns(&self, columns: impl IntoIterator<Item = ColumnInfo>) -> Self {
        let mut out = self.clone();
        for column in columns {
            out.output_column_types
                .insert(column.name.to_lowercase(), column);
        }
        out
    }

    /// The plan-time type registered for an output column, if any.
    pub(crate) fn output_column_type(&self, column: &str) -> Option<&ColumnInfo> {
        self.output_column_types.get(&column.to_lowercase())
    }

    /// A single-relation scope, for the DML planners that resolve one
    /// collection and build no FROM clause.
    pub fn single(table: ResolvedTable) -> Result<Self> {
        let mut scope = Self::new();
        scope.add(table)?;
        Ok(scope)
    }

    /// Reject a column reference that names nothing in scope.
    pub fn check_name(&self, table_ref: Option<&str>, column: &str) -> Result<()> {
        let col = column;

        if let Some(tref) = table_ref {
            let tref_lower = tref.to_lowercase();
            return match self.tables.get(&tref_lower) {
                Some(table) => self.validate_column(table, col),
                // A qualifier naming no relation here belongs to the outer
                // query of a correlated subquery. With no outer scope it is
                // an unknown relation, not an unknown column.
                None => match &self.outer {
                    Some(outer) => outer.check_name(Some(&tref_lower), col),
                    None => Err(SqlError::UnknownTable { name: tref_lower }),
                },
            };
        }

        self.resolve_bare(col).map(|_| ())
    }

    /// Where an unqualified column reference resolves.
    ///
    /// A SELECT output name wins. Otherwise the relations a bare name reaches
    /// are tried:
    /// - One relation declares the column: it resolves there, even beside an
    ///   open-schema relation.
    /// - Two or more declare it: refused as ambiguous.
    /// - None declares it and exactly one accepts any name (an open schema,
    ///   an implicit column): it resolves there.
    /// - None declares it and two or more accept any name: refused as
    ///   ambiguous. Picking one would read NULL for a field the other holds.
    ///   A derived table that selects `*` from two such relations counts as
    ///   two.
    /// - None accepts it: the enclosing query's scope is tried, else the
    ///   column is unknown.
    pub fn resolve_bare(&self, column: &str) -> Result<BareColumn<'_>> {
        let col = column;
        if self.output_names.iter().any(|n| n == col) {
            return Ok(BareColumn::Output);
        }
        let bare: Vec<&ResolvedTable> = self
            .order
            .iter()
            .filter(|key| !self.qualified_only.contains(*key))
            .map(|key| &self.tables[key])
            .collect();
        let declared: Vec<&ResolvedTable> = bare
            .iter()
            .copied()
            .filter(|table| table.info.columns.iter().any(|c| c.name == col))
            .collect();
        match declared.as_slice() {
            &[table] if Self::is_ambiguous_in_table(table, col) => {
                return Err(SqlError::AmbiguousColumn {
                    column: col.to_string(),
                });
            }
            &[table] => return Ok(BareColumn::Relation(table)),
            [] => {}
            _ => {
                if let Some(table) = self.resolve_using_bare(col, &declared) {
                    return Ok(BareColumn::Relation(table));
                }
                return Err(SqlError::AmbiguousColumn {
                    column: col.to_string(),
                });
            }
        }
        let accepting: Vec<&ResolvedTable> = bare
            .iter()
            .copied()
            .filter(|table| self.column_exists(table, col))
            .collect();
        match accepting.as_slice() {
            &[table] if self.has_no_owner(table, col) => Err(SqlError::AmbiguousColumn {
                column: col.to_string(),
            }),
            &[table] => Ok(BareColumn::Relation(table)),
            [] => match &self.outer {
                Some(outer) => outer.resolve_bare(col).map(|_| BareColumn::Outer),
                None => Err(SqlError::UnknownColumn {
                    table: self
                        .order
                        .first()
                        .cloned()
                        .unwrap_or_else(|| "<unknown>".into()),
                    column: col.to_string(),
                }),
            },
            _ => {
                if let Some(table) = self.resolve_using_bare(col, &accepting) {
                    return Ok(BareColumn::Relation(table));
                }
                Err(SqlError::AmbiguousColumn {
                    column: col.to_string(),
                })
            }
        }
    }

    /// Whether `column` names an output alias or an explicitly declared column
    /// on any bare-accessible relation in this scope (or an enclosing query),
    /// rather than matching solely via `open_schema`.
    pub fn has_declared_or_output_column(&self, column: &str) -> bool {
        let col = column;
        if self.output_names.iter().any(|n| n == col) {
            return true;
        }
        let in_bare_relation = self
            .order
            .iter()
            .filter(|key| !self.qualified_only.contains(*key))
            .any(|key| self.tables[key].info.columns.iter().any(|c| c.name == col));
        in_bare_relation
            || self
                .outer
                .as_ref()
                .is_some_and(|outer| outer.has_declared_or_output_column(col))
    }

    /// This scope with column references named for `naming`'s rows.
    pub fn with_column_naming(mut self, naming: ColumnNaming) -> Self {
        self.column_naming = naming;
        self
    }

    /// How this scope's column references name their fields.
    pub fn column_naming(&self) -> ColumnNaming {
        self.column_naming
    }

    /// The relation added first. A join write adds its target first.
    pub(super) fn first_relation(&self) -> Option<&ResolvedTable> {
        self.order.first().and_then(|key| self.tables.get(key))
    }

    /// The resolved tables, in the order the FROM clause introduced them.
    pub fn tables_in_order(&self) -> impl Iterator<Item = &ResolvedTable> {
        self.order.iter().map(|key| &self.tables[key])
    }

    /// The relation registered under `ref_name`, alias or table name.
    pub fn table_by_ref(&self, ref_name: &str) -> Option<&ResolvedTable> {
        self.tables.get(&ref_name.to_lowercase())
    }

    /// Whether the relation registered under `table_ref` resolves the bare
    /// `column`: it declares the column or accepts it by name.
    pub fn relation_resolves(&self, table_ref: &str, column: &str) -> bool {
        let col = column;
        self.table_by_ref(table_ref).is_some_and(|table| {
            table.info.columns.iter().any(|c| c.name == col) || self.column_exists(table, col)
        })
    }

    /// The declared column a reference names, when the relation declares it,
    /// with the engine of that relation. `None` in place of the engine for a
    /// column the query computes.
    pub fn declared_column_with_engine(
        &self,
        table_ref: Option<&str>,
        column: &str,
    ) -> Option<(Option<crate::types::EngineType>, &ColumnInfo)> {
        let col = column;
        match table_ref {
            Some(tref) => {
                let table = self.table_by_ref(tref)?;
                let info = table.info.columns.iter().find(|c| c.name == col)?;
                Some((Some(table.info.engine), info))
            }
            None => self.tables_in_order().find_map(|t| {
                t.info
                    .columns
                    .iter()
                    .find(|c| c.name == col)
                    .map(|c| (Some(t.info.engine), c))
            }),
        }
    }

    pub fn declared_column(&self, table_ref: Option<&str>, column: &str) -> Option<&ColumnInfo> {
        self.declared_column_with_engine(table_ref, column)
            .map(|(_, info)| info)
    }
}

/// Scope builders shared by the planner unit tests.
#[cfg(test)]
pub(crate) mod test_support {
    use super::{ResolvedTable, TableScope};
    use crate::types::{CollectionInfo, EngineType};

    /// A one-relation scope over `collection` that accepts any column name.
    pub(crate) fn open_scope(collection: &str) -> TableScope {
        let info = CollectionInfo {
            name: collection.into(),
            engine: EngineType::DocumentSchemaless,
            columns: Vec::new(),
            primary_key: None,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(EngineType::DocumentSchemaless),
            text_indexes: None,
            vector_indexes: None,
        };
        TableScope::single(ResolvedTable {
            name: info.name.clone(),
            alias: None,
            info,
        })
        .expect("single-relation scope")
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::open_scope;
    use super::*;
    use crate::types::{CollectionInfo, ColumnInfo, EngineType, SqlDataType};
    use nodedb_types::{DatabaseId, PrimaryEngine};

    fn strict_collection(name: &str, columns: Vec<&str>) -> CollectionInfo {
        CollectionInfo {
            name: name.into(),
            engine: EngineType::DocumentStrict,
            columns: columns
                .into_iter()
                .map(|c| ColumnInfo {
                    name: c.into(),
                    data_type: SqlDataType::String,
                    nullable: true,
                    is_primary_key: false,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                })
                .collect(),
            primary_key: None,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(EngineType::DocumentStrict),
            text_indexes: None,
            vector_indexes: None,
        }
    }

    fn scope_with(info: CollectionInfo) -> TableScope {
        let mut scope = TableScope::new();
        scope
            .add(ResolvedTable {
                name: info.name.clone(),
                alias: None,
                info,
            })
            .expect("add failed");
        scope
    }

    fn open_collection(name: &str) -> CollectionInfo {
        CollectionInfo {
            engine: EngineType::DocumentSchemaless,
            open_schema: CollectionInfo::open_schema_for(EngineType::DocumentSchemaless),
            ..strict_collection(name, Vec::new())
        }
    }

    fn array_relation(name: &str, columns: Vec<&str>) -> CollectionInfo {
        CollectionInfo {
            engine: EngineType::Array,
            open_schema: false,
            ..strict_collection(name, columns)
        }
    }

    /// A join scope over `(alias, info)` relations, in FROM order.
    fn join_scope(relations: Vec<(&str, CollectionInfo)>) -> TableScope {
        let mut scope = TableScope::new();
        for (alias, info) in relations {
            scope
                .add(ResolvedTable {
                    name: info.name.clone(),
                    alias: Some(alias.into()),
                    info,
                })
                .expect("add failed");
        }
        scope.with_column_naming(ColumnNaming::JoinRow)
    }

    fn owner<'a>(scope: &'a TableScope, column: &str) -> Option<&'a str> {
        match scope.resolve_bare(column).expect("resolves") {
            BareColumn::Relation(table) => Some(table.ref_name()),
            BareColumn::Output | BareColumn::Outer => None,
        }
    }

    #[test]
    fn column_declared_by_one_relation_resolves_there() {
        let scope = join_scope(vec![
            ("a", strict_collection("articles", vec!["id", "title"])),
            ("o", strict_collection("orders", vec!["id", "amount"])),
        ]);
        assert_eq!(owner(&scope, "title"), Some("a"));
        assert_eq!(owner(&scope, "amount"), Some("o"));
    }

    #[test]
    fn declared_relation_wins_over_a_schemaless_one() {
        let scope = join_scope(vec![
            ("e", open_collection("events")),
            ("a", strict_collection("articles", vec!["id", "title"])),
        ]);
        assert_eq!(owner(&scope, "title"), Some("a"));
    }

    #[test]
    fn column_declared_by_two_relations_is_ambiguous() {
        let scope = join_scope(vec![
            ("a", strict_collection("articles", vec!["id", "title"])),
            ("b", strict_collection("blogs", vec!["id", "title"])),
        ]);
        let err = scope.resolve_bare("title").expect_err("ambiguous");
        assert!(
            matches!(err, SqlError::AmbiguousColumn { ref column } if column == "title"),
            "{err:?}"
        );
    }

    #[test]
    fn undeclared_column_resolves_to_the_only_schemaless_relation() {
        let scope = join_scope(vec![
            ("a", strict_collection("articles", vec!["id", "title"])),
            ("e", open_collection("events")),
        ]);
        assert_eq!(owner(&scope, "payload"), Some("e"));
    }

    #[test]
    fn undeclared_column_over_two_schemaless_relations_is_ambiguous() {
        let scope = join_scope(vec![
            ("e", open_collection("events")),
            ("d", open_collection("devices")),
        ]);
        let err = scope.resolve_bare("region").expect_err("ambiguous");
        assert!(
            matches!(err, SqlError::AmbiguousColumn { ref column } if column == "region"),
            "{err:?}"
        );
    }

    #[test]
    fn column_no_relation_accepts_is_unknown() {
        let scope = join_scope(vec![
            ("a", strict_collection("articles", vec!["id", "title"])),
            ("o", strict_collection("orders", vec!["id", "amount"])),
        ]);
        let err = scope.resolve_bare("ghost").expect_err("unknown");
        assert!(matches!(err, SqlError::UnknownColumn { .. }), "{err:?}");
    }

    #[test]
    fn output_name_resolves_before_relations() {
        let scope = join_scope(vec![
            ("e", open_collection("events")),
            ("d", open_collection("devices")),
        ])
        .with_output_names(["total".to_string()]);
        assert!(matches!(
            scope.resolve_bare("total").expect("resolves"),
            BareColumn::Output
        ));
        assert_eq!(
            scope.bare_column_qualifier("total").expect("resolves"),
            None
        );
    }

    #[test]
    fn join_row_naming_qualifies_a_bare_column_with_its_owner() {
        let scope = join_scope(vec![
            ("a", strict_collection("articles", vec!["id", "title"])),
            ("e", open_collection("events")),
        ]);
        assert_eq!(
            scope.bare_column_qualifier("title").expect("resolves"),
            Some("a".to_string())
        );
        assert_eq!(
            scope.bare_column_qualifier("payload").expect("resolves"),
            Some("e".to_string())
        );
    }

    #[test]
    fn as_written_naming_checks_but_keeps_a_bare_column_bare() {
        let scope = join_scope(vec![
            ("a", strict_collection("articles", vec!["id", "title"])),
            ("o", strict_collection("orders", vec!["id", "amount"])),
        ])
        .with_column_naming(ColumnNaming::AsWritten);
        assert_eq!(
            scope.bare_column_qualifier("title").expect("resolves"),
            None
        );
        assert!(
            scope.bare_column_qualifier("id").is_err(),
            "still ambiguous"
        );
    }

    #[test]
    fn array_relation_columns_carry_the_qualifier_of_their_call() {
        let scope = join_scope(vec![
            ("a", strict_collection("articles", vec!["id", "title"])),
            ("g", array_relation("genome", vec!["chrom", "qual"])),
        ]);
        assert_eq!(
            scope.bare_column_qualifier("qual").expect("resolves"),
            Some("g".to_string())
        );
        assert_eq!(scope.qualified_column_qualifier("g"), Some("g".to_string()));
        assert_eq!(scope.qualified_column_qualifier("a"), Some("a".to_string()));
    }

    #[test]
    fn output_row_naming_drops_relation_qualifiers() {
        let scope = join_scope(vec![
            ("a", strict_collection("articles", vec!["id", "title"])),
            ("o", strict_collection("orders", vec!["id", "amount"])),
        ])
        .with_column_naming(ColumnNaming::OutputRow);
        assert_eq!(scope.qualified_column_qualifier("a"), None);
        assert_eq!(
            scope.bare_column_qualifier("title").expect("resolves"),
            None
        );
        assert_eq!(
            scope.qualified_column_qualifier("outer_ref"),
            Some("outer_ref".to_string()),
            "a qualifier naming no relation here is kept"
        );
    }

    #[test]
    fn nested_scope_does_not_inherit_join_row_naming() {
        let outer = join_scope(vec![
            ("a", strict_collection("articles", vec!["id", "title"])),
            ("o", strict_collection("orders", vec!["id", "amount"])),
        ]);
        let inner = scope_with(strict_collection("tags", vec!["tag"])).nested_in(outer);
        assert_eq!(inner.column_naming(), ColumnNaming::AsWritten);
        assert!(matches!(
            inner.resolve_bare("amount").expect("resolves"),
            BareColumn::Outer
        ));
    }

    #[test]
    fn using_column_must_exist_on_both_sides() {
        let scope = join_scope(vec![
            ("a", strict_collection("articles", vec!["id", "title"])),
            ("o", strict_collection("orders", vec!["id", "amount"])),
        ]);
        scope
            .check_using_column(Some("o"), "id")
            .expect("both sides carry id");
        assert!(scope.check_using_column(Some("o"), "title").is_err());
        assert!(scope.check_using_column(Some("o"), "amount").is_err());
    }

    #[test]
    fn using_column_over_two_schemaless_relations_is_not_ambiguous() {
        let scope = join_scope(vec![
            ("e", open_collection("events")),
            ("d", open_collection("devices")),
        ]);
        scope
            .check_using_column(Some("d"), "device_id")
            .expect("USING names the column on both sides");
    }

    /// A double-quoted identifier resolves as a column name.
    /// `"userId"` is parsed by the SQL layer as `Expr::Identifier` with
    /// `quote_style = Some('"')` and `value = "userId"`. At the `TableScope`
    /// level the column name arrives lowercase, because strict schema columns
    /// are stored lowercase.
    ///
    /// This test covers the resolution path, not just `convert_expr`.
    #[test]
    fn quoted_identifier_resolves_as_column() {
        let scope = scope_with(strict_collection("users", vec!["userid", "email"]));
        scope.check_name(None, "userid").expect("must resolve");
    }

    /// An unrecognized column in a strict collection yields
    /// `SqlError::UnknownColumn`, never `SqlError::Unsupported`.
    ///
    /// A double-quoted identifier like `"ghost_col"` maps to
    /// `SqlExpr::Column { name: "ghost_col" }`. Resolving it against a strict
    /// schema must name the missing column.
    #[test]
    fn unknown_column_in_strict_collection_yields_unknown_column_error() {
        let scope = scope_with(strict_collection("users", vec!["id", "email"]));
        let err = scope
            .check_name(None, "ghost_col")
            .expect_err("must reject an unknown column");
        assert!(
            matches!(err, SqlError::UnknownColumn { ref column, .. } if column == "ghost_col"),
            "expected UnknownColumn(ghost_col), got {err:?}"
        );
        // Unsupported is the wrong error variant here.
        assert!(
            !matches!(err, SqlError::Unsupported { .. }),
            "must not surface Unsupported for a missing column"
        );
    }

    /// Schemaless collections accept any column, including ones that look
    /// like they could be misidentified double-quoted identifiers.
    #[test]
    fn any_column_accepted_in_schemaless_collection() {
        let scope = open_scope("events");
        scope
            .check_name(None, "ghost_col")
            .expect("a schemaless relation must accept any column");
    }

    /// Qualified column reference: `"t"."col"` → table `t`, column `col`.
    #[test]
    fn qualified_column_resolves_correctly() {
        let scope = scope_with(strict_collection("t", vec!["col", "other"]));
        scope
            .check_name(Some("t"), "col")
            .expect("a qualified column must resolve");
    }

    /// Qualified reference to an unknown column in a strict collection must
    /// yield `SqlError::UnknownColumn`, not `Unsupported`.
    #[test]
    fn qualified_unknown_column_in_strict_collection() {
        let scope = scope_with(strict_collection("t", vec!["id"]));
        let err = scope
            .check_name(Some("t"), "missing")
            .expect_err("must reject an unknown column");
        assert!(
            matches!(err, SqlError::UnknownColumn { .. }),
            "expected UnknownColumn, got {err:?}"
        );
    }

    #[test]
    fn duplicate_columns_on_single_relation_are_ambiguous() {
        let dup = strict_collection("d", vec!["id", "id", "title"]);
        let single = scope_with(dup.clone());
        for check in [
            single.check_name(Some("d"), "id"),
            single.check_name(None, "id"),
        ] {
            let err = check.expect_err("duplicate column must fail");
            assert!(
                matches!(err, SqlError::AmbiguousColumn { ref column } if column == "id"),
                "{err:?}"
            );
        }
        assert!(single.resolve_table_for_column(Some("d"), "id").is_none());
        assert!(single.resolve_table_for_column(None, "id").is_none());
        single
            .check_name(Some("d"), "title")
            .expect("unique column");
        assert!(
            single
                .resolve_table_for_column(Some("d"), "title")
                .is_some()
        );

        let join = join_scope(vec![
            ("d", dup),
            ("a", strict_collection("articles", vec!["id", "views"])),
        ]);
        let err = join
            .check_using_column(Some("d"), "id")
            .expect_err("using duplicate column must fail");
        assert!(
            matches!(err, SqlError::AmbiguousColumn { ref column } if column == "id"),
            "{err:?}"
        );
        let err = join
            .check_using_column(Some("a"), "id")
            .expect_err("using duplicate column on left must fail");
        assert!(
            matches!(err, SqlError::AmbiguousColumn { ref column } if column == "id"),
            "{err:?}"
        );
    }

    #[test]
    fn unsupported_table_factors_return_typed_errors() {
        use crate::types::{CollectionInfo, SqlCatalog, SqlCatalogError};

        struct EmptyCatalog;
        impl SqlCatalog for EmptyCatalog {
            fn get_collection(
                &self,
                _database_id: DatabaseId,
                _name: &str,
            ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
                Ok(None)
            }
        }

        let unnest = crate::plan_sql("SELECT * FROM UNNEST(ARRAY[1, 2]) AS u(x)", &EmptyCatalog)
            .expect_err("UNNEST must be refused");
        assert!(
            matches!(unnest, SqlError::FeatureNotSupported { .. }),
            "expected FeatureNotSupported for UNNEST, got {unnest:?}"
        );

        let tvf = crate::plan_sql("SELECT * FROM generate_series(1, 3) AS g(x)", &EmptyCatalog)
            .expect_err("unknown TVF must be refused");
        assert!(
            matches!(tvf, SqlError::FeatureNotSupported { .. }),
            "expected FeatureNotSupported for TVF, got {tvf:?}"
        );

        let renamed = crate::plan_sql("SELECT k FROM t AS q(k)", &EmptyCatalog)
            .expect_err("a column alias list on a table must be refused");
        assert!(
            matches!(renamed, SqlError::FeatureNotSupported { .. }),
            "expected FeatureNotSupported for a column alias list, got {renamed:?}"
        );

        let unaliased = crate::plan_sql("SELECT * FROM (SELECT 1)", &EmptyCatalog)
            .expect_err("unaliased subquery in FROM must be refused");
        assert!(
            matches!(unaliased, SqlError::Unsupported { ref detail } if detail.contains("alias")),
            "expected Unsupported mentioning alias for unaliased derived table, got {unaliased:?}"
        );

        let aliased_nested = crate::plan_sql(
            "SELECT * FROM (a JOIN b ON a.id = b.id) AS j",
            &EmptyCatalog,
        )
        .expect_err("aliased nested join must be refused");
        assert!(
            matches!(aliased_nested, SqlError::FeatureNotSupported { .. }),
            "expected FeatureNotSupported for aliased nested join, got {aliased_nested:?}"
        );
    }
}
