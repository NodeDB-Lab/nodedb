// SPDX-License-Identifier: BUSL-1.1

//! The catalog scan `DROP SPATIAL_REF_SYS` runs: every catalog object whose
//! definition names a user-defined SRID in an SRID role.
//!
//! Every definition the write path evaluates counts: field and type-guard
//! types, DEFAULT / VALUE / ASSERT expressions, generated columns, type
//! guards, CHECK constraints, transition checks, materialized sums, partial
//! index predicates, events, and an array GEOREF. A number counts only in
//! an SRID role, as `nodedb_query::geo_functions::srid_refs` defines it, so
//! `CHECK (amount < 910001)` does not hold SRID 910001.
//!
//! Stored rows are data, not definitions. A geometry a row stores keeps its
//! code after the drop, and a read of it reports the code as dropped, as
//! PostGIS does for a row whose `spatial_ref_sys` entry is gone.

use std::borrow::Cow;

use nodedb_array::schema::ArraySchema;
use nodedb_crs::Srid;
use nodedb_query::expr::SqlExpr;
use nodedb_query::geo_functions::{expr_names_srid, type_names_srid};
use nodedb_types::columnar::ColumnDef;
use nodedb_types::{CollectionType, DocumentMode};

use super::text::text_names_srid;
use crate::control::security::catalog::function_types::StoredFunction;
use crate::control::security::catalog::procedure_types::StoredProcedure;
use crate::control::security::catalog::trigger_types::StoredTrigger;
use crate::control::security::catalog::types::{StoredCollection, SystemCatalog, catalog_err};

impl SystemCatalog {
    /// Every catalog object whose definition names `srid`, one line each,
    /// sorted: collections, arrays, triggers, functions, and procedures.
    pub fn srid_referrers(&self, srid: Srid) -> crate::Result<Vec<String>> {
        let code = srid.code();
        let mut referrers = Vec::new();
        for coll in self.load_all_collections_across_databases()? {
            for part in collection_parts_naming(&coll, code) {
                referrers.push(format!(
                    "collection '{}' (tenant {}, database {}): {part}",
                    coll.name,
                    coll.tenant_id,
                    coll.database_id.as_u64()
                ));
            }
        }
        for array in self.load_all_arrays()? {
            let schema: ArraySchema = zerompk::from_msgpack(&array.schema_msgpack)
                .map_err(|e| catalog_err("decode array schema", e))?;
            if schema.georef.as_ref().is_some_and(|g| g.srid == srid) {
                referrers.push(format!(
                    "array '{}' (tenant {}, database {}): GEOREF",
                    array.name,
                    array.array_id.tenant_id.as_u64(),
                    array.array_id.database_id.as_u64()
                ));
            }
        }
        for trigger in self.load_all_triggers()? {
            for part in trigger_parts_naming(&trigger, code) {
                referrers.push(format!(
                    "trigger '{}' (tenant {}, database {}): {part}",
                    trigger.name,
                    trigger.tenant_id,
                    trigger.database_id.as_u64()
                ));
            }
        }
        for func in self.load_all_functions()? {
            for part in function_parts_naming(&func, code) {
                referrers.push(format!(
                    "function '{}' (tenant {}, database {}): {part}",
                    func.name,
                    func.tenant_id,
                    func.database_id.as_u64()
                ));
            }
        }
        for proc in self.load_all_procedures()? {
            for part in procedure_parts_naming(&proc, code) {
                referrers.push(format!(
                    "procedure '{}' (tenant {}, database {}): {part}",
                    proc.name,
                    proc.tenant_id,
                    proc.database_id.as_u64()
                ));
            }
        }
        referrers.sort();
        referrers.dedup();
        Ok(referrers)
    }
}

fn trigger_parts_naming(trigger: &StoredTrigger, code: u32) -> Vec<&'static str> {
    let mut parts = Vec::new();
    if trigger
        .when_condition
        .as_deref()
        .is_some_and(|cond| text_names_srid(cond, code))
    {
        parts.push("WHEN");
    }
    if text_names_srid(&trigger.body_sql, code) {
        parts.push("body");
    }
    parts
}

fn function_parts_naming(func: &StoredFunction, code: u32) -> Vec<String> {
    let mut parts = Vec::new();
    for param in &func.parameters {
        if type_names_srid(&param.data_type, code) {
            parts.push(format!("parameter '{}' type", param.name));
        }
    }
    if type_names_srid(&func.return_type, code) {
        parts.push("return type".into());
    }
    if text_names_srid(&func.body_sql, code) {
        parts.push("body".into());
    }
    if func
        .compiled_body_sql
        .as_deref()
        .is_some_and(|sql| text_names_srid(sql, code))
    {
        parts.push("compiled body".into());
    }
    parts
}

fn procedure_parts_naming(proc: &StoredProcedure, code: u32) -> Vec<String> {
    let mut parts = Vec::new();
    for param in &proc.parameters {
        if type_names_srid(&param.data_type, code) {
            parts.push(format!("parameter '{}' type", param.name));
        }
    }
    if text_names_srid(&proc.body_sql, code) {
        parts.push("body".into());
    }
    parts
}

/// What one definition part holds.
enum Part<'a> {
    /// A type declaration.
    Type(&'a str),
    /// Expression or statement text.
    Text(&'a str),
    /// A stored expression tree.
    Expr(Cow<'a, SqlExpr>),
}

impl Part<'_> {
    fn names(&self, code: u32) -> bool {
        match self {
            Part::Type(text) => type_names_srid(text, code),
            Part::Text(text) => text_names_srid(text, code),
            Part::Expr(expr) => expr_names_srid(expr, code),
        }
    }
}

/// The parts of `coll`'s definition that name `code`.
fn collection_parts_naming(coll: &StoredCollection, code: u32) -> Vec<String> {
    definition_parts(coll)
        .into_iter()
        .filter(|(_, part)| part.names(code))
        .map(|(label, _)| label)
        .collect()
}

/// Every evaluated part of `coll`'s definition, labelled for the error.
fn definition_parts(coll: &StoredCollection) -> Vec<(String, Part<'_>)> {
    let mut parts = Vec::new();
    for (name, field_type) in &coll.fields {
        parts.push((format!("field '{name}' type"), Part::Type(field_type)));
    }
    for def in &coll.field_defs {
        let name = &def.name;
        parts.push((format!("field '{name}' type"), Part::Type(&def.field_type)));
        parts.push((
            format!("field '{name}' DEFAULT"),
            Part::Text(&def.default_expr),
        ));
        // A generated field stores a serialized tree. Other value text
        // parses as an expression.
        let value = if def.is_generated {
            "generated column"
        } else {
            "VALUE"
        };
        parts.push((
            format!("field '{name}' {value}"),
            stored_or_text(&def.value_expr),
        ));
        parts.push((
            format!("field '{name}' ASSERT"),
            Part::Text(&def.assert_expr),
        ));
    }
    for column in strict_columns(&coll.collection_type) {
        let name = &column.name;
        if let Some(default) = &column.default {
            parts.push((format!("column '{name}' DEFAULT"), Part::Text(default)));
        }
        if let Some(generated) = &column.generated_expr {
            parts.push((
                format!("column '{name}' generated column"),
                stored_or_text(generated),
            ));
        }
    }
    for guard in &coll.type_guards {
        let field = &guard.field;
        parts.push((
            format!("type guard '{field}' type"),
            Part::Type(&guard.type_expr),
        ));
        for (clause, text) in [
            ("CHECK", &guard.check_expr),
            ("DEFAULT", &guard.default_expr),
            ("VALUE", &guard.value_expr),
        ] {
            if let Some(text) = text {
                parts.push((format!("type guard '{field}' {clause}"), Part::Text(text)));
            }
        }
    }
    for constraint in &coll.check_constraints {
        parts.push((
            format!("CHECK constraint '{}'", constraint.name),
            Part::Text(&constraint.check_sql),
        ));
    }
    for transition in &coll.transition_checks {
        parts.push((
            format!("transition check '{}'", transition.name),
            Part::Expr(Cow::Borrowed(&transition.predicate)),
        ));
    }
    for sum in &coll.materialized_sums {
        parts.push((
            format!(
                "materialized sum into '{}.{}'",
                sum.target_collection, sum.target_column
            ),
            Part::Expr(Cow::Borrowed(&sum.value_expr)),
        ));
    }
    for index in &coll.indexes {
        if let Some(predicate) = &index.predicate {
            parts.push((
                format!("index '{}' predicate", index.name),
                Part::Text(predicate),
            ));
        }
    }
    for event in &coll.event_defs {
        parts.push((
            format!("event '{}' WHEN", event.name),
            Part::Text(&event.when_condition),
        ));
        parts.push((
            format!("event '{}' THEN", event.name),
            Part::Text(&event.then_action),
        ));
    }
    parts
}

/// A part that holds a serialized expression tree, else expression text.
fn stored_or_text(text: &str) -> Part<'_> {
    match sonic_rs::from_str::<SqlExpr>(text) {
        Ok(tree) => Part::Expr(Cow::Owned(tree)),
        Err(_) => Part::Text(text),
    }
}

/// The columns of a strict document or key-value schema.
fn strict_columns(collection_type: &CollectionType) -> &[ColumnDef] {
    match collection_type {
        CollectionType::Document(DocumentMode::Strict(schema)) => &schema.columns,
        CollectionType::KeyValue(config) => &config.schema.columns,
        CollectionType::Document(DocumentMode::Schemaless) | CollectionType::Columnar(_) => &[],
    }
}

#[cfg(test)]
#[path = "scan_tests.rs"]
mod tests;
