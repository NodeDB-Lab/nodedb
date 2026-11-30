// SPDX-License-Identifier: BUSL-1.1

//! `information_schema` row producers: `schemata`, `tables`, `columns`, and
//! `table_constraints`.

use std::collections::HashMap;

use nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full;
use nodedb_types::{DatabaseId, Value};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::collections::{encode_row, field_type_to_oid, load_collections};

fn catalog_name(state: &SharedState, database_id: DatabaseId) -> String {
    if database_id == DatabaseId::DEFAULT {
        return "nodedb".to_string();
    }
    state
        .credentials
        .catalog()
        .get_database_name_by_id(database_id)
        .ok()
        .flatten()
        .unwrap_or_else(|| "nodedb".to_string())
}

/// Map a PostgreSQL type OID to `(information_schema.columns.data_type, udt_name)`.
fn type_oid_to_info_schema(oid: i64) -> (&'static str, &'static str) {
    match oid {
        16 => ("boolean", "bool"),
        17 => ("bytea", "bytea"),
        18 => ("\"char\"", "char"),
        19 => ("name", "name"),
        20 => ("bigint", "int8"),
        21 => ("smallint", "int2"),
        23 => ("integer", "int4"),
        25 => ("text", "text"),
        26 => ("oid", "oid"),
        114 => ("json", "json"),
        700 => ("real", "float4"),
        701 => ("double precision", "float8"),
        1042 => ("character", "bpchar"),
        1043 => ("character varying", "varchar"),
        1082 => ("date", "date"),
        1083 => ("time without time zone", "time"),
        1114 => ("timestamp without time zone", "timestamp"),
        1184 => ("timestamp with time zone", "timestamptz"),
        1186 => ("interval", "interval"),
        1700 => ("numeric", "numeric"),
        2950 => ("uuid", "uuid"),
        3802 => ("jsonb", "jsonb"),
        _ => ("text", "text"),
    }
}

pub fn schemata(state: &SharedState, database_id: DatabaseId) -> crate::Result<Vec<Vec<u8>>> {
    let cat = catalog_name(state, database_id);
    let mut rows = Vec::with_capacity(3);
    for schema in ["pg_catalog", "public", "information_schema"] {
        let mut r: HashMap<String, Value> = HashMap::with_capacity(3);
        r.insert("catalog_name".into(), Value::String(cat.clone()));
        r.insert("schema_name".into(), Value::String(schema.into()));
        r.insert("schema_owner".into(), Value::String("nodedb".into()));
        rows.push(encode_row(r)?);
    }
    Ok(rows)
}

pub fn tables(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> crate::Result<Vec<Vec<u8>>> {
    let cat = catalog_name(state, database_id);
    let mut rows = Vec::new();
    for coll in load_collections(state, identity, database_id) {
        let mut r: HashMap<String, Value> = HashMap::with_capacity(4);
        r.insert("table_catalog".into(), Value::String(cat.clone()));
        r.insert("table_schema".into(), Value::String("public".into()));
        r.insert("table_name".into(), Value::String(coll.name));
        r.insert("table_type".into(), Value::String("BASE TABLE".into()));
        rows.push(encode_row(r)?);
    }
    Ok(rows)
}

pub fn columns(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> crate::Result<Vec<Vec<u8>>> {
    let cat = catalog_name(state, database_id);
    let mut rows = Vec::new();
    for coll in load_collections(state, identity, database_id) {
        for (col_num, (field_name, field_type)) in coll.fields.iter().enumerate() {
            let (_, is_primary_key, is_not_null, default_expr) =
                parse_column_type_str_full(field_type);
            let (data_type, udt_name) = type_oid_to_info_schema(field_type_to_oid(field_type));
            let is_nullable = if is_primary_key || is_not_null {
                "NO"
            } else {
                "YES"
            };
            let mut r: HashMap<String, Value> = HashMap::with_capacity(9);
            r.insert("table_catalog".into(), Value::String(cat.clone()));
            r.insert("table_schema".into(), Value::String("public".into()));
            r.insert("table_name".into(), Value::String(coll.name.clone()));
            r.insert("column_name".into(), Value::String(field_name.clone()));
            r.insert(
                "ordinal_position".into(),
                Value::Integer((col_num + 1) as i64),
            );
            r.insert(
                "column_default".into(),
                match default_expr {
                    Some(expr) => Value::String(expr),
                    None => Value::Null,
                },
            );
            r.insert("is_nullable".into(), Value::String(is_nullable.into()));
            r.insert("data_type".into(), Value::String(data_type.into()));
            r.insert("udt_name".into(), Value::String(udt_name.into()));
            rows.push(encode_row(r)?);
        }
    }
    Ok(rows)
}

fn constraint_row(
    cat: &str,
    table_name: &str,
    constraint_name: String,
    constraint_type: &str,
) -> crate::Result<Vec<u8>> {
    let mut r: HashMap<String, Value> = HashMap::with_capacity(7);
    r.insert("constraint_catalog".into(), Value::String(cat.into()));
    r.insert("constraint_schema".into(), Value::String("public".into()));
    r.insert("constraint_name".into(), Value::String(constraint_name));
    r.insert("table_catalog".into(), Value::String(cat.into()));
    r.insert("table_schema".into(), Value::String("public".into()));
    r.insert("table_name".into(), Value::String(table_name.into()));
    r.insert(
        "constraint_type".into(),
        Value::String(constraint_type.into()),
    );
    encode_row(r)
}

pub fn table_constraints(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> crate::Result<Vec<Vec<u8>>> {
    let cat = catalog_name(state, database_id);
    let mut rows = Vec::new();
    for coll in load_collections(state, identity, database_id) {
        let has_pk = coll
            .fields
            .iter()
            .any(|(_, field_type)| parse_column_type_str_full(field_type).1);
        if has_pk {
            rows.push(constraint_row(
                &cat,
                &coll.name,
                format!("{}_pkey", coll.name),
                "PRIMARY KEY",
            )?);
        }

        for index in &coll.indexes {
            if !index.unique {
                continue;
            }
            rows.push(constraint_row(
                &cat,
                &coll.name,
                index.name.clone(),
                "UNIQUE",
            )?);
        }

        for check in &coll.check_constraints {
            rows.push(constraint_row(
                &cat,
                &coll.name,
                check.name.clone(),
                "CHECK",
            )?);
        }
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::type_oid_to_info_schema;

    #[test]
    fn info_schema_type_mapping_matches_pg_conventions() {
        assert_eq!(type_oid_to_info_schema(23), ("integer", "int4"));
        assert_eq!(type_oid_to_info_schema(20), ("bigint", "int8"));
        assert_eq!(type_oid_to_info_schema(25), ("text", "text"));
        assert_eq!(type_oid_to_info_schema(16), ("boolean", "bool"));
        assert_eq!(type_oid_to_info_schema(701), ("double precision", "float8"));
        assert_eq!(
            type_oid_to_info_schema(1043),
            ("character varying", "varchar")
        );
        assert_eq!(
            type_oid_to_info_schema(1184),
            ("timestamp with time zone", "timestamptz")
        );
    }
}
