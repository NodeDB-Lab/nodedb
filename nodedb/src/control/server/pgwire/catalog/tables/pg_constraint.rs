// SPDX-License-Identifier: BUSL-1.1

//! `pg_constraint` row producer — primary-key (`p`), unique-index (`u`), and
//! check (`c`) constraints for every visible collection.

use std::collections::HashMap;

use nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full;
use nodedb_types::{DatabaseId, Value};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::pgwire::catalog::oid::{
    stable_collection_oid, stable_constraint_oid, stable_index_oid,
};
use crate::control::state::SharedState;

use super::collections::{encode_row, load_collections};

fn format_attnums(attnums: &[i64]) -> String {
    let joined = attnums
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    format!("{{{joined}}}")
}

#[allow(clippy::too_many_arguments)]
fn build_row(
    oid: i64,
    conname: String,
    contype: &str,
    conrelid: i64,
    conindid: i64,
    conkey: String,
    consrc: String,
) -> crate::Result<Vec<u8>> {
    let mut r: HashMap<String, Value> = HashMap::with_capacity(9);
    r.insert("oid".into(), Value::Integer(oid));
    r.insert("conname".into(), Value::String(conname));
    r.insert("connamespace".into(), Value::Integer(2200));
    r.insert("contype".into(), Value::String(contype.into()));
    r.insert("conrelid".into(), Value::Integer(conrelid));
    r.insert("conindid".into(), Value::Integer(conindid));
    r.insert("confrelid".into(), Value::Integer(0));
    r.insert("conkey".into(), Value::String(conkey));
    r.insert("consrc".into(), Value::String(consrc));
    encode_row(r)
}

pub fn pg_constraint(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> crate::Result<Vec<Vec<u8>>> {
    let mut rows = Vec::new();
    for coll in load_collections(state, identity, database_id) {
        let rel_oid = stable_collection_oid(coll.tenant_id, &coll.name);

        let pk_attnums: Vec<i64> = coll
            .fields
            .iter()
            .enumerate()
            .filter_map(|(idx, (_, field_type))| {
                let (_, is_pk, _, _) = parse_column_type_str_full(field_type);
                is_pk.then_some((idx + 1) as i64)
            })
            .collect();
        if !pk_attnums.is_empty() {
            let conname = format!("{}_pkey", coll.name);
            let oid = stable_constraint_oid(coll.tenant_id, &coll.name, &conname);
            rows.push(build_row(
                oid,
                conname,
                "p",
                rel_oid,
                0,
                format_attnums(&pk_attnums),
                String::new(),
            )?);
        }

        for index in &coll.indexes {
            if !index.unique
                || index.state != crate::control::security::catalog::IndexBuildState::Ready
            {
                continue;
            }
            let target_field = index.field.strip_prefix("$.").unwrap_or(&index.field);
            let attnums: Vec<i64> = coll
                .fields
                .iter()
                .enumerate()
                .filter_map(|(idx, (name, _))| (name == target_field).then_some((idx + 1) as i64))
                .collect();
            let oid = stable_constraint_oid(coll.tenant_id, &coll.name, &index.name);
            let ind_oid = stable_index_oid(coll.tenant_id, &coll.name, &index.name);
            rows.push(build_row(
                oid,
                index.name.clone(),
                "u",
                rel_oid,
                ind_oid,
                format_attnums(&attnums),
                String::new(),
            )?);
        }

        for check in &coll.check_constraints {
            let oid = stable_constraint_oid(coll.tenant_id, &coll.name, &check.name);
            rows.push(build_row(
                oid,
                check.name.clone(),
                "c",
                rel_oid,
                0,
                "{}".to_string(),
                check.check_sql.clone(),
            )?);
        }
    }
    Ok(rows)
}
