// SPDX-License-Identifier: BUSL-1.1

//! `pg_proc` row producer — user-defined functions and stored procedures in the
//! session database.

use std::collections::HashMap;

use nodedb_types::{DatabaseId, Value};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::pgwire::catalog::oid::stable_proc_oid;
use crate::control::state::SharedState;

use super::collections::{encode_row, field_type_to_oid};

/// PostgreSQL OID for the built-in `sql` language in `pg_language`.
const PG_LANG_SQL_OID: i64 = 14;
/// PostgreSQL OID for the `void` pseudo-type (procedures have no return value).
const PG_VOID_OID: i64 = 2278;

#[allow(clippy::too_many_arguments)]
fn build_row(
    oid: i64,
    proname: String,
    prokind: &str,
    prorettype: i64,
    pronargs: i64,
    proargtypes: String,
    prosrc: String,
) -> crate::Result<Vec<u8>> {
    let mut r: HashMap<String, Value> = HashMap::with_capacity(11);
    r.insert("oid".into(), Value::Integer(oid));
    r.insert("proname".into(), Value::String(proname));
    r.insert("pronamespace".into(), Value::Integer(2200));
    r.insert("proowner".into(), Value::Integer(10));
    r.insert("prolang".into(), Value::Integer(PG_LANG_SQL_OID));
    r.insert("prokind".into(), Value::String(prokind.into()));
    r.insert("prorettype".into(), Value::Integer(prorettype));
    r.insert("proretset".into(), Value::Bool(false));
    r.insert("pronargs".into(), Value::Integer(pronargs));
    r.insert("proargtypes".into(), Value::String(proargtypes));
    r.insert("prosrc".into(), Value::String(prosrc));
    encode_row(r)
}

pub fn pg_proc(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> crate::Result<Vec<Vec<u8>>> {
    let catalog = state.credentials.catalog();
    let functions = if identity.is_superuser {
        catalog
            .load_all_functions()
            .unwrap_or_default()
            .into_iter()
            .filter(|f| f.database_id == database_id)
            .collect()
    } else {
        catalog
            .load_functions_in_database(database_id, identity.tenant_id.as_u64())
            .unwrap_or_default()
    };
    let procedures = if identity.is_superuser {
        catalog
            .load_all_procedures()
            .unwrap_or_default()
            .into_iter()
            .filter(|p| p.database_id == database_id)
            .collect()
    } else {
        catalog
            .load_procedures_in_database(database_id, identity.tenant_id.as_u64())
            .unwrap_or_default()
    };

    let mut rows = Vec::with_capacity(functions.len() + procedures.len());
    for func in functions {
        let oid = stable_proc_oid(func.tenant_id, func.database_id.as_u64(), &func.name);
        let argtypes = func
            .parameters
            .iter()
            .map(|p| field_type_to_oid(&p.data_type).to_string())
            .collect::<Vec<_>>()
            .join(" ");
        rows.push(build_row(
            oid,
            func.name,
            "f",
            field_type_to_oid(&func.return_type),
            func.parameters.len() as i64,
            argtypes,
            func.body_sql,
        )?);
    }
    for proc_def in procedures {
        let oid = stable_proc_oid(
            proc_def.tenant_id,
            proc_def.database_id.as_u64(),
            &proc_def.name,
        );
        let argtypes = proc_def
            .parameters
            .iter()
            .map(|p| field_type_to_oid(&p.data_type).to_string())
            .collect::<Vec<_>>()
            .join(" ");
        rows.push(build_row(
            oid,
            proc_def.name,
            "p",
            PG_VOID_OID,
            proc_def.parameters.len() as i64,
            argtypes,
            proc_def.body_sql,
        )?);
    }
    Ok(rows)
}
