// SPDX-License-Identifier: BUSL-1.1

//! `pg_proc` row producer — user-defined functions and stored procedures in the
//! session database.

use std::collections::HashMap;

use nodedb_types::{DatabaseId, Value};

use crate::control::security::catalog::{FunctionLanguage, StoredFunction, StoredProcedure};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::pgwire::catalog::oid::stable_proc_oid;
use crate::control::state::SharedState;

use super::collections::{encode_row, field_type_to_oid};

/// PostgreSQL OID for the built-in `sql` language in `pg_language`.
const PG_LANG_SQL_OID: i64 = 14;
/// PostgreSQL OID for the `void` pseudo-type (procedures have no return value).
const PG_VOID_OID: i64 = 2278;

/// OID of the `wasm` language: the first PostgreSQL leaves to user objects.
const WASM_LANG_OID: i64 = 16_384;

/// The fields of one `pg_proc` row that differ between rows.
struct ProcRow {
    oid: i64,
    name: String,
    language: i64,
    kind: &'static str,
    return_type: i64,
    arguments: Vec<i64>,
    source: String,
}

impl ProcRow {
    /// A WASM function's source is its module hash.
    fn of_function(function: StoredFunction) -> Self {
        let kind = if function.is_wasm_aggregate() {
            "a"
        } else {
            "f"
        };
        let (language, source) = match function.language {
            FunctionLanguage::Sql => (PG_LANG_SQL_OID, function.body_sql),
            FunctionLanguage::Wasm => (WASM_LANG_OID, function.wasm_hash.unwrap_or_default()),
        };
        Self {
            oid: stable_proc_oid(
                function.tenant_id,
                function.database_id.as_u64(),
                &function.name,
            ),
            name: function.name,
            language,
            kind,
            return_type: field_type_to_oid(&function.return_type),
            arguments: function
                .parameters
                .iter()
                .map(|p| field_type_to_oid(&p.data_type))
                .collect(),
            source,
        }
    }

    fn of_procedure(procedure: StoredProcedure) -> Self {
        Self {
            oid: stable_proc_oid(
                procedure.tenant_id,
                procedure.database_id.as_u64(),
                &procedure.name,
            ),
            name: procedure.name,
            language: PG_LANG_SQL_OID,
            kind: "p",
            return_type: PG_VOID_OID,
            arguments: procedure
                .parameters
                .iter()
                .map(|p| field_type_to_oid(&p.data_type))
                .collect(),
            source: procedure.body_sql,
        }
    }

    fn encode(self) -> crate::Result<Vec<u8>> {
        let argument_oids: Vec<String> = self.arguments.iter().map(i64::to_string).collect();
        let mut r: HashMap<String, Value> = HashMap::with_capacity(11);
        r.insert("oid".into(), Value::Integer(self.oid));
        r.insert("proname".into(), Value::String(self.name));
        r.insert("pronamespace".into(), Value::Integer(2200));
        r.insert("proowner".into(), Value::Integer(10));
        r.insert("prolang".into(), Value::Integer(self.language));
        r.insert("prokind".into(), Value::String(self.kind.into()));
        r.insert("prorettype".into(), Value::Integer(self.return_type));
        r.insert("proretset".into(), Value::Bool(false));
        r.insert(
            "pronargs".into(),
            Value::Integer(argument_oids.len() as i64),
        );
        r.insert("proargtypes".into(), Value::String(argument_oids.join(" ")));
        r.insert("prosrc".into(), Value::String(self.source));
        encode_row(r)
    }
}

pub fn pg_proc(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> crate::Result<Vec<Vec<u8>>> {
    let catalog = state.credentials.catalog();
    let functions = if identity.is_superuser {
        catalog
            .load_all_functions()?
            .into_iter()
            .filter(|f| f.database_id == database_id)
            .collect()
    } else {
        catalog.load_functions_in_database(database_id, identity.tenant_id.as_u64())?
    };
    let procedures = if identity.is_superuser {
        catalog
            .load_all_procedures()?
            .into_iter()
            .filter(|p| p.database_id == database_id)
            .collect()
    } else {
        catalog.load_procedures_in_database(database_id, identity.tenant_id.as_u64())?
    };

    functions
        .into_iter()
        .map(ProcRow::of_function)
        .chain(procedures.into_iter().map(ProcRow::of_procedure))
        .map(ProcRow::encode)
        .collect()
}

#[cfg(test)]
#[path = "pg_proc_tests.rs"]
mod tests;
