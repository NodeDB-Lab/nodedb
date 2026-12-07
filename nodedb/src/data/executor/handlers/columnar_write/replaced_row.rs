// SPDX-License-Identifier: BUSL-1.1

//! Replaced and displaced columnar row write-policy evaluation.
//!
//! An overwrite (`Insert`/`Put`), `ON CONFLICT DO UPDATE` merge, or
//! key-changing `UPDATE` must evaluate write RLS against both the incoming or
//! post-image row AND any live row being replaced or displaced at that key.

use std::borrow::Cow;
use std::collections::HashMap;

use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::value::Value;
use nodedb_types::{RlsWriteCheck, WriteGateDecision};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::rls_write_gate::admit_columnar_row;
use crate::types::{DatabaseId, TenantId};

/// Inputs for checking a replaced or displaced columnar row against RLS.
pub(in crate::data::executor) struct ColumnarReplacedRowCheck<'a> {
    pub engine_key: &'a (DatabaseId, TenantId, String),
    pub schema: &'a ColumnarSchema,
    pub rls_write_check: &'a RlsWriteCheck,
    pub tid: u64,
    pub collection: &'a str,
}

impl CoreLoop {
    /// Read any existing live row at `pk_bytes` from `batch_rows` first, then
    /// storage, returning `None` if absent.
    pub(in crate::data::executor) fn read_prior_columnar_row<'a>(
        &self,
        engine_key: &(DatabaseId, TenantId, String),
        pk_bytes: &[u8],
        batch_rows: &'a HashMap<Vec<u8>, Vec<Value>>,
    ) -> crate::Result<Option<Cow<'a, [Value]>>> {
        if let Some(row) = batch_rows.get(pk_bytes) {
            return Ok(Some(Cow::Borrowed(row.as_slice())));
        }
        self.read_columnar_row_by_pk(engine_key, pk_bytes)
            .map(|row| row.map(Cow::Owned))
    }

    /// Encode `values`'s primary key bytes using the engine registered at
    /// `engine_key`.
    pub(in crate::data::executor) fn encode_columnar_pk(
        &self,
        engine_key: &(DatabaseId, TenantId, String),
        values: &[Value],
    ) -> crate::Result<Vec<u8>> {
        let Some(engine) = self.columnar_engines.get(engine_key) else {
            return Err(crate::Error::Internal {
                detail: "columnar engine vanished during pk lookup".into(),
            });
        };
        engine
            .encode_pk_from_row(values)
            .map_err(crate::Error::from)
    }

    /// Evaluate `rls_write_check` against `row` when `row` is `Some`.
    pub(in crate::data::executor) fn admit_replaced_columnar_row(
        &self,
        check: &ColumnarReplacedRowCheck<'_>,
        row: Option<&[Value]>,
    ) -> crate::Result<()> {
        let Some(existing) = row else {
            return Ok(());
        };
        if matches!(
            check.rls_write_check.decision(),
            WriteGateDecision::AdmitAll
        ) {
            return Ok(());
        }
        admit_columnar_row(
            check.rls_write_check,
            existing,
            check.schema,
            check.tid,
            check.collection,
            &self.crs_context(),
        )
    }

    /// Check any base row displaced when an `UPDATE` assigns a new primary key.
    pub(in crate::data::executor) fn admit_displaced_columnar_pk(
        &self,
        check: &ColumnarReplacedRowCheck<'_>,
        old_pk_bytes: &[u8],
        new_pk_bytes: &[u8],
    ) -> crate::Result<()> {
        if new_pk_bytes == old_pk_bytes
            || matches!(
                check.rls_write_check.decision(),
                WriteGateDecision::AdmitAll
            )
        {
            return Ok(());
        }
        let displaced = self.read_columnar_row_by_pk(check.engine_key, new_pk_bytes)?;
        self.admit_replaced_columnar_row(check, displaced.as_deref())
    }
}
