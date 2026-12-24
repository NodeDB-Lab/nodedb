// SPDX-License-Identifier: BUSL-1.1

//! The vector a schemaless document holds for one indexed field, held to
//! every width that field fixes. The index put and the transaction stage both
//! read a document's vectors here, so a staged document the put refuses is
//! refused at its statement.

use std::collections::HashMap;

use nodedb_types::Value;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::vector_direct_row::VectorIndexKey;
use crate::data::executor::vector_string::floats_from_value;

use super::fields::DEFAULT_VECTOR_FIELD;
use super::put::field_dimension_mismatch;

impl CoreLoop {
    /// Each schemaless vector field of `collection` with its `vector_params`
    /// key: the field-qualified key when one is registered, the bare
    /// collection key for the default field, else the field-qualified key of
    /// a declared column with no registration (default parameters).
    pub(in crate::data::executor) fn schemaless_vector_keys(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> Vec<(VectorIndexKey, String)> {
        self.schemaless_vector_field_names(database_id, tid, collection)
            .into_iter()
            .map(|field| {
                let qualified = Self::vector_index_key(database_id, tid, collection, &field);
                let params_key = if self.vector_params.contains_key(&qualified)
                    || field != DEFAULT_VECTOR_FIELD
                {
                    qualified
                } else {
                    Self::vector_index_key(database_id, tid, collection, "")
                };
                (params_key, field)
            })
            .collect()
    }

    /// The vector the document `fields` holds for `field`, or `None` when it
    /// holds none. `scope` is the database, the tenant and the collection.
    ///
    /// # Errors
    ///
    /// A value that is no vector, and a vector whose width differs from the
    /// field's index, its declared `DIM` or its declared `VECTOR(n)` column.
    pub(in crate::data::executor) fn schemaless_vector_cell(
        &self,
        (database_id, tid, collection): (u64, u64, &str),
        params_key: &VectorIndexKey,
        field: &str,
        fields: &HashMap<String, Value>,
    ) -> crate::Result<Option<Vec<f32>>> {
        let Some(value) = fields.get(field) else {
            return Ok(None);
        };
        let Some(floats) = floats_from_value(collection, field, value)? else {
            return Ok(None);
        };
        let store_key = Self::vector_index_key(database_id, tid, collection, field);
        self.check_vector_width(&store_key, field, floats.len())?;
        // `CREATE VECTOR INDEX ... DIM n` with no field registers the width
        // under the bare collection key, which is `params_key` for the default
        // field. The first write has no index yet, so only this key holds the
        // declared width.
        self.check_declared_width(params_key, field, floats.len())?;
        // A declared `VECTOR(n)` column refuses another width, as a strict
        // schema's vector column does.
        if let Some(declared) =
            self.declared_schemaless_vector_dim(database_id, tid, collection, field)
            && declared != floats.len()
        {
            return Err(field_dimension_mismatch(field, declared, floats.len()));
        }
        Ok(Some(floats))
    }

    /// Whether a width is fixed for the index of `store_key`, whose config
    /// sits under `params_key`: a declared `DIM`, or a materialized index.
    /// With no width fixed, the first vector stored fixes it.
    pub(in crate::data::executor) fn vector_width_is_fixed(
        &self,
        store_key: &VectorIndexKey,
        params_key: &VectorIndexKey,
    ) -> bool {
        [store_key, params_key].into_iter().any(|key| {
            self.declared_dims.get(key).is_some_and(|dim| *dim != 0)
                || self.vector_collections.contains_key(key)
        })
    }
}
