// SPDX-License-Identifier: BUSL-1.1

mod composite_identity;
mod convert;
mod identity;
mod schema;

pub(crate) use composite_identity::{composite_identity, composite_identity_of};
pub(super) use schema::build_schema_bytes;
pub(crate) use schema::{DEFAULT_IDENTITY_COLUMN, build_columnar_schema, declared_key_columns};

pub(super) use composite_identity::{
    KeyParts, composite_identity_keys, composite_key_columns, key_parts, schema_key_columns,
};
pub(super) use identity::{
    assign_for_pk, columnar_row_surrogates, doc_identity_keys, fresh_identity_count,
    is_auto_rowid_pk, resolve_doc_identity_with_declared,
};
pub(in super::super) use identity::{declared_key_columns_of, declared_primary_key_name};

pub(in super::super) use convert::{ConvertInsertArgs, convert_insert};
