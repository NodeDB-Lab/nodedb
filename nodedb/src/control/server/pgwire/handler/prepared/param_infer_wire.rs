// SPDX-License-Identifier: BUSL-1.1

//! Mapping between `nodedb_sql::InferredParamType` and pgwire `Type` OIDs,
//! plus `Describe`-time placeholder defaults.

use pgwire::api::Type;

use crate::control::server::pgwire::types::wire_type::pg_type;
use crate::control::server::response_shape::schema::sql_data_type_to_ddl_col_type_with_width;

/// Maps a server-inferred parameter type to the pgwire `Type` to advertise
/// in `ParameterDescription`, or `None` when no faithful wire type exists.
///
/// Reuses the two established hops — `sql_data_type_to_ddl_col_type_with_width`
/// then [`pg_type`] — rather than introducing a third mapping. When `is_array`
/// is true, promotes the resolved scalar wire type to the corresponding
/// PostgreSQL array type OID.
pub(super) fn inferred_param_type(inferred: &nodedb_sql::InferredParamType) -> Option<Type> {
    use nodedb_sql::types_expr::SqlDataType;

    let scalar = match &inferred.data_type {
        SqlDataType::Int64
        | SqlDataType::Float64
        | SqlDataType::String
        | SqlDataType::Bool
        | SqlDataType::Bytes
        | SqlDataType::Timestamp
        | SqlDataType::Timestamptz => pg_type(sql_data_type_to_ddl_col_type_with_width(
            &inferred.data_type,
            inferred.int_width,
            inferred.float_width,
        )),
        SqlDataType::Decimal(_)
        | SqlDataType::Uuid
        | SqlDataType::Vector(_)
        | SqlDataType::Geometry
        | SqlDataType::Json
        | SqlDataType::Unknown => return None,
    };

    if !inferred.is_array {
        return Some(scalar);
    }

    match scalar {
        Type::BOOL => Some(Type::BOOL_ARRAY),
        Type::INT2 => Some(Type::INT2_ARRAY),
        Type::INT4 => Some(Type::INT4_ARRAY),
        Type::INT8 => Some(Type::INT8_ARRAY),
        Type::FLOAT4 => Some(Type::FLOAT4_ARRAY),
        Type::FLOAT8 => Some(Type::FLOAT8_ARRAY),
        Type::TEXT => Some(Type::TEXT_ARRAY),
        Type::BYTEA => Some(Type::BYTEA_ARRAY),
        Type::TIMESTAMP => Some(Type::TIMESTAMP_ARRAY),
        Type::TIMESTAMPTZ => Some(Type::TIMESTAMPTZ_ARRAY),
        _ => None,
    }
}

/// The parameters a Describe plans with: the NULL of each integer
/// parameter's type, and NULL for every other parameter.
pub(super) fn describe_params(param_types: &[Option<Type>]) -> Vec<nodedb_sql::ParamValue> {
    use nodedb_query::cast::IntWidth;
    param_types
        .iter()
        .map(|ty| match ty {
            Some(ty) if *ty == Type::INT8 => nodedb_sql::ParamValue::IntNull(IntWidth::Int8),
            Some(ty) if *ty == Type::INT4 => nodedb_sql::ParamValue::IntNull(IntWidth::Int4),
            Some(ty) if *ty == Type::INT2 => nodedb_sql::ParamValue::IntNull(IntWidth::Int2),
            _ => nodedb_sql::ParamValue::Null,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use nodedb_sql::InferredParamType;
    use nodedb_sql::types_expr::SqlDataType;
    use nodedb_types::columnar::{FloatWidth, IntWidth};
    use pgwire::api::Type;

    use super::inferred_param_type;

    fn param(
        data_type: SqlDataType,
        int_width: Option<IntWidth>,
        float_width: Option<FloatWidth>,
        is_array: bool,
    ) -> InferredParamType {
        InferredParamType {
            data_type,
            int_width,
            float_width,
            is_array,
        }
    }

    #[test]
    fn maps_scalar_and_array_inferred_types() {
        assert_eq!(
            inferred_param_type(&param(SqlDataType::Int64, Some(IntWidth::I32), None, false)),
            Some(Type::INT4)
        );
        assert_eq!(
            inferred_param_type(&param(SqlDataType::Int64, Some(IntWidth::I32), None, true)),
            Some(Type::INT4_ARRAY)
        );
        assert_eq!(
            inferred_param_type(&param(SqlDataType::Int64, Some(IntWidth::I64), None, true)),
            Some(Type::INT8_ARRAY)
        );
        assert_eq!(
            inferred_param_type(&param(SqlDataType::String, None, None, true)),
            Some(Type::TEXT_ARRAY)
        );
        assert_eq!(
            inferred_param_type(&param(
                SqlDataType::Float64,
                None,
                Some(FloatWidth::F32),
                true
            )),
            Some(Type::FLOAT4_ARRAY)
        );
        assert_eq!(
            inferred_param_type(&param(SqlDataType::Bool, None, None, true)),
            Some(Type::BOOL_ARRAY)
        );
        assert_eq!(
            inferred_param_type(&param(SqlDataType::Vector(3), None, None, false)),
            None
        );
    }
}
