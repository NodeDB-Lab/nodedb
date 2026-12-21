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
