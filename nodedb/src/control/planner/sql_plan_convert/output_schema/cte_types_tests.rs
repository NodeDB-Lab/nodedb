use super::*;
use crate::control::server::response_shape::schema::sql_data_type_to_ddl_col_type_with_width;

/// Every type schema derivation announces maps back to itself.
#[test]
fn every_announced_type_round_trips() {
    let announced = [
        DdlColType::Text,
        DdlColType::Int8,
        DdlColType::Int4,
        DdlColType::Int2,
        DdlColType::Float8,
        DdlColType::Float4,
        DdlColType::Bool,
        DdlColType::Bytea,
        DdlColType::Json,
        DdlColType::Timestamp,
        DdlColType::Timestamptz,
        DdlColType::Numeric,
        DdlColType::Uuid,
        DdlColType::Float4Array,
    ];
    for ty in announced {
        let column = column_info("c", ty);
        let back = sql_data_type_to_ddl_col_type_with_width(
            &column.data_type,
            column.int_width,
            column.float_width,
        );
        assert_eq!(back, ty);
    }
}
