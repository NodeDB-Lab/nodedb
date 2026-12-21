use super::*;

#[test]
fn the_mapping_round_trips() {
    let all = [
        ArrayAttrType::Int64,
        ArrayAttrType::Float64,
        ArrayAttrType::String,
        ArrayAttrType::Bytes,
        ArrayAttrType::UInt8,
        ArrayAttrType::Int16,
        ArrayAttrType::UInt16,
        ArrayAttrType::Int32,
        ArrayAttrType::UInt32,
        ArrayAttrType::Float32,
        ArrayAttrType::Int8,
    ];
    for t in all {
        assert_eq!(sql_attr_type(engine_attr_type(t)), t);
        assert_eq!(engine_attr_type(t).sql_name(), t.sql_name());
    }
}
