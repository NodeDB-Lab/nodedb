use super::*;

#[test]
fn narrow_cells_widen_to_wire_values() {
    assert_eq!(
        cell_value_to_value(&CellValue::UInt8(255)),
        Value::Integer(255)
    );
    assert_eq!(
        cell_value_to_value(&CellValue::Int16(-2)),
        Value::Integer(-2)
    );
    assert_eq!(
        cell_value_to_value(&CellValue::UInt32(u32::MAX)),
        Value::Integer(4_294_967_295)
    );
    assert_eq!(
        cell_value_to_value(&CellValue::Float32(0.5)),
        Value::Float(0.5)
    );
    assert_eq!(
        cell_value_to_value(&CellValue::Float32(0.1)),
        Value::Float(0.1)
    );
    assert_eq!(
        cell_value_to_value(&CellValue::Float32(f32::MAX)),
        Value::Float(3.4028235e38)
    );
}
