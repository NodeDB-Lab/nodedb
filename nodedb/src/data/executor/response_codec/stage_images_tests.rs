use super::*;

#[test]
fn images_round_trip_with_typed_values() {
    let decimal = Value::Decimal(rust_decimal::Decimal::new(1234, 2));
    let fields = Value::Object(std::collections::HashMap::from([
        ("id".to_string(), Value::String("r1".into())),
        ("price".to_string(), decimal),
    ]));
    let images = StagedReturningImages {
        plans: vec![StagedPlanImages {
            plan: 2,
            collection: "orders".into(),
            rows: vec![StagedImageRow {
                key: b"r1".to_vec(),
                ordinal: 0,
                fields,
            }],
            rejected: 0,
        }],
    };
    let bytes = zerompk::to_msgpack_vec(&images).expect("encode images");
    let back: StagedReturningImages = zerompk::from_msgpack(&bytes).expect("decode images");
    assert_eq!(back, images);
}
