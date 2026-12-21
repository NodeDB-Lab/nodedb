use super::*;

#[test]
fn every_wire_name_reads_back_as_its_type() {
    for ty in [
        DdlColType::Text,
        DdlColType::Int8,
        DdlColType::Timestamptz,
        DdlColType::Float4Array,
        DdlColType::Uuid,
    ] {
        assert_eq!(DdlColType::from_wire_name(ty.wire_name()), Some(ty));
    }
    assert_eq!(DdlColType::from_wire_name("int16"), None);
}
