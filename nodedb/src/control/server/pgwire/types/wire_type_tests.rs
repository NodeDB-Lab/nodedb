use super::*;

const ALL: [DdlColType; 17] = [
    DdlColType::Text,
    DdlColType::Int8,
    DdlColType::Int4,
    DdlColType::Int2,
    DdlColType::Float8,
    DdlColType::Float4,
    DdlColType::Bool,
    DdlColType::Bytea,
    DdlColType::Json,
    DdlColType::Jsonb,
    DdlColType::Timestamp,
    DdlColType::Timestamptz,
    DdlColType::Varchar,
    DdlColType::Float4Array,
    DdlColType::Float8Array,
    DdlColType::Numeric,
    DdlColType::Uuid,
];

/// Each column type advertises its own PostgreSQL type, and no two share
/// one.
#[test]
fn every_column_type_has_a_distinct_pg_type() {
    for (i, a) in ALL.iter().enumerate() {
        for b in ALL.iter().skip(i + 1) {
            assert_ne!(pg_type(*a), pg_type(*b), "{a:?} and {b:?}");
        }
    }
    assert_eq!(pg_type(DdlColType::Numeric), Type::NUMERIC);
    assert_eq!(pg_type(DdlColType::Uuid), Type::UUID);
    assert_eq!(pg_type(DdlColType::Float4Array), Type::FLOAT4_ARRAY);
}

/// Binary travels only for the types with a binary form. The text-form
/// types answer text under a binary request.
#[test]
fn binary_is_honoured_only_for_binary_capable_types() {
    for ct in ALL {
        let expected = if binary_capable(ct) {
            FieldFormat::Binary
        } else {
            FieldFormat::Text
        };
        assert_eq!(
            result_format(ct, &Format::UnifiedBinary, 0),
            expected,
            "{ct:?}"
        );
        assert_eq!(
            result_format(ct, &Format::UnifiedText, 0),
            FieldFormat::Text,
            "{ct:?}"
        );
    }
    for ct in [
        DdlColType::Bytea,
        DdlColType::Numeric,
        DdlColType::Uuid,
        DdlColType::Json,
        DdlColType::Float4Array,
        DdlColType::Float8Array,
    ] {
        assert!(!binary_capable(ct), "{ct:?} travels as text");
    }
}

/// A Bind with fewer codes than columns leaves the rest text.
#[test]
fn individual_codes_shorter_than_the_columns_default_to_text() {
    let requested = Format::Individual(vec![1]);
    assert_eq!(
        result_format(DdlColType::Int8, &requested, 0),
        FieldFormat::Binary
    );
    assert_eq!(
        result_format(DdlColType::Int8, &requested, 1),
        FieldFormat::Text
    );
}

/// The RowDescription field's format matches the format its cells use.
#[test]
fn result_fields_carry_the_effective_format() {
    let fields = result_fields(
        [
            ("n", DdlColType::Int8),
            ("price", DdlColType::Numeric),
            ("id", DdlColType::Uuid),
            ("ts", DdlColType::Timestamp),
        ],
        &Format::UnifiedBinary,
    );
    let formats: Vec<FieldFormat> = fields.iter().map(FieldInfo::format).collect();
    assert_eq!(
        formats,
        vec![
            FieldFormat::Binary,
            FieldFormat::Text,
            FieldFormat::Text,
            FieldFormat::Binary
        ]
    );
    assert_eq!(fields[1].datatype(), &Type::NUMERIC);
    assert_eq!(
        result_field("b", DdlColType::Bytea, FieldFormat::Binary).format(),
        FieldFormat::Text
    );
}
