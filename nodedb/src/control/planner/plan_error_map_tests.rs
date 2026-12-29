use super::*;
use crate::types::TenantId;

#[test]
fn a_value_out_of_range_is_numeric_value_out_of_range() {
    let error = nodedb_sql::SqlError::IntegerOutOfRange {
        column: "qty".into(),
        value: 1 << 40,
        declared_type: "integer",
    };
    match map_plan_error(error, TenantId::new(1)) {
        crate::Error::NumericValueOutOfRange { detail } => {
            assert!(detail.contains("out of range"))
        }
        other => panic!("expected numeric value out of range, got {other:?}"),
    }
}

#[test]
fn an_unsupported_constraint_is_feature_not_supported() {
    let error = nodedb_sql::SqlError::UnsupportedConstraint {
        feature: "EXCLUDE".into(),
        hint: "use a unique index".into(),
    };
    assert!(matches!(
        map_plan_error(error, TenantId::new(1)),
        crate::Error::FeatureNotSupported { .. }
    ));
}

#[test]
fn a_recursion_cap_is_a_program_limit() {
    let error = nodedb_sql::SqlError::RecursionDepthExceeded {
        cte_name: "walk".into(),
        max_depth: 100,
    };
    assert!(matches!(
        map_plan_error(error, TenantId::new(1)),
        crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::RecursionDepthExceeded {
            max_depth: 100,
            ..
        })
    ));
}

#[test]
fn a_datetime_field_overflow_maps_to_datetime_field_overflow() {
    let error = nodedb_sql::SqlError::DatetimeFieldOverflow {
        type_name: "date",
        text: "2024-02-30".into(),
    };
    assert!(matches!(
        map_plan_error(error, TenantId::new(1)),
        crate::Error::DatetimeFieldOverflow { .. }
    ));
}

#[test]
fn an_invalid_ntile_argument_maps_to_sqlstate_22014() {
    let error = nodedb_sql::SqlError::InvalidNtileArgument {
        detail: "argument of ntile must be greater than zero".into(),
    };
    let mapped = map_plan_error(error, TenantId::new(1));
    let (_, sqlstate, _) = crate::control::server::pgwire::types::error_to_sqlstate(&mapped);
    assert_eq!(
        sqlstate,
        nodedb_types::error::sqlstate::INVALID_ARGUMENT_FOR_NTILE_FUNCTION
    );
}
