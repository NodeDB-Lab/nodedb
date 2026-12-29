use super::*;

/// An SRID fault fails the statement with SQLSTATE `22000`.
#[test]
fn srid_faults_are_data_exceptions() {
    for e in [
        nodedb_query::EvalError::Crs {
            function: "st_transform",
            source: nodedb_crs::UnknownSrid::Undefined { code: 999 },
        },
        nodedb_query::EvalError::MixedSrid {
            function: "st_intersects",
            left: 4326,
            right: 32648,
        },
        nodedb_query::EvalError::Transform {
            function: "st_transform",
            source: nodedb_crs::CrsError::OutOfDomain {
                srid: nodedb_crs::Srid::new(32648).expect("srid"),
                x: f64::NAN,
                y: 0.0,
                reason: nodedb_crs::DomainReason::NonFinite,
            },
        },
    ] {
        let text = e.to_string();
        match Error::from(e) {
            Error::DataException { detail } => assert_eq!(detail, text),
            other => panic!("expected Error::DataException, got {other:?}"),
        }
    }
}

/// A logarithm fault keeps `2201E`, and the others `2201F`.
#[test]
fn math_domain_faults_keep_their_subclass() {
    use nodedb_query::expr::MathDomain;
    match Error::from(nodedb_query::EvalError::MathDomain(MathDomain::LogOfZero)) {
        Error::InvalidArgumentForLogarithm { detail } => {
            assert_eq!(detail, "cannot take logarithm of zero")
        }
        other => panic!("expected Error::InvalidArgumentForLogarithm, got {other:?}"),
    }
    match Error::from(nodedb_query::EvalError::MathDomain(
        MathDomain::SqrtOfNegative,
    )) {
        Error::InvalidArgumentForPowerFunction { detail } => {
            assert_eq!(detail, "cannot take square root of a negative number")
        }
        other => panic!("expected Error::InvalidArgumentForPowerFunction, got {other:?}"),
    }
}

/// An out-of-range result, and NaN or an infinity cast to numeric, are
/// `22003`.
#[test]
fn range_faults_keep_their_class() {
    let e = nodedb_query::EvalError::OutOfRange(nodedb_query::expr::OutOfRange::Bigint);
    match Error::from(e) {
        Error::NumericValueOutOfRange { detail } => assert_eq!(detail, "bigint out of range"),
        other => panic!("expected Error::NumericValueOutOfRange, got {other:?}"),
    }
    let e = nodedb_query::EvalError::NumericSpecialValue { value: "NaN" };
    match Error::from(e) {
        Error::NumericValueOutOfRange { detail } => {
            assert_eq!(detail, "cannot convert NaN to numeric")
        }
        other => panic!("expected Error::NumericValueOutOfRange, got {other:?}"),
    }
}

#[test]
fn ntile_argument_value_fault_keeps_sqlstate_22014() {
    let e = nodedb_query::EvalError::ArgumentValue {
        function: "ntile",
        position: 1,
        reason: "must be greater than zero".into(),
    };
    let mapped = Error::from(e);
    let (_, sqlstate, _) = crate::control::server::pgwire::types::error_to_sqlstate(&mapped);
    assert_eq!(
        sqlstate,
        nodedb_types::error::sqlstate::INVALID_ARGUMENT_FOR_NTILE_FUNCTION
    );
}
