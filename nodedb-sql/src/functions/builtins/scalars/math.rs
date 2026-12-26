// SPDX-License-Identifier: Apache-2.0

//! Math scalar function registrations.
//!
//! The plan-time existence gate
//! (`resolver::expr::functions::convert_function_depth`) rejects any name
//! missing here, so this list is audited to match every match arm in
//! `nodedb_query::functions::math::try_eval` exactly: `abs`, `ceil` /
//! `ceiling`, `floor`, `round`, `power` / `pow`, `sqrt`, `mod`, `sign`,
//! `log` / `ln`, `log10`, `log2`, `exp`. Before this audit only `abs`,
//! `ceil`, `floor`, and `round` were registered — the rest resolved at
//! runtime but were unreachable from SQL because the gate rejected them
//! first. Keep both lists in sync.

use crate::functions::arg_types;
use crate::functions::registry::{FunctionCategory::Scalar, FunctionMeta};

use super::super::helpers::{m, no_trigger};

pub(super) fn math_functions() -> Vec<FunctionMeta> {
    vec![
        m(
            "abs",
            Scalar,
            1,
            1,
            no_trigger(),
            None,
            arg_types::MATH_1_ARGS,
        ),
        m(
            "ceil",
            Scalar,
            1,
            1,
            no_trigger(),
            None,
            arg_types::MATH_1_ARGS,
        ),
        m(
            "floor",
            Scalar,
            1,
            1,
            no_trigger(),
            None,
            arg_types::MATH_1_ARGS,
        ),
        m(
            "round",
            Scalar,
            1,
            3,
            no_trigger(),
            None,
            arg_types::ROUND_ARGS,
        ),
        // `ceiling` is an alias for `ceil` — same
        // `nodedb_query::functions::math::try_eval` match arm
        // (`"ceil" | "ceiling"`).
        m(
            "ceiling",
            Scalar,
            1,
            1,
            no_trigger(),
            None,
            arg_types::MATH_1_ARGS,
        ),
        m(
            "sqrt",
            Scalar,
            1,
            1,
            no_trigger(),
            None,
            arg_types::MATH_1_ARGS,
        ),
        // `mod(a, b)`: the zero-modulus arm raises `EvalError::DivisionByZero`
        // at the runtime evaluator rather than folding to
        // NULL — this registration only gates existence/arity, not that
        // runtime behavior.
        m(
            "mod",
            Scalar,
            2,
            2,
            no_trigger(),
            None,
            arg_types::MATH_2_ARGS,
        ),
        m(
            "power",
            Scalar,
            2,
            2,
            no_trigger(),
            None,
            arg_types::MATH_2_ARGS,
        ),
        // `pow` is an alias for `power` — same
        // `nodedb_query::functions::math::try_eval` match arm (`"power" | "pow"`).
        m(
            "pow",
            Scalar,
            2,
            2,
            no_trigger(),
            None,
            arg_types::MATH_2_ARGS,
        ),
        m(
            "sign",
            Scalar,
            1,
            1,
            no_trigger(),
            None,
            arg_types::MATH_1_ARGS,
        ),
        m(
            "log",
            Scalar,
            1,
            2,
            no_trigger(),
            None,
            arg_types::MATH_2_ARGS,
        ),
        // `ln` is natural log; `log(x)` is base-10 and `log(b, x)` is base-b.
        m(
            "ln",
            Scalar,
            1,
            1,
            no_trigger(),
            None,
            arg_types::MATH_1_ARGS,
        ),
        m(
            "log10",
            Scalar,
            1,
            1,
            no_trigger(),
            None,
            arg_types::MATH_1_ARGS,
        ),
        m(
            "log2",
            Scalar,
            1,
            1,
            no_trigger(),
            None,
            arg_types::MATH_1_ARGS,
        ),
        m(
            "exp",
            Scalar,
            1,
            1,
            no_trigger(),
            None,
            arg_types::MATH_1_ARGS,
        ),
    ]
}

#[cfg(test)]
mod tests {
    use crate::catalog::SqlCatalogError;
    use crate::error::SqlError;
    use crate::types::{CollectionInfo, SqlCatalog, SqlPlan, SqlValue};
    use nodedb_types::DatabaseId;

    struct EmptyCatalog;

    impl SqlCatalog for EmptyCatalog {
        fn get_collection(
            &self,
            _database_id: DatabaseId,
            _name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            Ok(None)
        }
    }

    fn constant_scalar(sql: &str) -> Result<SqlValue, SqlError> {
        let plans = crate::plan_sql(sql, &EmptyCatalog)?;
        match plans.into_iter().next().expect("plan") {
            SqlPlan::ConstantResult { values, .. } => Ok(values[0].clone()),
            other => panic!("expected ConstantResult, got {other:?}"),
        }
    }

    #[test]
    fn round_three_arg_and_log_two_arg_plan_and_fold() {
        assert_eq!(
            constant_scalar("SELECT round(2.5, 0, 'HALF_EVEN')").unwrap(),
            SqlValue::Decimal(rust_decimal::Decimal::from(2))
        );
        assert_eq!(
            constant_scalar("SELECT log(2, 8)").unwrap(),
            SqlValue::Decimal(rust_decimal::Decimal::from_str_exact("3.0000000000000000").unwrap())
        );
        assert!(matches!(
            constant_scalar("SELECT round(2.5, 0, 'BOGUS')"),
            Err(SqlError::DataException { .. })
        ));
        assert!(matches!(
            constant_scalar("SELECT log(1.0, 5.0)"),
            Err(SqlError::DivisionByZero)
        ));
    }
}
