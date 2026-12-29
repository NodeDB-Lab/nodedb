// SPDX-License-Identifier: Apache-2.0

//! Offset window functions: lag, lead.

use nodedb_crs::CrsContext;
use nodedb_types::Value;

use super::arg::{
    ArgValues, arg_at, const_default_arg, const_int_arg, eval_arg_values, position_at,
};
use super::helpers::set_window_col;
use super::spec::WindowFuncSpec;

pub(super) fn apply_lag(
    rows: &mut [(String, Value)],
    indices: &[usize],
    spec: &WindowFuncSpec,
    crs: &CrsContext<'_>,
) -> Result<(), crate::expr::EvalError> {
    let arg_values = eval_arg_values(rows, indices, spec, 0, crs)?;
    let back = const_int_arg(spec, 1, 1).map(i64::saturating_neg);
    write_offset_rows(rows, indices, spec, &arg_values, back);
    Ok(())
}

pub(super) fn apply_lead(
    rows: &mut [(String, Value)],
    indices: &[usize],
    spec: &WindowFuncSpec,
    crs: &CrsContext<'_>,
) -> Result<(), crate::expr::EvalError> {
    let arg_values = eval_arg_values(rows, indices, spec, 0, crs)?;
    write_offset_rows(rows, indices, spec, &arg_values, const_int_arg(spec, 1, 1));
    Ok(())
}

/// Give each row the argument value `delta` rows after it, or the default
/// outside the partition. A NULL `delta` gives NULL.
fn write_offset_rows(
    rows: &mut [(String, Value)],
    indices: &[usize],
    spec: &WindowFuncSpec,
    values: &ArgValues,
    delta: Option<i64>,
) {
    let default = const_default_arg(spec, 2);
    for (pos, &i) in indices.iter().enumerate() {
        let value = match delta {
            None => Value::Null,
            Some(delta) => match position_at(pos, delta, indices.len()) {
                Some(target) => arg_at(values, target),
                None => default.clone(),
            },
        };
        set_window_col(&mut rows[i].1, &spec.alias, value);
    }
}
