// SPDX-License-Identifier: Apache-2.0

//! Offset window functions: lag, lead.

use nodedb_crs::CrsContext;
use nodedb_types::Value;

use super::arg::{arg_at, const_default_arg, const_usize_arg, eval_arg_values};
use super::helpers::set_window_col;
use super::spec::WindowFuncSpec;

pub(super) fn apply_lag(
    rows: &mut [(String, Value)],
    indices: &[usize],
    spec: &WindowFuncSpec,
    crs: &CrsContext<'_>,
) -> Result<(), crate::expr::EvalError> {
    let arg_values = eval_arg_values(rows, indices, spec, 0, crs)?;
    let offset = const_usize_arg(spec, 1, 1);
    let default = const_default_arg(spec, 2);

    for (pos, &i) in indices.iter().enumerate() {
        let val = if pos >= offset {
            arg_at(&arg_values, pos - offset)
        } else {
            default.clone()
        };
        set_window_col(&mut rows[i].1, &spec.alias, val);
    }
    Ok(())
}

pub(super) fn apply_lead(
    rows: &mut [(String, Value)],
    indices: &[usize],
    spec: &WindowFuncSpec,
    crs: &CrsContext<'_>,
) -> Result<(), crate::expr::EvalError> {
    let arg_values = eval_arg_values(rows, indices, spec, 0, crs)?;
    let offset = const_usize_arg(spec, 1, 1);
    let default = const_default_arg(spec, 2);

    for (pos, &i) in indices.iter().enumerate() {
        let val = if pos + offset < indices.len() {
            arg_at(&arg_values, pos + offset)
        } else {
            default.clone()
        };
        set_window_col(&mut rows[i].1, &spec.alias, val);
    }
    Ok(())
}
