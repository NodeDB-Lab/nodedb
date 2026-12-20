// SPDX-License-Identifier: Apache-2.0

//! Simple Moving Average (SMA) with compensated summation.

/// Compute a simple moving average over a sliding window.
///
/// Uses Neumaier compensated summation to minimise floating-point drift across
/// the running window, while tracking non-finite samples separately so a
/// transient `NaN`, `±Infinity`, or finite overflow does not poison later
/// windows. Returns `None` for positions where fewer than `window` samples are
/// available.
pub fn ts_moving_avg(values: &[f64], window: usize) -> Vec<Option<f64>> {
    let n = values.len();
    if n == 0 || window == 0 {
        return vec![None; n];
    }

    let mut result = Vec::with_capacity(n);
    let mut sum = 0.0_f64;
    let mut comp = 0.0_f64;
    let mut non_finite = NonFiniteCounts::default();

    for i in 0..n {
        let val = values[i];
        if val.is_finite() {
            neumaier_add(&mut sum, &mut comp, val);
        } else {
            non_finite.record(val);
        }

        if i + 1 < window {
            result.push(None);
            continue;
        }

        if i >= window {
            let leaving = values[i - window];
            if leaving.is_finite() {
                if sum.is_finite() && comp.is_finite() {
                    neumaier_add(&mut sum, &mut comp, -leaving);
                } else {
                    (sum, comp) = neumaier_sum_finite(&values[i + 1 - window..=i]);
                }
            } else {
                non_finite.remove(leaving);
            }
        }

        let avg = match non_finite.window_value() {
            Some(v) => v,
            None => {
                let total = sum + comp;
                if total.is_finite() {
                    total / window as f64
                } else if sum.is_finite() && comp.is_finite() {
                    // `sum + comp` overflows while the mean does not. Divide
                    // each part before it is added.
                    let scale = window as f64;
                    sum / scale + comp / scale
                } else {
                    // The sum overflowed but the mean may not. Scale each
                    // sample before it is added.
                    let scale = window as f64;
                    values[i + 1 - window..=i].iter().map(|v| v / scale).sum()
                }
            }
        };
        result.push(Some(avg));
    }
    result
}

#[derive(Default)]
struct NonFiniteCounts {
    nan: usize,
    pos_inf: usize,
    neg_inf: usize,
}

impl NonFiniteCounts {
    fn record(&mut self, val: f64) {
        if val.is_nan() {
            self.nan += 1;
        } else if val.is_sign_positive() {
            self.pos_inf += 1;
        } else {
            self.neg_inf += 1;
        }
    }

    fn remove(&mut self, val: f64) {
        if val.is_nan() {
            self.nan -= 1;
        } else if val.is_sign_positive() {
            self.pos_inf -= 1;
        } else {
            self.neg_inf -= 1;
        }
    }

    fn window_value(&self) -> Option<f64> {
        if self.nan > 0 || (self.pos_inf > 0 && self.neg_inf > 0) {
            Some(f64::NAN)
        } else if self.pos_inf > 0 {
            Some(f64::INFINITY)
        } else if self.neg_inf > 0 {
            Some(f64::NEG_INFINITY)
        } else {
            None
        }
    }
}

fn neumaier_sum_finite(values: &[f64]) -> (f64, f64) {
    let mut sum = 0.0_f64;
    let mut comp = 0.0_f64;
    for &val in values {
        if val.is_finite() {
            neumaier_add(&mut sum, &mut comp, val);
        }
    }
    (sum, comp)
}

/// Neumaier compensated addition: adds `val` to `sum` with error tracked in `comp`.
#[inline]
fn neumaier_add(sum: &mut f64, comp: &mut f64, val: f64) {
    let t = *sum + val;
    if sum.abs() >= val.abs() {
        *comp += (*sum - t) + val;
    } else {
        *comp += (val - t) + *sum;
    }
    *sum = t;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_3() {
        let r = ts_moving_avg(&[1.0, 2.0, 3.0, 4.0, 5.0], 3);
        assert!(r[0].is_none());
        assert!(r[1].is_none());
        assert!((r[2].unwrap() - 2.0).abs() < 1e-12); // (1+2+3)/3
        assert!((r[3].unwrap() - 3.0).abs() < 1e-12); // (2+3+4)/3
        assert!((r[4].unwrap() - 4.0).abs() < 1e-12); // (3+4+5)/3
    }

    #[test]
    fn window_1() {
        let r = ts_moving_avg(&[10.0, 20.0, 30.0], 1);
        assert!((r[0].unwrap() - 10.0).abs() < 1e-12);
        assert!((r[1].unwrap() - 20.0).abs() < 1e-12);
    }

    #[test]
    fn window_exceeds_length() {
        let r = ts_moving_avg(&[1.0, 2.0], 5);
        assert!(r.iter().all(|v| v.is_none()));
    }

    #[test]
    fn kahan_precision() {
        // Many small values where naive summation would drift.
        let vals: Vec<f64> = (0..10_000).map(|_| 0.1).collect();
        let r = ts_moving_avg(&vals, 10_000);
        let avg = r.last().unwrap().unwrap();
        assert!((avg - 0.1).abs() < 1e-10);
    }

    #[test]
    fn empty_and_zero_window() {
        assert!(ts_moving_avg(&[], 3).is_empty());
        assert!(ts_moving_avg(&[1.0], 0).iter().all(|v| v.is_none()));
    }

    #[test]
    fn recovers_after_nan_leaves_window() {
        let r = ts_moving_avg(&[1.0, f64::NAN, 2.0, 3.0, 4.0], 2);
        assert!(r[0].is_none());
        assert!(r[1].unwrap().is_nan());
        assert!(r[2].unwrap().is_nan());
        assert!((r[3].unwrap() - 2.5).abs() < 1e-12);
        assert!((r[4].unwrap() - 3.5).abs() < 1e-12);
    }

    #[test]
    fn recovers_after_pos_and_neg_inf_leave_window() {
        let pos = ts_moving_avg(&[1.0, f64::INFINITY, 2.0, 3.0, 4.0], 2);
        assert!(pos[0].is_none());
        assert_eq!(pos[1], Some(f64::INFINITY));
        assert_eq!(pos[2], Some(f64::INFINITY));
        assert!((pos[3].unwrap() - 2.5).abs() < 1e-12);
        assert!((pos[4].unwrap() - 3.5).abs() < 1e-12);

        let neg = ts_moving_avg(&[1.0, f64::NEG_INFINITY, 2.0, 3.0], 2);
        assert!(neg[0].is_none());
        assert_eq!(neg[1], Some(f64::NEG_INFINITY));
        assert_eq!(neg[2], Some(f64::NEG_INFINITY));
        assert!((neg[3].unwrap() - 2.5).abs() < 1e-12);

        let mixed = ts_moving_avg(&[f64::INFINITY, f64::NEG_INFINITY, 2.0, 4.0], 2);
        assert!(mixed[0].is_none());
        assert!(mixed[1].unwrap().is_nan());
        assert_eq!(mixed[2], Some(f64::NEG_INFINITY));
        assert!((mixed[3].unwrap() - 3.0).abs() < 1e-12);
    }

    #[test]
    fn recovers_after_finite_overflow() {
        let r = ts_moving_avg(&[f64::MAX, f64::MAX, 2.0, 4.0], 2);
        assert!(r[0].is_none());
        assert_eq!(r[1], Some(f64::MAX));
        assert_eq!(r[2], Some(f64::MAX / 2.0));
        assert!((r[3].unwrap() - 3.0).abs() < 1e-12);
    }

    #[test]
    fn a_finite_mean_survives_a_sum_that_overflows_only_after_compensation() {
        let values = [-2e291, 1e292, f64::MAX, 1.5e291];
        let r = ts_moving_avg(&values, 2);
        let mean = r[2].expect("a full window");
        assert!(mean.is_finite(), "mean was {mean}");
        let exact = f64::MAX / 2.0 + 1e292 / 2.0;
        assert!(((mean - exact) / exact).abs() < 1e-12, "mean was {mean}");
    }
}
