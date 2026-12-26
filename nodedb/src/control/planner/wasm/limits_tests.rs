// SPDX-License-Identifier: BUSL-1.1

use super::*;

fn parse(list: &str) -> crate::Result<WasmLimits> {
    parse_limits(list, &WasmConfig::default())
}

#[test]
fn reads_both_limits_in_any_case() {
    let limits = parse("fuel = 500, Memory=131072").expect("valid list");
    assert_eq!(limits.fuel, Some(500));
    assert_eq!(limits.memory, Some(131_072));
}

#[test]
fn refuses_input_it_does_not_understand() {
    for list in [
        "",
        "FUEL",
        "FUEL = x",
        "FUEL = -1",
        "FUEL = 0",
        "FUEL = 18446744073709551615",
        "MEMORY = 1",
        "MEMORY = 18446744073709551615",
        "MEMORY = 65536)",
        "FUEL = 1, FUEL = 2",
        "TIME = 3",
    ] {
        assert!(parse(list).is_err(), "'{list}' must be refused");
    }
}
