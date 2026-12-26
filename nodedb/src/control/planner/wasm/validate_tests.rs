use super::*;

/// `add(i32, i32) -> i32`, with `imports` after its types and `storage` (table
/// and memory sections) after its functions.
fn add_module(imports: &[u8], storage: &[u8]) -> Vec<u8> {
    [
        &b"\0asm\x01\0\0\0"[..],
        &[0x01, 0x07, 0x01, 0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7f],
        imports,
        &[0x03, 0x02, 0x01, 0x00],
        storage,
        &[0x07, 0x07, 0x01, 0x03, b'a', b'd', b'd', 0x00, 0x00],
        &[
            0x0a, 0x09, 0x01, 0x07, 0x00, 0x20, 0x00, 0x20, 0x01, 0x6a, 0x0b,
        ],
    ]
    .concat()
}

fn contract(function: &str, parameters: [&str; 2], return_type: &str) -> ModuleContract {
    ModuleContract {
        function: function.into(),
        parameter_types: parameters.map(String::from).to_vec(),
        return_type: return_type.into(),
        aggregate: false,
    }
}

#[test]
fn a_scalar_module_matches_its_export_and_signature() {
    let module = add_module(&[], &[]);
    let check = |c: ModuleContract| check_module_blocking(&module, &c);
    check(contract("add", ["INT", "INT"], "INT")).expect("matches");
    assert!(check(contract("sub", ["INT", "INT"], "INT")).is_err());
    assert!(check(contract("add", ["BIGINT", "INT"], "INT")).is_err());
    assert!(check(contract("add", ["INT", "INT"], "BIGINT")).is_err());
}
