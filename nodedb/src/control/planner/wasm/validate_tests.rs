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
        memory_bytes: 65_536,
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

/// The module compiles and its export matches in every case below. Only what
/// it needs to start differs.
fn refusal(imports: &[u8], storage: &[u8]) -> Option<String> {
    let contract = contract("add", ["INT", "INT"], "INT");
    check_module_blocking(&add_module(imports, storage), &contract)
        .err()
        .map(|e| e.to_string())
}

#[test]
fn a_module_that_imports_is_refused() {
    // (import "m" "x" (memory 1))
    let import = [0x02, 0x08, 0x01, 0x01, b'm', 0x01, b'x', 0x02, 0x00, 0x01];
    let message = refusal(&import, &[]).expect("refused");
    assert!(message.contains("m.x"), "{message}");
}

#[test]
fn the_first_memory_size_fits_the_limit() {
    // (memory 1) and (memory 2) against a limit of one page.
    assert_eq!(refusal(&[], &[0x05, 0x03, 0x01, 0x00, 0x01]), None);
    let message = refusal(&[], &[0x05, 0x03, 0x01, 0x00, 0x02]).expect("refused");
    assert!(message.contains("MEMORY"), "{message}");
}

#[test]
fn two_memories_are_refused() {
    assert!(refusal(&[], &[0x05, 0x05, 0x02, 0x00, 0x00, 0x00, 0x00]).is_some());
}

#[test]
fn a_huge_table_is_refused() {
    // (table 1 funcref) and (table 200000 funcref)
    assert_eq!(refusal(&[], &[0x04, 0x04, 0x01, 0x70, 0x00, 0x01]), None);
    let huge = [0x04, 0x06, 0x01, 0x70, 0x00, 0xc0, 0x9a, 0x0c];
    let message = refusal(&[], &huge).expect("refused");
    assert!(message.contains("200000"), "{message}");
}

#[tokio::test]
async fn a_function_is_checked_against_its_own_declaration() {
    let module = add_module(&[], &[0x05, 0x03, 0x01, 0x00, 0x02]);
    let mut function = StoredFunction::wasm_for_test("add", None, Some(module));
    assert!(check_function(&function).await.is_err(), "one parameter");
    function.parameters.push(function.parameters[0].clone());
    check_function(&function).await.expect("matches");
    function.wasm_memory = 65_536;
    assert!(check_function(&function).await.is_err(), "two pages");
}
