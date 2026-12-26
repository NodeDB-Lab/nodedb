use super::*;

#[test]
fn export_names_are_consistent() {
    assert_eq!(SCALAR_EXPORT, "invoke");
    assert_eq!(AGG_INIT, "agg_init");
    assert_eq!(AGG_ACCUMULATE, "agg_accumulate");
    assert_eq!(AGG_MERGE, "agg_merge");
    assert_eq!(AGG_FINALIZE, "agg_finalize");
}

#[test]
fn resolve_scalar_export_checks_named_then_invoke() {
    // Minimal module exporting (func (export "invoke") (param i32) (result i32))
    const INVOKE_WASM: &[u8] = &[
        0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, // magic + version
        0x01, 0x06, 0x01, 0x60, 0x01, 0x7f, 0x01, 0x7f, // type: (i32) -> i32
        0x03, 0x02, 0x01, 0x00, // func section
        0x07, 0x0a, 0x01, 0x06, b'i', b'n', b'v', b'o', b'k', b'e', 0x00, 0x00, // export
        0x0a, 0x06, 0x01, 0x04, 0x00, 0x20, 0x00, 0x0b, // code
    ];
    let engine = wasmtime::Engine::default();
    let module = wasmtime::Module::new(&engine, INVOKE_WASM).expect("compile");
    assert_eq!(
        resolve_scalar_export(&module, "missing").expect("fallback to invoke"),
        SCALAR_EXPORT
    );
    // Empty module exports nothing.
    const EMPTY_WASM: &[u8] = &[0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
    let empty = wasmtime::Module::new(&engine, EMPTY_WASM).expect("compile empty");
    assert!(resolve_scalar_export(&empty, "add").is_err());
}
