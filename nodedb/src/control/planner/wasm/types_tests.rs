use super::*;

#[test]
fn sql_to_wasm_mapping() {
    assert!(sql_type_to_wasm("INT").is_some());
    assert!(sql_type_to_wasm("BIGINT").is_some());
    assert!(sql_type_to_wasm("FLOAT").is_some());
    assert!(sql_type_to_wasm("DOUBLE").is_some());
    assert!(sql_type_to_wasm("BOOLEAN").is_some());
    assert!(sql_type_to_wasm("TEXT").is_some());
    assert!(sql_type_to_wasm("UNKNOWN_TYPE").is_none());
}

#[test]
fn wasm_to_sql_mapping() {
    assert_eq!(wasm_type_to_sql(&ValType::I32), "INT");
    assert_eq!(wasm_type_to_sql(&ValType::I64), "BIGINT");
    assert_eq!(wasm_type_to_sql(&ValType::F32), "FLOAT");
    assert_eq!(wasm_type_to_sql(&ValType::F64), "DOUBLE");
}

#[test]
fn valtype_eq_works() {
    assert!(valtype_eq(&ValType::I32, &ValType::I32));
    assert!(!valtype_eq(&ValType::I32, &ValType::I64));
}

#[test]
fn a_number_maps_to_its_declared_width() {
    let same = |sql: &str, wasm: ValType| {
        let got = sql_type_to_wasm(sql).unwrap_or_else(|| panic!("{sql} maps"));
        assert!(valtype_eq(&got, &wasm), "{sql}: got {got:?}");
    };
    for sql in ["FLOAT", "DOUBLE", "DOUBLE PRECISION", "FLOAT8"] {
        same(sql, ValType::F64);
    }
    for sql in ["REAL", "FLOAT4", "FLOAT32"] {
        same(sql, ValType::F32);
    }
    for sql in ["SMALLINT", "INT", "INTEGER", "INT4"] {
        same(sql, ValType::I32);
    }
    for sql in ["BIGINT", "INT8", "INT64"] {
        same(sql, ValType::I64);
    }
}
