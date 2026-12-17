use super::*;

#[test]
fn definition_keeps_grants_and_includes() {
    let (grants, includes) =
        parse_scope_definition(&["READ", "ON", "c,", "WRITE", "ON", "d", "INCLUDE", "'s'"])
            .unwrap();
    assert_eq!(
        grants,
        vec![
            ("read".to_string(), "c".to_string()),
            ("write".to_string(), "d".to_string())
        ]
    );
    assert_eq!(includes, vec!["s".to_string()]);
}

#[test]
fn a_quoted_name_followed_by_a_comma_loses_both_marks() {
    let (grants, includes) =
        parse_scope_definition(&["READ", "ON", "'c',", "INCLUDE", "'s',"]).unwrap();
    assert_eq!(grants, vec![("read".to_string(), "c".to_string())]);
    assert_eq!(includes, vec!["s".to_string()]);
}

#[test]
fn definition_refuses_an_unread_clause() {
    for parts in [
        &["REDA", "ON", "c"][..],
        &["READ", "ON", "c", "BOGUS"][..],
        &["READ", "c"][..],
        &["INCLUDE"][..],
    ] {
        let e = parse_scope_definition(parts).unwrap_err();
        assert_eq!(e.sqlstate, "42601", "{parts:?}");
    }
}
