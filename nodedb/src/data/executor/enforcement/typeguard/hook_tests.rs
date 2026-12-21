use nodedb_types::TypeGuardFieldDef;

use super::*;

fn guards() -> Vec<CompiledTypeGuard> {
    let def = |field: &str, required: bool| TypeGuardFieldDef {
        field: field.to_string(),
        type_expr: "STRING".to_string(),
        required,
        check_expr: None,
        default_expr: None,
        value_expr: None,
    };
    let mut role = def("role", false);
    role.default_expr = Some("'user'".to_string());
    let mut slug = def("slug", false);
    slug.value_expr = Some("LOWER(title)".to_string());
    CompiledTypeGuard::compile_all("c", &[def("email", true), role, slug])
}

#[test]
fn document_scope_injects_then_validates() {
    let mut doc = serde_json::json!({ "title": "Hi", "email": "a@b.c" });
    enforce_type_guards(
        &guards(),
        &mut doc,
        GuardScope::Document,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("valid");
    assert_eq!(doc["role"], "user");
    assert_eq!(doc["slug"], "hi");

    let mut missing = serde_json::json!({ "title": "Hi" });
    let error = enforce_type_guards(
        &guards(),
        &mut missing,
        GuardScope::Document,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect_err("email is required");
    assert!(matches!(error, ErrorCode::TypeGuardViolation { .. }));
}

#[test]
fn assigned_scope_skips_unwritten_required_fields() {
    let mut doc = serde_json::json!({ "title": "New X" });
    let assigned = vec!["title".to_string()];
    enforce_type_guards(
        &guards(),
        &mut doc,
        GuardScope::Assigned(&assigned),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("email is not assigned");
    assert_eq!(doc["slug"], "new x");
}

#[test]
fn assigned_scope_validates_injected_fields() {
    let def = TypeGuardFieldDef {
        field: "n".to_string(),
        type_expr: "INT".to_string(),
        required: false,
        check_expr: None,
        default_expr: None,
        value_expr: Some("'text'".to_string()),
    };
    let guards = CompiledTypeGuard::compile_all("c", &[def]);
    let mut doc = serde_json::json!({ "other": 1 });
    let assigned = vec!["other".to_string()];
    let error = enforce_type_guards(
        &guards,
        &mut doc,
        GuardScope::Assigned(&assigned),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect_err("the injected value is not an INT");
    assert!(matches!(error, ErrorCode::TypeGuardViolation { .. }));
}

#[test]
fn inject_only_never_refuses() {
    let mut doc = serde_json::json!({ "title": "Hi" });
    enforce_type_guards(
        &guards(),
        &mut doc,
        GuardScope::InjectOnly,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("replay never refuses");
    assert_eq!(doc["slug"], "hi");
}

#[test]
fn value_overwrites_an_assigned_value() {
    let mut doc = serde_json::json!({ "title": "Hi", "email": "a@b.c", "slug": "zzz" });
    enforce_type_guards(
        &guards(),
        &mut doc,
        GuardScope::Document,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("valid");
    assert_eq!(doc["slug"], "hi");
}

#[test]
fn default_refills_a_null_assignment() {
    let mut doc = serde_json::json!({ "title": "Hi", "role": null });
    let assigned = vec!["role".to_string()];
    enforce_type_guards(
        &guards(),
        &mut doc,
        GuardScope::Assigned(&assigned),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("valid");
    assert_eq!(doc["role"], "user");
}
