use super::*;

fn make_def() -> PermissionTreeDef {
    PermissionTreeDef {
        resource_column: "id".into(),
        graph_index: "resource_tree".into(),
        permission_table: "permissions".into(),
        levels: default_levels(),
        read_level: DEFAULT_READ_LEVEL.into(),
        write_level: DEFAULT_WRITE_LEVEL.into(),
        delete_level: DEFAULT_DELETE_LEVEL.into(),
    }
}

#[test]
fn level_ordinal() {
    let def = make_def();
    assert_eq!(def.level_ordinal("none"), Some(0));
    assert_eq!(def.level_ordinal("viewer"), Some(1));
    assert_eq!(def.level_ordinal("owner"), Some(4));
    assert_eq!(def.level_ordinal("admin"), None);
}

#[test]
fn level_meets_requirement() {
    let def = make_def();
    assert!(def.level_meets_requirement("editor", "viewer"));
    assert!(def.level_meets_requirement("viewer", "viewer"));
    assert!(!def.level_meets_requirement("none", "viewer"));
    assert!(!def.level_meets_requirement("viewer", "editor"));
}

#[test]
fn custom_levels() {
    let def = PermissionTreeDef {
        resource_column: "id".into(),
        graph_index: "tree".into(),
        permission_table: "perms".into(),
        levels: vec![
            "denied".into(),
            "guest".into(),
            "member".into(),
            "admin".into(),
            "superadmin".into(),
        ],
        read_level: "guest".into(),
        write_level: "member".into(),
        delete_level: "admin".into(),
    };
    assert!(def.level_meets_requirement("member", "guest"));
    assert!(!def.level_meets_requirement("guest", "member"));
    assert!(def.level_meets_requirement("superadmin", "admin"));
    assert!(def.validate().is_ok());
}

#[test]
fn case_insensitive_levels() {
    let def = make_def();
    assert!(def.level_meets_requirement("Viewer", "viewer"));
    assert!(def.level_meets_requirement("EDITOR", "viewer"));
}

#[test]
fn validate_rejects_bad_config() {
    let mut def = make_def();
    def.levels = vec!["only_one".into()];
    assert!(def.validate().is_err());

    let mut def = make_def();
    def.read_level = "nonexistent".into();
    assert!(def.validate().is_err());

    let mut def = make_def();
    def.resource_column = String::new();
    assert!(def.validate().is_err());
}
