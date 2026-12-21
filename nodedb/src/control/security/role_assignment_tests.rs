use super::*;

fn custom(name: &str) -> Role {
    Role::Custom(name.to_string())
}

#[test]
fn built_in_roles_are_always_assignable() {
    let roles = [
        Role::Superuser,
        Role::TenantAdmin,
        Role::ReadWrite,
        Role::ReadOnly,
        Role::Monitor,
    ];
    assert_eq!(check_assignable(&roles, 1, |_| None), Ok(()));
}

#[test]
fn an_undefined_custom_role_is_refused_by_name() {
    let roles = [Role::ReadWrite, custom("read_write")];
    assert_eq!(
        check_assignable(&roles, 1, |_| None),
        Err(RoleRefusal::Undefined {
            name: "read_write".into()
        })
    );
    assert_eq!(
        RoleRefusal::Undefined { name: "x".into() }.sqlstate(),
        "42704"
    );
}

#[test]
fn a_custom_role_is_assignable_only_in_its_own_tenant() {
    let lookup = |name: &str| (name == "analyst").then_some(7);
    assert_eq!(check_assignable(&[custom("analyst")], 7, lookup), Ok(()));
    assert!(check_assignable(&[custom("analyst")], 8, lookup).is_err());
}

#[test]
fn a_held_or_inherited_role_cannot_be_dropped() {
    let held = vec!["analyst".to_string()];
    let none: Vec<String> = Vec::new();
    assert_eq!(
        check_droppable(
            "analyst",
            [("bob", held.as_slice()), ("amy", none.as_slice())],
            []
        ),
        Err(RoleRefusal::HeldByUsers {
            name: "analyst".into(),
            users: vec!["bob".into()]
        })
    );
    assert_eq!(
        check_droppable(
            "analyst",
            [("amy", none.as_slice())],
            [("junior", "analyst")]
        ),
        Err(RoleRefusal::InheritedBy {
            name: "analyst".into(),
            children: vec!["junior".into()]
        })
    );
    assert_eq!(
        check_droppable("analyst", [("amy", none.as_slice())], [("junior", "")]),
        Ok(())
    );
}

/// A role still in use keeps the `2BP01` class as a `crate::Error`, and
/// its message names the role and its dependents with no tenant and no
/// CASCADE hint.
#[test]
fn a_role_in_use_is_a_dependent_objects_error() {
    use crate::control::server::pgwire::types::error_to_sqlstate;

    for refusal in [
        RoleRefusal::HeldByUsers {
            name: "analyst".into(),
            users: vec!["bob".into()],
        },
        RoleRefusal::InheritedBy {
            name: "analyst".into(),
            children: vec!["junior".into()],
        },
    ] {
        let message = refusal.to_string();
        let err = crate::Error::from(refusal);
        let (_, state, rendered) = error_to_sqlstate(&err);
        assert_eq!(state, "2BP01");
        assert_eq!(rendered, message);
        assert!(!rendered.contains("tenant"), "{rendered}");
        assert!(!rendered.contains("CASCADE"), "{rendered}");
        let public = crate::error_classify::classify(&err);
        assert_eq!(
            public.code(),
            nodedb_types::error::ErrorCode::DEPENDENT_OBJECTS_EXIST
        );
        assert_eq!(public.message(), message);
    }
}

#[test]
fn every_parsed_built_in_name_is_built_in() {
    for name in [
        "superuser",
        "cluster_admin",
        "tenant_admin",
        "readwrite",
        "readonly",
        "monitor",
    ] {
        assert!(is_builtin_role_name(name), "{name}");
    }
    assert!(!is_builtin_role_name("read_write"));
}
