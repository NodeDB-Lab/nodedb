// SPDX-License-Identifier: BUSL-1.1

use super::*;

fn superuser(user_id: u64, username: &str) -> StoredUser {
    StoredUser {
        user_id,
        username: username.to_string(),
        tenant_id: 0,
        password_hash: String::new(),
        scram_salt: Vec::new(),
        scram_salted_password: Vec::new(),
        roles: vec!["superuser".to_string()],
        is_superuser: true,
        is_active: true,
        is_service_account: false,
        created_at: 1,
        updated_at: 1,
        password_expires_at: 0,
        must_change_password: false,
        password_changed_at: 1,
        default_database_id: 0,
        accessible_databases: Vec::new(),
        superuser_since: 0,
    }
}

/// A catalog with superusers `a`, `b` and `c`.
fn catalog_of_three() -> (SystemCatalog, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("open catalog");
    for (id, name) in [(1, "a"), (2, "b"), (3, "c")] {
        catalog.put_user(&superuser(id, name)).expect("put user");
    }
    (catalog, dir)
}

fn census(eligible: &[&str], pending: &[&str]) -> Census {
    Census {
        eligible: eligible.iter().map(ToString::to_string).collect(),
        pending: pending.iter().map(|name| (name.to_string(), 1)).collect(),
    }
}

fn drop_user(name: &str) -> CatalogEntry {
    CatalogEntry::DropUser {
        username: name.to_string(),
    }
}

/// A batch that drops two of three eligible superusers keeps one, so the
/// last-superuser rule passes it. Two-person mode refuses it.
#[test]
fn a_batch_leaving_one_eligible_superuser_is_refused_in_two_person_mode() {
    let (catalog, _dir) = catalog_of_three();
    let batch = [drop_user("a"), drop_user("b")];
    let all = census(&["a", "b", "c"], &[]);

    check_batch(batch.iter(), &catalog).expect("one superuser remains");
    let err = check_two_person_batch(batch.iter(), &catalog, Some(&all))
        .expect_err("one eligible superuser would remain");
    assert!(
        matches!(&err, crate::Error::ObjectNotInPrerequisiteState { object, .. } if object == "a"),
        "{err:?}"
    );
    assert!(err.to_string().contains("only 1 would remain"), "{err}");

    check_two_person_batch(batch.iter(), &catalog, None).expect("the mode is off");
    check_two_person_batch([drop_user("a")].iter(), &catalog, Some(&all))
        .expect("two eligible superusers remain");
}

/// A pending superuser does not count, and dropping one does not lower the
/// count.
#[test]
fn pending_superusers_do_not_count() {
    let (catalog, _dir) = catalog_of_three();
    let two_eligible = census(&["a", "b"], &["c"]);

    check_two_person_batch([drop_user("c")].iter(), &catalog, Some(&two_eligible))
        .expect("dropping a pending superuser keeps both eligible ones");
    check_two_person_batch([drop_user("a")].iter(), &catalog, Some(&two_eligible))
        .expect_err("c is pending, so only b would remain eligible");
}

/// A demotion counts as a removal.
#[test]
fn a_demotion_in_the_batch_counts_as_a_removal() {
    let (catalog, _dir) = catalog_of_three();
    let mut demoted = superuser(2, "b");
    demoted.is_superuser = false;
    demoted.roles = vec!["readonly".to_string()];
    let batch = [drop_user("a"), CatalogEntry::PutUser(Box::new(demoted))];
    check_two_person_batch(batch.iter(), &catalog, Some(&census(&["a", "b", "c"], &[])))
        .expect_err("only c would remain eligible");
}
