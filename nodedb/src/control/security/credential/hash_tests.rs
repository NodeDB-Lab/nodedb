use super::*;
use crate::config::auth::Argon2Config;

fn weak_cfg() -> Argon2Config {
    // Minimal params: fast for tests, clearly weaker than strong_cfg.
    Argon2Config {
        memory_kib: 8,
        time_cost: 1,
        parallelism: 1,
        output_len: 32,
    }
}

fn strong_cfg() -> Argon2Config {
    // Stronger on all axes than weak_cfg.
    Argon2Config {
        memory_kib: 16,
        time_cost: 2,
        parallelism: 1,
        output_len: 32,
    }
}

/// Hash with weak params, verify with strong-params config → succeeds and
/// triggers a rehash whose stored hash embeds the strong params.
#[test]
fn weak_hash_triggers_rehash_with_strong_params() {
    let password = "correct_horse_battery";
    let stored = hash_password_argon2(password, &weak_cfg()).expect("hash");

    let outcome = verify_argon2_with_rehash(&stored, password, &strong_cfg());

    let new_hash = match outcome {
        VerifyOutcome::Ok { rehash: Some(h) } => h,
        VerifyOutcome::Ok { rehash: None } => {
            panic!("expected rehash but got Ok without rehash")
        }
        VerifyOutcome::WrongPassword => panic!("expected Ok, got WrongPassword"),
        VerifyOutcome::BadStoredHash => panic!("expected Ok, got BadStoredHash"),
    };

    // The new PHC string must embed the strong params.
    let new_parsed = PasswordHash::new(&new_hash).expect("parseable PHC");
    let sp = extract_params(&new_parsed).expect("params present");
    assert_eq!(sp.memory_kib, strong_cfg().memory_kib, "memory upgraded");
    assert_eq!(sp.time_cost, strong_cfg().time_cost, "time_cost upgraded");
    assert_eq!(sp.parallelism, strong_cfg().parallelism, "parallelism");
}

/// Hash with strong params, verify with same → succeeds, NO rehash.
#[test]
fn strong_hash_no_rehash_with_same_params() {
    let password = "correct_horse_battery";
    let stored = hash_password_argon2(password, &strong_cfg()).expect("hash");
    let stored_before = stored.clone();

    let outcome = verify_argon2_with_rehash(&stored, password, &strong_cfg());

    match outcome {
        VerifyOutcome::Ok { rehash: None } => {}
        VerifyOutcome::Ok { rehash: Some(_) } => {
            panic!("unexpected rehash when params are equal")
        }
        VerifyOutcome::WrongPassword => panic!("expected Ok, got WrongPassword"),
        VerifyOutcome::BadStoredHash => panic!("expected Ok, got BadStoredHash"),
    }

    // The stored hash is unchanged (byte-equal).
    assert_eq!(stored, stored_before);
}

/// Wrong password → no rehash, returns WrongPassword.
#[test]
fn wrong_password_no_rehash() {
    let stored = hash_password_argon2("correct", &weak_cfg()).expect("hash");
    let outcome = verify_argon2_with_rehash(&stored, "wrong", &strong_cfg());
    assert!(
        matches!(outcome, VerifyOutcome::WrongPassword),
        "expected WrongPassword"
    );
}

/// Garbage PHC string → BadStoredHash (not a panic).
#[test]
fn garbage_phc_returns_bad_stored_hash() {
    let outcome =
        verify_argon2_with_rehash("$notavalidphcstring$$$garbage", "password", &strong_cfg());
    assert!(
        matches!(outcome, VerifyOutcome::BadStoredHash),
        "expected BadStoredHash"
    );
}

/// Hash with strong params, verify with weak-params config → succeeds, NO
/// rehash (no-downgrade rule: stored is stronger than config).
#[test]
fn strong_hash_no_downgrade_when_config_is_weaker() {
    let password = "no_downgrade_test";
    let stored = hash_password_argon2(password, &strong_cfg()).expect("hash");

    let outcome = verify_argon2_with_rehash(&stored, password, &weak_cfg());

    match outcome {
        VerifyOutcome::Ok { rehash: None } => {}
        VerifyOutcome::Ok { rehash: Some(_) } => {
            panic!("no-downgrade violated: rehash triggered with weaker config")
        }
        VerifyOutcome::WrongPassword => panic!("expected Ok"),
        VerifyOutcome::BadStoredHash => panic!("expected Ok, got BadStoredHash"),
    }
}
