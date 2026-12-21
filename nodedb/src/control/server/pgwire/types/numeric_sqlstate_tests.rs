use nodedb_types::error::ErrorCode;

use super::*;
use crate::control::server::shared::ddl::result::code_for_sqlstate;

fn class(state: &str) -> &str {
    state.get(..2).unwrap_or(state)
}

fn is_internal(code: ErrorCode) -> bool {
    INTERNAL_CODES.iter().any(|(internal, _)| *internal == code)
}

/// Every public code renders a class of its own, unless it names a
/// server-side fault.
#[test]
fn every_client_class_code_has_a_sqlstate() {
    for &code in ErrorCode::ALL {
        let state = numeric_code_to_sqlstate(code);
        if is_internal(code) {
            assert_eq!(state, sqlstate::INTERNAL_ERROR, "{code} is internal");
        } else {
            assert_ne!(state, sqlstate::INTERNAL_ERROR, "{code} has no SQLSTATE");
        }
    }
}

/// Native code to SQLSTATE and back returns the same code. A code whose
/// SQLSTATE another code owns returns the owner, which renders the same
/// class.
#[test]
fn every_client_class_code_round_trips_through_its_sqlstate() {
    for &code in ErrorCode::ALL {
        if is_internal(code) {
            continue;
        }
        let state = numeric_code_to_sqlstate(code);
        let back = code_for_sqlstate(state);
        if NO_DEFAULT_SQLSTATE.contains(&code) {
            assert_eq!(
                back,
                ErrorCode::INTERNAL,
                "{code} renders {state}, which has no default"
            );
            continue;
        }
        match SHARED_SQLSTATE.iter().find(|(shared, _)| *shared == code) {
            Some((_, owner)) => {
                assert_eq!(back, *owner, "{code} renders {state}, owned by {owner}");
                assert_eq!(
                    class(numeric_code_to_sqlstate(*owner)),
                    class(state),
                    "{code} and its owner {owner} render different classes"
                );
            }
            None => assert_eq!(back, code, "{code} renders {state}, read back as {back}"),
        }
    }
}

/// Both lists name only codes that exist, and no code twice.
#[test]
fn the_allowlists_are_well_formed() {
    for (code, reason) in INTERNAL_CODES {
        assert!(ErrorCode::ALL.contains(code), "{code}");
        assert!(!reason.is_empty(), "{code} has no reason");
    }
    for (code, owner) in SHARED_SQLSTATE {
        assert!(!is_internal(*code), "{code} is both internal and shared");
        assert!(
            !is_internal(*owner),
            "{owner} owns a SQLSTATE but is internal"
        );
        assert_ne!(code, owner, "{code} owns its own SQLSTATE");
        assert!(
            !NO_DEFAULT_SQLSTATE.contains(code),
            "{code} is both shared and no-default"
        );
    }
    for code in NO_DEFAULT_SQLSTATE {
        assert!(
            !is_internal(*code),
            "{code} is both internal and no-default"
        );
    }
}
