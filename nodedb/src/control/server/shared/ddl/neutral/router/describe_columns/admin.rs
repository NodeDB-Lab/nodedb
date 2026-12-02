// SPDX-License-Identifier: BUSL-1.1

//! Describe arms of `string_admin.rs`, in its order.

use crate::control::server::response_shape::types::ColumnSpec;

use super::super::super::{apikey, auth_key, auth_user, blacklist};

pub(super) fn describe(upper: &str) -> Option<&'static [ColumnSpec]> {
    if upper.starts_with("CREATE API KEY ") {
        return Some(apikey::CREATE_API_KEY_COLUMNS);
    }
    if upper.starts_with("LIST API KEYS") {
        return Some(apikey::LIST_API_KEYS_COLUMNS);
    }
    if upper.starts_with("CREATE AUTH KEY ") {
        return Some(auth_key::CREATE_AUTH_KEY_COLUMNS);
    }
    if upper.starts_with("ROTATE AUTH KEY ") {
        return Some(auth_key::ROTATE_AUTH_KEY_COLUMNS);
    }
    if upper.starts_with("LIST AUTH KEYS") {
        return Some(auth_key::LIST_AUTH_KEYS_COLUMNS);
    }
    if upper.starts_with("SHOW AUTH USERS") {
        return Some(auth_user::SHOW_AUTH_USERS_COLUMNS);
    }
    if upper.starts_with("SHOW BLACKLIST") {
        return Some(blacklist::SHOW_BLACKLIST_COLUMNS);
    }
    None
}
