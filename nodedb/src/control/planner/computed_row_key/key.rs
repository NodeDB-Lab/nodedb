// SPDX-License-Identifier: BUSL-1.1

//! The internal row key of a computed entry, and its alias for display.
//!
//! The key starts with NUL, which no wire identifier holds, so it never
//! meets a stored column. Every text a user reads shows the alias inside it.

/// The first character of every internal computed key.
use std::borrow::Cow;

const COMPUTED_KEY_MARK: char = '\0';

/// The internal row key of the computed entry `alias` at SELECT-list
/// `position`. The position keeps two entries with one alias apart.
pub fn computed_row_key(position: usize, alias: &str) -> String {
    format!("{COMPUTED_KEY_MARK}{position}:{alias}")
}

/// The alias a row key shows under.
///
/// An internal computed key shows the alias inside it. A qualified key
/// (`s.<key>`) shows its qualifier and that alias. Any other key shows as
/// itself.
pub fn computed_display_name(key: &str) -> Cow<'_, str> {
    if let Some(alias) = bare_alias(key) {
        return Cow::Borrowed(alias);
    }
    match key.rsplit_once('.') {
        Some((qualifier, column)) => match bare_alias(column) {
            Some(alias) => Cow::Owned(format!("{qualifier}.{alias}")),
            None => Cow::Borrowed(key),
        },
        None => Cow::Borrowed(key),
    }
}

/// The alias inside an unqualified internal key.
fn bare_alias(key: &str) -> Option<&str> {
    key.strip_prefix(COMPUTED_KEY_MARK)
        .and_then(|rest| rest.split_once(':'))
        .map(|(_, alias)| alias)
}

/// `text`, a `Debug` rendering of a plan, with each internal key shown as
/// its alias.
///
/// `Debug` renders the NUL mark of a key as the two characters `\0`, so a
/// key reads `\0<position>:<alias>`. That prefix is dropped. A NUL that no
/// position and colon follow stays.
pub fn decode_debug_text(text: &str) -> String {
    drop_key_marks(text, "\\0")
}

/// `text`, a message that can quote a row key, with each internal key shown
/// as its alias.
pub fn decode_text(text: &str) -> String {
    drop_key_marks(text, "\0")
}

/// `text` with each `<mark><position>:` prefix dropped.
fn drop_key_marks(text: &str, mark: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(mark) {
        out.push_str(&rest[..at]);
        let after = &rest[at + mark.len()..];
        let digits = after.bytes().take_while(u8::is_ascii_digit).count();
        match after[digits..].strip_prefix(':') {
            Some(tail) if digits > 0 => rest = tail,
            Some(_) | None => {
                out.push_str(mark);
                rest = after;
            }
        }
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_shows_its_alias() {
        let key = computed_row_key(2, "a");
        assert_ne!(key, "a");
        assert_eq!(computed_display_name(&key), "a");
        assert_eq!(computed_display_name(&format!("s.{key}")), "s.a");
        assert_eq!(computed_display_name("a"), "a");
        assert_eq!(computed_display_name("l.id"), "l.id");
    }

    #[test]
    fn a_debug_rendering_shows_aliases() {
        let key = computed_row_key(0, "neg");
        let text = format!("{:?}", vec![key, "\0x".to_string()]);
        assert_eq!(decode_debug_text(&text), "[\"neg\", \"\\0x\"]");
    }

    #[test]
    fn a_message_shows_aliases() {
        let key = computed_row_key(3, "u");
        assert_eq!(
            decode_text(&format!("column 's.{key}' is redacted")),
            "column 's.u' is redacted"
        );
    }
}
