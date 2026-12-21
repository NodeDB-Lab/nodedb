// SPDX-License-Identifier: BUSL-1.1

//! Last-stop wire safety for pgwire `ErrorResponse` field values.
//!
//! An `ErrorResponse` is a sequence of `(field_code, value)` pairs, each value a
//! NUL-terminated C string, followed by a zero terminator byte. The pgwire
//! encoder writes a value's bytes verbatim (`put_cstring` —
//! `buf.put_slice(input.as_bytes()); buf.put_u8(b'\0')`), so a value carrying an
//! *interior* NUL is written as-is and the reader cannot tell it from a field
//! terminator.
//!
//! The client walk (`postgres-protocol`'s `ErrorFields::next`) then splits that
//! field at the interior NUL and reads the rest of the SAME value as the next
//! field's type byte. What happens next depends on the bytes that follow:
//!
//! - The re-read lands a zero type byte while the frame still has bytes left →
//!   `invalid message length: error fields is not drained`. The client raises a
//!   protocol parse error, so the diagnostic is not garbled, it is *absent* —
//!   along with the SQLSTATE that would have told the client whether to retry.
//!   Two adjacent NULs, or a value ending in one, always land here.
//! - Otherwise the walk happens to re-synchronise on the next real field. No
//!   error, but the message is silently truncated at the NUL and a junk field is
//!   injected in place of the remainder.
//!
//! Both come from the same interior NUL and both are closed by removing it. The
//! failure that exposed this took the first branch: a strict collection's stored
//! Binary Tuple reached the schemaless decoder, and sonic-rs's syntax error
//! quotes a 16-byte window of the offending input through
//! `String::from_utf8_lossy` — which passes NUL through untouched, because NUL
//! is valid UTF-8. The tuple header's `schema_version: u32 LE` puts a run of
//! them inside that window.
//!
//! NodeDB error text routinely interpolates values it does not control:
//! identifiers, stored field values, and the `Display` of third-party decoder
//! errors — several of which quote the offending input, and binary input
//! contains NUL. Sanitising at the ~130 individual `ErrorInfo::new` call sites
//! would be one omission away from reintroducing this, so it happens here
//! instead: every error, whatever built it, passes through `on_error` before
//! pgwire serialises it.

use pgwire::api::{ClientInfo, ErrorHandler};
use pgwire::error::{ErrorInfo, PgWireError};

/// Replacement for a byte that cannot travel in a protocol field value.
const REPLACEMENT: char = '\u{FFFD}';

/// True for characters that break, or are meaningless in, a C-string field.
///
/// NUL is the one that corrupts framing. The remaining C0 controls and DEL
/// cannot appear in a legible diagnostic and terminals render them
/// destructively, so they are folded into the same replacement rather than
/// being passed through as an inconsistent special case.
fn is_wire_hostile(c: char) -> bool {
    (c.is_control() && !matches!(c, '\t' | '\n' | '\r')) || c == '\u{7F}'
}

/// Make one field value safe to place in a NUL-terminated protocol field.
///
/// Borrows unchanged when there is nothing to replace, so the common case (a
/// literal, well-formed diagnostic) costs one scan and no allocation.
pub(crate) fn wire_safe(value: &str) -> std::borrow::Cow<'_, str> {
    if !value.chars().any(is_wire_hostile) {
        return std::borrow::Cow::Borrowed(value);
    }
    std::borrow::Cow::Owned(
        value
            .chars()
            .map(|c| if is_wire_hostile(c) { REPLACEMENT } else { c })
            .collect(),
    )
}

/// Rewrite `field` in place when it carries anything wire-hostile.
fn sanitize(field: &mut String) {
    if let std::borrow::Cow::Owned(clean) = wire_safe(field) {
        *field = clean;
    }
}

/// Rewrite an optional field in place.
fn sanitize_opt(field: &mut Option<String>) {
    if let Some(value) = field {
        sanitize(value);
    }
}

/// Sanitize every string field of an `ErrorInfo`.
///
/// Every one of these becomes its own `(code, value)` pair in `into_fields`, so
/// any of them can desynchronise the frame — not just `message`. The list
/// mirrors `into_fields` exactly; `line` is the only other field and it is a
/// `usize` rendered by `to_string`, which cannot produce a control byte.
fn sanitize_error_info(info: &mut ErrorInfo) {
    sanitize(&mut info.severity);
    sanitize(&mut info.code);
    sanitize(&mut info.message);
    sanitize_opt(&mut info.severity_nonlocalized);
    sanitize_opt(&mut info.detail);
    sanitize_opt(&mut info.hint);
    sanitize_opt(&mut info.position);
    sanitize_opt(&mut info.internal_position);
    sanitize_opt(&mut info.internal_query);
    sanitize_opt(&mut info.where_context);
    sanitize_opt(&mut info.file_name);
    sanitize_opt(&mut info.routine);
    sanitize_opt(&mut info.schema);
    sanitize_opt(&mut info.table);
    sanitize_opt(&mut info.column);
    sanitize_opt(&mut info.datatype);
    sanitize_opt(&mut info.constraint);
}

/// The connection's `ErrorHandler`: the last point NodeDB owns before pgwire
/// turns an error into wire bytes.
#[derive(Debug, Default)]
pub(crate) struct WireSafeErrorHandler;

impl ErrorHandler for WireSafeErrorHandler {
    fn on_error<C>(&self, _client: &C, error: &mut PgWireError)
    where
        C: ClientInfo,
    {
        // `UserError` is the only variant NodeDB constructs, and the only one
        // carrying an `ErrorInfo` whose fields it fills. pgwire's own variants
        // are rendered from its own `Display` impls, which emit no control
        // bytes.
        if let PgWireError::UserError(info) = error {
            sanitize_error_info(info);
            count_overload(info);
        }
    }
}

/// Count an error the client receives as the overload class (`57P03`).
fn count_overload(info: &ErrorInfo) {
    if info.code == nodedb_types::error::sqlstate::SERVER_OVERLOAD {
        crate::control::metrics::overload_responses()
            .record(crate::control::metrics::OverloadProtocol::Pgwire);
    }
}

#[cfg(test)]
#[path = "wire_safe_error_tests.rs"]
mod tests;
