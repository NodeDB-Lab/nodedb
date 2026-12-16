// SPDX-License-Identifier: BUSL-1.1

//! Server-side cursor methods on SessionStore.

use crate::control::server::response_shape::types::{ShapedRow, ShapedRows};

use super::connection::SessionId;
use super::state::CursorState;
use super::store::SessionStore;

/// `rows` under the columns of `result`, the cursor's whole result set.
fn page(result: &ShapedRows, rows: Vec<ShapedRow>) -> ShapedRows {
    ShapedRows::from_rows(result.columns.clone(), result.column_types.clone(), rows)
}

impl SessionStore {
    /// Declare a cursor over `result`, its pre-fetched, shaped result set.
    pub fn declare_cursor(
        &self,
        addr: impl Into<SessionId>,
        name: String,
        result: ShapedRows,
        scrollable: bool,
        with_hold: bool,
    ) {
        self.write_session(addr, |session| {
            session.cursors.insert(
                name,
                CursorState {
                    result,
                    position: 0,
                    scrollable,
                    with_hold,
                },
            );
        });
    }

    /// Fetch N rows forward from a cursor. Returns (rows, exhausted).
    pub fn fetch_cursor(
        &self,
        addr: impl Into<SessionId>,
        name: &str,
        count: usize,
    ) -> crate::Result<(ShapedRows, bool)> {
        self.write_session(addr, |session| {
            let cursor = session
                .cursors
                .get_mut(name)
                .ok_or_else(|| crate::Error::BadRequest {
                    detail: format!("cursor \"{name}\" does not exist"),
                })?;

            let total = cursor.result.rows.len();
            let start = cursor.position;
            let end = start.saturating_add(count).min(total);
            let rows = page(&cursor.result, cursor.result.rows[start..end].to_vec());
            cursor.position = end;
            Ok((rows, end >= total))
        })
        .unwrap_or_else(|| {
            Err(crate::Error::BadRequest {
                detail: "no active session".to_string(),
            })
        })
    }

    /// Fetch all remaining rows from a cursor.
    pub fn fetch_cursor_all(
        &self,
        addr: impl Into<SessionId>,
        name: &str,
    ) -> crate::Result<ShapedRows> {
        self.write_session(addr, |session| {
            let cursor = session
                .cursors
                .get_mut(name)
                .ok_or_else(|| crate::Error::BadRequest {
                    detail: format!("cursor \"{name}\" does not exist"),
                })?;

            let rows = page(
                &cursor.result,
                cursor.result.rows[cursor.position..].to_vec(),
            );
            cursor.position = cursor.result.rows.len();
            Ok(rows)
        })
        .unwrap_or_else(|| {
            Err(crate::Error::BadRequest {
                detail: "no active session".to_string(),
            })
        })
    }

    /// Fetch N rows backward from a cursor (requires SCROLL).
    pub fn fetch_cursor_backward(
        &self,
        addr: impl Into<SessionId>,
        name: &str,
        count: usize,
    ) -> crate::Result<ShapedRows> {
        self.write_session(addr, |session| {
            let cursor = session
                .cursors
                .get_mut(name)
                .ok_or_else(|| crate::Error::BadRequest {
                    detail: format!("cursor \"{name}\" does not exist"),
                })?;

            if !cursor.scrollable {
                return Err(crate::Error::BadRequest {
                    detail: format!(
                        "cursor \"{name}\" is not scrollable; use DECLARE ... SCROLL CURSOR"
                    ),
                });
            }

            let end = cursor.position;
            let start = end.saturating_sub(count);
            let mut rows: Vec<ShapedRow> = cursor.result.rows[start..end].to_vec();
            rows.reverse(); // PostgreSQL FETCH BACKWARD returns rows in reverse order.
            cursor.position = start;
            Ok(page(&cursor.result, rows))
        })
        .unwrap_or_else(|| {
            Err(crate::Error::BadRequest {
                detail: "no active session".to_string(),
            })
        })
    }

    /// Move the cursor position without fetching data.
    pub fn move_cursor(
        &self,
        addr: impl Into<SessionId>,
        name: &str,
        forward: bool,
        count: usize,
    ) -> crate::Result<usize> {
        self.write_session(addr, |session| {
            let cursor = session
                .cursors
                .get_mut(name)
                .ok_or_else(|| crate::Error::BadRequest {
                    detail: format!("cursor \"{name}\" does not exist"),
                })?;

            if !forward && !cursor.scrollable {
                return Err(crate::Error::BadRequest {
                    detail: format!("cursor \"{name}\" is not scrollable; cannot MOVE BACKWARD"),
                });
            }

            let old_pos = cursor.position;
            if forward {
                cursor.position = cursor
                    .position
                    .saturating_add(count)
                    .min(cursor.result.rows.len());
            } else {
                cursor.position = cursor.position.saturating_sub(count);
            }
            let moved = if forward {
                cursor.position - old_pos
            } else {
                old_pos - cursor.position
            };
            Ok(moved)
        })
        .unwrap_or_else(|| {
            Err(crate::Error::BadRequest {
                detail: "no active session".to_string(),
            })
        })
    }

    /// Close a cursor.
    pub fn close_cursor(&self, addr: impl Into<SessionId>, name: &str) {
        self.write_session(addr, |session| {
            session.cursors.remove(name);
        });
    }

    /// Close all cursors that don't have WITH HOLD (called on transaction end).
    pub fn close_non_hold_cursors(&self, addr: impl Into<SessionId>) {
        self.write_session(addr, |session| {
            session.cursors.retain(|_, c| c.with_hold);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_addr(port: u16) -> std::net::SocketAddr {
        std::net::SocketAddr::from(([127, 0, 0, 1], port))
    }

    fn three_row_result() -> ShapedRows {
        let rows = ["a", "b", "c"]
            .into_iter()
            .map(|v| serde_json::Map::from_iter([("v".to_string(), serde_json::Value::from(v))]))
            .collect();
        ShapedRows::text_rows(vec!["v".to_string()], rows)
    }

    #[test]
    fn fetch_cursor_saturates_count_near_usize_max() {
        let store = SessionStore::new();
        let addr = test_addr(4991);
        store.ensure_session(addr);
        store.declare_cursor(addr, "c".to_string(), three_row_result(), false, false);

        let (first, exhausted_first) = store.fetch_cursor(addr, "c", 1).unwrap();
        assert_eq!(first.rows.len(), 1);
        assert!(!exhausted_first);

        let (rest, exhausted_rest) = store.fetch_cursor(addr, "c", usize::MAX).unwrap();
        assert_eq!(rest.rows.len(), 2);
        assert!(exhausted_rest);
    }

    #[test]
    fn move_cursor_forward_saturates_count_near_usize_max() {
        let store = SessionStore::new();
        let addr = test_addr(4992);
        store.ensure_session(addr);
        store.declare_cursor(addr, "c".to_string(), three_row_result(), false, false);

        assert_eq!(store.move_cursor(addr, "c", true, 1).unwrap(), 1);
        assert_eq!(store.move_cursor(addr, "c", true, usize::MAX).unwrap(), 2);

        let (remaining, exhausted) = store.fetch_cursor(addr, "c", 1).unwrap();
        assert!(remaining.rows.is_empty());
        assert!(exhausted);
    }
}
