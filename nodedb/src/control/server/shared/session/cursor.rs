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
                    position: -1,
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
            let total_i = total as isize;
            if count == 0 {
                let rows = if cursor.position >= 0 && cursor.position < total_i {
                    vec![cursor.result.rows[cursor.position as usize].clone()]
                } else {
                    Vec::new()
                };
                return Ok((page(&cursor.result, rows), cursor.position >= total_i));
            }
            let avail = (total_i - cursor.position).max(0) as usize;
            let step = count.min(avail);
            let new_pos = cursor.position + step as isize;
            let start = (cursor.position + 1).clamp(0, total_i) as usize;
            let end = (new_pos + 1).clamp(0, total_i) as usize;
            let rows = page(&cursor.result, cursor.result.rows[start..end].to_vec());
            cursor.position = new_pos;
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

            let total = cursor.result.rows.len();
            let total_i = total as isize;
            let start = (cursor.position + 1).clamp(0, total_i) as usize;
            let rows = page(&cursor.result, cursor.result.rows[start..].to_vec());
            cursor.position = total_i;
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

            let total = cursor.result.rows.len();
            let total_i = total as isize;
            if count == 0 {
                let rows = if cursor.position >= 0 && cursor.position < total_i {
                    vec![cursor.result.rows[cursor.position as usize].clone()]
                } else {
                    Vec::new()
                };
                return Ok(page(&cursor.result, rows));
            }
            let avail = (cursor.position + 1).max(0) as usize;
            let step = count.min(avail);
            let new_pos = cursor.position - step as isize;
            let start = new_pos.clamp(0, total_i) as usize;
            let end = cursor.position.clamp(0, total_i) as usize;
            let mut rows: Vec<ShapedRow> = cursor.result.rows[start..end].to_vec();
            rows.reverse(); // PostgreSQL FETCH BACKWARD returns rows in reverse order.
            cursor.position = new_pos;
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

            let total_i = cursor.result.rows.len() as isize;
            if count == 0 {
                return Ok(usize::from(
                    cursor.position >= 0 && cursor.position < total_i,
                ));
            }
            let moved = if forward {
                let avail = (total_i - cursor.position).max(0) as usize;
                let step = count.min(avail);
                let new_pos = cursor.position + step as isize;
                let start = (cursor.position + 1).clamp(0, total_i) as usize;
                let end = (new_pos + 1).clamp(0, total_i) as usize;
                cursor.position = new_pos;
                end - start
            } else {
                let avail = (cursor.position + 1).max(0) as usize;
                let step = count.min(avail);
                let new_pos = cursor.position - step as isize;
                let start = new_pos.clamp(0, total_i) as usize;
                let end = cursor.position.clamp(0, total_i) as usize;
                cursor.position = new_pos;
                end - start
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
#[path = "cursor_tests.rs"]
mod tests;
