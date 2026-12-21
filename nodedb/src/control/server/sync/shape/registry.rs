// SPDX-License-Identifier: BUSL-1.1

//! Per-client shape registry: tracks which shapes each connected client
//! is subscribed to and evaluates mutations against active shapes.

use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Instant;

use tracing::{debug, info, warn};

use nodedb_query::metadata_filter::matches_metadata_filter;
use nodedb_types::filter::MetadataFilter;

use super::definition::{ShapeDefinition, ShapeId, ShapeScope, ShapeType};

/// Per-session shape subscription state.
struct ClientShapes {
    /// Active shape subscriptions: shape_id → definition.
    shapes: HashMap<ShapeId, ShapeDefinition>,
    /// Authenticated tenant and database binding for this session.
    scope: ShapeScope,
    /// When shapes were last modified.
    last_modified: Instant,
}

/// Registry of all active shape subscriptions across all sync sessions.
///
/// Thread-safe (RwLock): mutations are evaluated against shapes from
/// the WAL tail loop (single writer), while subscribe/unsubscribe
/// comes from sync sessions (multiple writers).
pub struct ShapeRegistry {
    /// Per-session shapes: session_id → ClientShapes.
    sessions: RwLock<HashMap<String, ClientShapes>>,
}

impl Default for ShapeRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ShapeRegistry {
    pub fn new() -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
        }
    }

    /// Register a shape subscription for a session in its authenticated scope.
    pub fn subscribe(&self, session_id: &str, scope: ShapeScope, shape: ShapeDefinition) {
        let mut sessions =
            crate::control::lock_utils::write_or_recover(self.sessions.write(), "shape_sessions");
        let client = sessions
            .entry(session_id.to_string())
            .or_insert_with(|| ClientShapes {
                shapes: HashMap::new(),
                scope,
                last_modified: Instant::now(),
            });
        if client.scope != scope {
            warn!(
                session = session_id,
                "refusing shape subscription with a different tenant or database binding"
            );
            return;
        }
        info!(
            session = session_id,
            shape_id = %shape.shape_id,
            "shape subscribed"
        );
        client
            .shapes
            .insert(ShapeId::from_validated(shape.shape_id.clone()), shape);
        client.last_modified = Instant::now();
    }

    /// Unsubscribe a shape for a session.
    pub fn unsubscribe(&self, session_id: &str, shape_id: &str) -> bool {
        let mut sessions =
            crate::control::lock_utils::write_or_recover(self.sessions.write(), "shape_sessions");
        if let Some(client) = sessions.get_mut(session_id) {
            let removed = client.shapes.remove(shape_id).is_some();
            if removed {
                debug!(session = session_id, shape_id, "shape unsubscribed");
                client.last_modified = Instant::now();
            }
            removed
        } else {
            false
        }
    }

    /// Remove all shapes for a session (disconnect cleanup).
    pub fn remove_session(&self, session_id: &str) {
        let mut sessions =
            crate::control::lock_utils::write_or_recover(self.sessions.write(), "shape_sessions");
        if let Some(client) = sessions.remove(session_id) {
            info!(
                session = session_id,
                shapes = client.shapes.len(),
                "session shapes removed"
            );
        }
    }

    /// Whether the session can hold `shape_id` without exceeding `limit`
    /// shapes: it holds the ID already, or it holds fewer than `limit`.
    pub fn can_hold(&self, session_id: &str, shape_id: &str, limit: usize) -> bool {
        let sessions =
            crate::control::lock_utils::read_or_recover(self.sessions.read(), "shape_sessions");
        sessions.get(session_id).is_none_or(|client| {
            client.shapes.contains_key(shape_id) || client.shapes.len() < limit
        })
    }

    /// Get all shape IDs for a session.
    pub fn shapes_for_session(&self, session_id: &str) -> Vec<ShapeId> {
        let sessions =
            crate::control::lock_utils::read_or_recover(self.sessions.read(), "shape_sessions");
        sessions
            .get(session_id)
            .map(|c| c.shapes.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// Evaluate a mutation against all active shapes.
    ///
    /// Returns a list of `(session_id, shape_id)` pairs for shapes that
    /// match the mutation. The caller then pushes ShapeDelta messages
    /// to the matching sessions.
    ///
    /// For `ShapeType::Document` shapes with a non-empty predicate, the
    /// predicate bytes (MessagePack-encoded `MetadataFilter`) are decoded
    /// and evaluated against `doc_json`. An empty predicate matches all
    /// documents in the collection. A predicate that cannot be decoded is
    /// logged as a warning and treated as non-matching (fail-closed).
    pub fn evaluate_mutation(
        &self,
        scope: ShapeScope,
        collection: &str,
        doc_id: &str,
        doc_json: &serde_json::Value,
    ) -> Vec<(String, ShapeId)> {
        let sessions =
            crate::control::lock_utils::read_or_recover(self.sessions.read(), "shape_sessions");
        let mut matches = Vec::new();

        for (session_id, client) in sessions.iter() {
            if client.scope != scope {
                continue;
            }
            for (shape_id, shape) in &client.shapes {
                if !shape.could_match(collection, doc_id) {
                    continue;
                }
                if let ShapeType::Document { predicate, .. } = &shape.shape_type
                    && !predicate.is_empty()
                {
                    match zerompk::from_msgpack::<MetadataFilter>(predicate) {
                        Ok(filter) => {
                            if !matches_metadata_filter(doc_json, &filter) {
                                continue;
                            }
                        }
                        Err(err) => {
                            warn!(
                                shape_id = %shape_id,
                                error = %err,
                                "failed to decode shape predicate; treating shape as non-matching"
                            );
                            continue;
                        }
                    }
                }
                matches.push((session_id.clone(), shape_id.clone()));
            }
        }

        matches
    }

    /// Evaluate an array operation against shapes in its tenant and database.
    pub fn evaluate_array_mutation(
        &self,
        scope: ShapeScope,
        array_name: &str,
        coord: &[u64],
    ) -> Vec<(String, ShapeId)> {
        let sessions =
            crate::control::lock_utils::read_or_recover(self.sessions.read(), "shape_sessions");
        let mut matches = Vec::new();
        for (session_id, client) in sessions.iter() {
            if client.scope != scope {
                continue;
            }
            for (shape_id, shape) in &client.shapes {
                if shape.matches_array_op(array_name, coord) {
                    matches.push((session_id.clone(), shape_id.clone()));
                }
            }
        }
        matches
    }

    /// Get the session ID for a session's shape state.
    pub fn session_info(&self, session_id: &str) -> Option<(u64, usize)> {
        let sessions =
            crate::control::lock_utils::read_or_recover(self.sessions.read(), "shape_sessions");
        sessions
            .get(session_id)
            .map(|c| (c.scope.tenant_id, c.shapes.len()))
    }

    /// Total active shape subscriptions across all sessions.
    pub fn total_shapes(&self) -> usize {
        let sessions =
            crate::control::lock_utils::read_or_recover(self.sessions.read(), "shape_sessions");
        sessions.values().map(|c| c.shapes.len()).sum()
    }

    /// Number of sessions with active shapes.
    pub fn active_sessions(&self) -> usize {
        let sessions =
            crate::control::lock_utils::read_or_recover(self.sessions.read(), "shape_sessions");
        sessions.len()
    }

    /// Get a shape definition only when the session remains bound to `scope`.
    ///
    /// A session ID can be reused after reconnecting, so callers must provide
    /// the authenticated tenant and database scope rather than relying on the
    /// session ID alone.
    pub fn get_shape(
        &self,
        session_id: &str,
        scope: ShapeScope,
        shape_id: &str,
    ) -> Option<ShapeDefinition> {
        let sessions =
            crate::control::lock_utils::read_or_recover(self.sessions.read(), "shape_sessions");
        sessions
            .get(session_id)
            .filter(|client| client.scope == scope)
            .and_then(|client| client.shapes.get(shape_id).cloned())
    }

    /// Export all shapes for persistence (serializable snapshot).
    ///
    /// Each entry carries its session's tenant and database scope, so an
    /// import restores every shape into the database it was subscribed in.
    pub fn export_all(&self) -> Vec<(String, ShapeScope, ShapeDefinition)> {
        let sessions =
            crate::control::lock_utils::read_or_recover(self.sessions.read(), "shape_sessions");
        let mut result = Vec::new();
        for (session_id, client) in sessions.iter() {
            for shape in client.shapes.values() {
                result.push((session_id.clone(), client.scope, shape.clone()));
            }
        }
        result
    }

    /// Import shapes from a persisted snapshot (called on startup).
    pub fn import(&self, shapes: Vec<(String, ShapeScope, ShapeDefinition)>) {
        let mut sessions =
            crate::control::lock_utils::write_or_recover(self.sessions.write(), "shape_sessions");
        for (session_id, scope, shape) in shapes {
            let client = sessions.entry(session_id).or_insert_with(|| ClientShapes {
                shapes: HashMap::new(),
                scope,
                last_modified: Instant::now(),
            });
            client
                .shapes
                .insert(ShapeId::from_validated(shape.shape_id.clone()), shape);
        }
    }

    /// Compact stale sessions: remove sessions with no shapes or sessions
    /// that haven't been modified within the given duration.
    pub fn compact(&self, max_idle: std::time::Duration) -> usize {
        let mut sessions =
            crate::control::lock_utils::write_or_recover(self.sessions.write(), "shape_sessions");
        let before = sessions.len();
        sessions.retain(|_, client| {
            !client.shapes.is_empty() && client.last_modified.elapsed() < max_idle
        });
        before - sessions.len()
    }
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
