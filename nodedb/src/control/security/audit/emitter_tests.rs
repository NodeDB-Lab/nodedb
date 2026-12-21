use std::sync::Mutex;

use super::*;

/// Capturing emitter for unit tests — stores every emission in a `Vec`.
pub struct CapturingEmitter {
    pub events: Mutex<Vec<(AuditEvent, String, String)>>,
}

impl Default for CapturingEmitter {
    fn default() -> Self {
        Self {
            events: Mutex::new(Vec::new()),
        }
    }
}

impl CapturingEmitter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn recorded(&self) -> Vec<(AuditEvent, String, String)> {
        self.events
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
}

impl AuditEmitter for CapturingEmitter {
    fn emit(&self, event: AuditEvent, source: &str, detail: &str, _ctx: AuditEmitContext<'_>) {
        let mut events = self.events.lock().unwrap_or_else(|p| p.into_inner());
        events.push((event, source.to_string(), detail.to_string()));
    }
}
