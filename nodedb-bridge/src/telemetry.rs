// SPDX-License-Identifier: BUSL-1.1

//! Per-core telemetry ring buffer.
//!
//! Data Plane cores MUST NOT serve HTTP endpoints or accept Prometheus scrapes.
//! Instead, each core writes metric samples into a bounded ring buffer.
//! The Control Plane (Tokio) reads these buffers and serves aggregated metrics.
//!
//! ## Design
//!
//! - One `TelemetryRing` per Data Plane core.
//! - Overflow policy: drop oldest samples (metrics are ephemeral).

use std::sync::Mutex;

/// A single metric sample written by a Data Plane core.
#[derive(Debug, Clone, Copy)]
pub struct MetricSample {
    /// Metric identifier (interned string index, not a heap String).
    pub metric_id: u32,

    /// Timestamp in nanoseconds since epoch (from `CLOCK_MONOTONIC`).
    pub timestamp_ns: u64,

    /// The metric value.
    pub value: MetricValue,
}

/// Metric value types.
#[derive(Debug, Clone, Copy)]
pub enum MetricValue {
    /// Monotonic counter increment.
    Counter(u64),
    /// Point-in-time gauge reading.
    Gauge(f64),
    /// Histogram observation (value to bucket).
    Histogram(f64),
}

struct RingState {
    slots: Box<[MetricSample]>,
    head: usize,
    len: usize,
    dropped: u64,
}

/// Fixed-capacity ring buffer for metric samples from a single Data Plane core.
///
/// On overflow, the oldest samples are silently dropped — this is acceptable
/// for metrics because they are ephemeral and the exporter scrapes frequently.
pub struct TelemetryRing {
    state: Mutex<RingState>,
    capacity: usize,
    mask: usize,
}

impl TelemetryRing {
    /// Create a new telemetry ring with the given capacity (rounded to power of two).
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1).next_power_of_two();
        let mask = capacity - 1;

        let default_sample = MetricSample {
            metric_id: 0,
            timestamp_ns: 0,
            value: MetricValue::Counter(0),
        };

        Self {
            state: Mutex::new(RingState {
                slots: vec![default_sample; capacity].into_boxed_slice(),
                head: 0,
                len: 0,
                dropped: 0,
            }),
            capacity,
            mask,
        }
    }

    /// Record a metric sample (called from Data Plane core).
    ///
    /// Allocation-free. If the ring is full, the oldest sample
    /// is overwritten and the drop counter incremented.
    pub fn record(&self, sample: MetricSample) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.len == self.capacity {
            let idx = state.head;
            state.slots[idx] = sample;
            state.head = (state.head + 1) & self.mask;
            state.dropped = state.dropped.wrapping_add(1);
        } else {
            let idx = (state.head + state.len) & self.mask;
            state.slots[idx] = sample;
            state.len += 1;
        }
    }

    /// Drain all available samples into the provided buffer (called from Control Plane).
    ///
    /// Returns the number of samples drained.
    pub fn drain_into(&self, buf: &mut Vec<MetricSample>) -> usize {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let available = state.len;
        if available == 0 {
            return 0;
        }

        buf.reserve(available);
        for i in 0..available {
            let idx = (state.head + i) & self.mask;
            buf.push(state.slots[idx]);
        }

        state.head = 0;
        state.len = 0;
        available
    }

    /// Number of samples dropped due to ring overflow.
    pub fn dropped_count(&self) -> u64 {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).dropped
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn sample(id: u32, val: u64) -> MetricSample {
        MetricSample {
            metric_id: id,
            timestamp_ns: val,
            value: MetricValue::Counter(val),
        }
    }

    #[test]
    fn basic_record_and_drain() {
        let ring = TelemetryRing::new(8);

        ring.record(sample(1, 100));
        ring.record(sample(2, 200));
        ring.record(sample(3, 300));

        let mut buf = Vec::new();
        let count = ring.drain_into(&mut buf);
        assert_eq!(count, 3);
        assert_eq!(buf[0].metric_id, 1);
        assert_eq!(buf[2].metric_id, 3);
    }

    #[test]
    fn overflow_drops_oldest() {
        let ring = TelemetryRing::new(4);

        // Write 6 samples into a capacity-4 ring.
        for i in 0..6 {
            ring.record(sample(i, i as u64));
        }

        assert_eq!(ring.dropped_count(), 2);

        let mut buf = Vec::new();
        ring.drain_into(&mut buf);

        assert_eq!(buf.len(), 4);
        assert_eq!(buf[0].metric_id, 2);
        assert_eq!(buf[3].metric_id, 5);
    }

    #[test]
    fn empty_drain_returns_zero() {
        let ring = TelemetryRing::new(8);
        let mut buf = Vec::new();
        assert_eq!(ring.drain_into(&mut buf), 0);
    }

    #[test]
    fn concurrent_record_and_drain_is_safe() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<TelemetryRing>();

        let ring = Arc::new(TelemetryRing::new(16));
        let producer = Arc::clone(&ring);
        let handle = std::thread::spawn(move || {
            for i in 0..1000u32 {
                producer.record(sample(i, i as u64));
            }
        });

        let mut drained = Vec::new();
        while !handle.is_finished() {
            ring.drain_into(&mut drained);
        }
        handle.join().unwrap();
        ring.drain_into(&mut drained);

        assert_eq!(drained.len() as u64 + ring.dropped_count(), 1000);
    }
}
