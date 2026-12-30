use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Hybrid Logical Clock timestamp with deterministic total order:
/// (physical_ms, logical, device_id).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HlcTimestamp {
    pub physical_ms: u64,
    pub logical: u32,
    pub device_id: String,
}

impl HlcTimestamp {
    pub fn new(physical_ms: u64, logical: u32, device_id: impl Into<String>) -> Self {
        Self {
            physical_ms,
            logical,
            device_id: device_id.into(),
        }
    }

    pub fn zero(device_id: impl Into<String>) -> Self {
        Self::new(0, 0, device_id)
    }
}

impl Ord for HlcTimestamp {
    fn cmp(&self, other: &Self) -> Ordering {
        self.physical_ms
            .cmp(&other.physical_ms)
            .then_with(|| self.logical.cmp(&other.logical))
            .then_with(|| self.device_id.cmp(&other.device_id))
    }
}

impl PartialOrd for HlcTimestamp {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Abstract wall clock source so tests can inject skewed/controlled clocks.
pub trait ClockSource: Send + Sync {
    fn now_ms(&self) -> u64;
}

/// Default wall clock backed by `SystemTime::now()`.
#[derive(Debug, Default)]
pub struct SystemClock;

impl ClockSource for SystemClock {
    fn now_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }
}

/// Adjustable clock for deterministic clock-skew and GC tests.
#[derive(Debug)]
pub struct AdjustableClock {
    base_ms: AtomicU64,
    offset_ms: AtomicI64,
}

impl AdjustableClock {
    pub fn new(initial_ms: u64) -> Self {
        Self {
            base_ms: AtomicU64::new(initial_ms),
            offset_ms: AtomicI64::new(0),
        }
    }

    pub fn from_system_with_offset(offset_ms: i64) -> Self {
        let now = SystemClock.now_ms();
        Self {
            base_ms: AtomicU64::new(now),
            offset_ms: AtomicI64::new(offset_ms),
        }
    }

    pub fn set_ms(&self, ms: u64) {
        self.base_ms.store(ms, AtomicOrdering::SeqCst);
        self.offset_ms.store(0, AtomicOrdering::SeqCst);
    }

    pub fn advance_ms(&self, delta: u64) {
        self.base_ms.fetch_add(delta, AtomicOrdering::SeqCst);
    }

    pub fn set_offset_ms(&self, offset: i64) {
        self.offset_ms.store(offset, AtomicOrdering::SeqCst);
    }
}

impl ClockSource for AdjustableClock {
    fn now_ms(&self) -> u64 {
        let base = self.base_ms.load(AtomicOrdering::SeqCst) as i128;
        let off = self.offset_ms.load(AtomicOrdering::SeqCst) as i128;
        (base + off).max(0) as u64
    }
}

/// Hybrid Logical Clock with optional server `Date` header offset calibration.
#[derive(Clone)]
pub struct HlcClock {
    device_id: String,
    last: HlcTimestamp,
    server_offset_ms: i64,
    calibrated: bool,
    clock: Arc<dyn ClockSource>,
}

impl std::fmt::Debug for HlcClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HlcClock")
            .field("device_id", &self.device_id)
            .field("last", &self.last)
            .field("server_offset_ms", &self.server_offset_ms)
            .field("calibrated", &self.calibrated)
            .finish()
    }
}

impl HlcClock {
    pub fn new(device_id: impl Into<String>, clock: Arc<dyn ClockSource>) -> Self {
        let device_id = device_id.into();
        let last = HlcTimestamp::zero(device_id.clone());
        Self {
            device_id,
            last,
            server_offset_ms: 0,
            calibrated: false,
            clock,
        }
    }

    pub fn restore(
        device_id: impl Into<String>,
        last: HlcTimestamp,
        server_offset_ms: i64,
        clock: Arc<dyn ClockSource>,
    ) -> Self {
        Self {
            device_id: device_id.into(),
            last,
            server_offset_ms,
            calibrated: server_offset_ms != 0,
            clock,
        }
    }

    pub fn last(&self) -> &HlcTimestamp {
        &self.last
    }

    pub fn server_offset_ms(&self) -> i64 {
        self.server_offset_ms
    }

    pub fn raw_now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    /// Calibrate local clock against an authoritative server `Date` header (in ms).
    pub fn calibrate_from_server_ms(&mut self, server_ms: u64) {
        let local_ms = self.clock.now_ms();
        self.server_offset_ms = (server_ms as i128 - local_ms as i128)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        self.calibrated = true;
    }

    /// Current physical time in ms, calibrated with server Date offset if available.
    pub fn calibrated_now_ms(&self) -> u64 {
        let local = self.clock.now_ms() as i128;
        let off = self.server_offset_ms as i128;
        (local + off).max(0) as u64
    }

    /// Generate the next strictly monotonic HLC timestamp.
    pub fn tick(&mut self) -> HlcTimestamp {
        let phys = self.calibrated_now_ms();
        let next = if phys > self.last.physical_ms {
            HlcTimestamp::new(phys, 0, self.device_id.clone())
        } else {
            HlcTimestamp::new(
                self.last.physical_ms,
                self.last.logical.saturating_add(1),
                self.device_id.clone(),
            )
        };
        self.last = next.clone();
        next
    }

    /// Observe a remote HLC timestamp so future local ticks are causally after it.
    pub fn observe(&mut self, remote: &HlcTimestamp) {
        let phys = self.calibrated_now_ms();
        let max_phys = phys.max(self.last.physical_ms).max(remote.physical_ms);
        let logical = if max_phys == self.last.physical_ms && max_phys == remote.physical_ms {
            self.last.logical.max(remote.logical)
        } else if max_phys == self.last.physical_ms {
            self.last.logical
        } else if max_phys == remote.physical_ms {
            remote.logical
        } else {
            0
        };
        self.last = HlcTimestamp::new(max_phys, logical, self.device_id.clone());
    }
}
