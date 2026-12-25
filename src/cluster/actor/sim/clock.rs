//! Virtual monotonic and HLC clocks with bounded per-node rate skew.
//!
//! All arithmetic uses `u128` intermediates with zero floating-point math so
//! conversions between global virtual real time (`global_ns`) and per-node
//! skewed monotonic nanoseconds are exact and overflow-free.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::cluster::actor::consensus::{DEFAULT_CLOCK_DRIFT_GUARD, DEFAULT_LEASE_DURATION};
use crate::cluster::actor::sim::prng::SimPrng;
use crate::cluster::types::ClusterNodeId;
use crate::data_model::Clock;

/// Scale factor for parts-per-million clock rates (`1_000_000 == 1.0x`).
pub const PPM_SCALE: u128 = 1_000_000;

/// Minimum allowed monotonic clock rate (`0.95x`).
pub const MIN_RATE_PPM: u32 = 950_000;

/// Maximum allowed monotonic clock rate (`1.05x`).
pub const MAX_RATE_PPM: u32 = 1_050_000;

/// Default lease duration in milliseconds (`L = 120ms`).
pub const DEFAULT_LEASE_MS: u64 = DEFAULT_LEASE_DURATION.as_millis() as u64;

/// Default drift guard in milliseconds (`DELTA = 15ms`).
pub const DEFAULT_DRIFT_MS: u64 = DEFAULT_CLOCK_DRIFT_GUARD.as_millis() as u64;

/// Align a nanosecond timestamp down to a microsecond boundary.
pub const fn align_floor_us_ns(ns: u64) -> u64 {
    (ns / 1_000) * 1_000
}

/// Align a nanosecond timestamp up to a microsecond boundary.
pub const fn align_ceil_us_ns(ns: u64) -> u64 {
    let rem = ns % 1_000;
    if rem == 0 {
        ns
    } else {
        ns.saturating_add(1_000 - rem)
    }
}

/// Convert a duration in nanoseconds to integer milliseconds, rounding UP.
/// Matches `consensus::ceil_duration_ms`.
pub const fn ceil_ns_to_ms(dur_ns: u64) -> u64 {
    if dur_ns == 0 {
        0
    } else {
        (dur_ns as u128).div_ceil(1_000_000) as u64
    }
}

/// Local grantor guard expiry deadline matching `consensus::compute_grantor_guard_until`.
pub const fn local_grantor_guard_until_ns(now_local_ns: u64, lease_ms: u64, drift_ms: u64) -> u64 {
    now_local_ns
        .saturating_add(lease_ms.saturating_mul(1_000_000))
        .saturating_add(drift_ms.saturating_mul(1_000_000))
}

/// Local grantee valid-until deadline matching `consensus::compute_grantee_valid_until`.
pub const fn local_grantee_valid_until_ns(req_sent_local_ns: u64, granted_ms: u64) -> u64 {
    req_sent_local_ns.saturating_add(granted_ms.saturating_mul(1_000_000))
}

/// Safe sub-lease grant duration (ms) matching `consensus::compute_sublease_grant_ms`.
/// Enforces `rem > 2 * drift_ms` and returns `floor((rem - drift_ms) / 1ms)` when positive.
pub const fn local_sublease_grant_ms(
    now_local_ns: u64,
    primary_lease_until_local_ns: u64,
    drift_ms: u64,
) -> Option<u64> {
    let rem = primary_lease_until_local_ns.saturating_sub(now_local_ns);
    let drift_ns = drift_ms.saturating_mul(1_000_000);
    if rem > drift_ns.saturating_mul(2) {
        let ms = (rem - drift_ns) / 1_000_000;
        if ms > 0 {
            Some(ms)
        } else {
            None
        }
    } else {
        None
    }
}

/// Deterministic `Clock` implementation bound to a single simulated node's
/// HLC/monotonic millisecond value, usable with `data_model::ProposalClock`.
#[derive(Clone, Debug)]
pub struct SimNodeClockHandle {
    now_ms: Arc<AtomicU64>,
}

impl Clock for SimNodeClockHandle {
    fn now_ms(&self) -> u64 {
        self.now_ms.load(Ordering::SeqCst)
    }
}

/// Per-node virtual monotonic clock with fixed rate skew and distinct base offset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimNodeClock {
    pub node_id: ClusterNodeId,
    pub rate_ppm: u32,
    pub base_offset_ns: u64,
    pub hlc_last_ms: u64,
}

impl SimNodeClock {
    /// Construct a new node clock with an explicit `rate_ppm` and `base_offset_ns`.
    pub fn new(node_id: ClusterNodeId, rate_ppm: u32, base_offset_ns: u64) -> Self {
        assert!(rate_ppm > 0, "clock rate_ppm must be positive");
        Self {
            node_id,
            rate_ppm,
            base_offset_ns,
            hlc_last_ms: 1_000,
        }
    }

    /// Map global virtual real time (`global_ns`) to this node's monotonic local nanoseconds.
    pub fn global_to_local_ns(&self, global_ns: u64) -> u64 {
        let scaled = (u128::from(global_ns) * u128::from(self.rate_ppm)) / PPM_SCALE;
        let local = u128::from(self.base_offset_ns).saturating_add(scaled);
        u64::try_from(local).unwrap_or(u64::MAX)
    }

    /// Convert a local duration in nanoseconds to global real-time nanoseconds, rounding UP.
    pub fn local_dur_to_global_ceil_ns(&self, local_dur_ns: u64) -> u64 {
        let global = (u128::from(local_dur_ns) * PPM_SCALE).div_ceil(u128::from(self.rate_ppm));
        u64::try_from(global).unwrap_or(u64::MAX)
    }

    /// Convert a local duration in nanoseconds to global real-time nanoseconds, rounding DOWN.
    pub fn local_dur_to_global_floor_ns(&self, local_dur_ns: u64) -> u64 {
        let global = (u128::from(local_dur_ns) * PPM_SCALE) / u128::from(self.rate_ppm);
        u64::try_from(global).unwrap_or(u64::MAX)
    }

    /// Convert a local monotonic deadline to the earliest possible global instant (rounding DOWN).
    pub fn local_deadline_to_global_floor_ns(&self, local_deadline_ns: u64) -> u64 {
        let rel = local_deadline_ns.saturating_sub(self.base_offset_ns);
        self.local_dur_to_global_floor_ns(rel)
    }

    /// Convert a local monotonic deadline to the latest possible global instant (rounding UP).
    pub fn local_deadline_to_global_ceil_ns(&self, local_deadline_ns: u64) -> u64 {
        let rel = local_deadline_ns.saturating_sub(self.base_offset_ns);
        self.local_dur_to_global_ceil_ns(rel)
    }

    /// Current monotonic reading in whole milliseconds at `global_ns`.
    pub fn local_ms(&self, global_ns: u64) -> u64 {
        self.global_to_local_ns(global_ns) / 1_000_000
    }

    /// Deterministic wall-independent HLC candidate millisecond timestamp.
    pub fn hlc_now_ms(&self, global_ns: u64) -> u64 {
        let base_ms = 1_000_u64.saturating_add(self.local_ms(global_ns));
        base_ms.max(self.hlc_last_ms)
    }

    /// Advance the HLC floor upon observing a remote or persisted logical timestamp.
    pub fn observe_hlc_ms(&mut self, remote_ms: u64) {
        self.hlc_last_ms = self.hlc_last_ms.max(remote_ms);
    }

    /// Mint a monotonic HLC timestamp >= both local reading and `state_logical_ms`.
    pub fn stamp_hlc_ms(&mut self, global_ns: u64, state_logical_ms: u64) -> u64 {
        let next = self.hlc_now_ms(global_ns).max(state_logical_ms);
        self.hlc_last_ms = next;
        next
    }
}

/// Cluster-wide virtual time controller owning every node's skewed clock.
#[derive(Clone, Debug)]
pub struct SimClockCluster {
    global_ns: u64,
    clocks: BTreeMap<ClusterNodeId, SimNodeClock>,
    hlc_handles: BTreeMap<ClusterNodeId, Arc<AtomicU64>>,
}

impl SimClockCluster {
    /// Construct clocks for `node_ids` with distinct non-zero base offsets.
    ///
    /// - When `adversarial_extremes` is true, replicas alternate between the
    ///   exact `[MIN_RATE_PPM, MAX_RATE_PPM]` extremes (`0.95x` vs `1.05x`).
    /// - When `ensure_spread` is true (e.g., RedDesert), at least one replica is
    ///   slow (`950_000..=970_000`) and at least one is fast (`1_030_000..=1_050_000`).
    /// - `wider_skew_for_mutation` widens rates beyond `±5%` solely for explicit
    ///   negative mutation tests.
    pub fn new(
        node_ids: &[ClusterNodeId],
        prng: &mut SimPrng,
        adversarial_extremes: bool,
        ensure_spread: bool,
        wider_skew_for_mutation: bool,
    ) -> Self {
        let mut clocks = BTreeMap::new();
        let mut hlc_handles = BTreeMap::new();

        for (idx, &node_id) in node_ids.iter().enumerate() {
            let rate_ppm = if wider_skew_for_mutation {
                if idx % 2 == 0 {
                    820_000
                } else {
                    1_220_000
                }
            } else if adversarial_extremes {
                if idx % 2 == 0 {
                    MIN_RATE_PPM
                } else {
                    MAX_RATE_PPM
                }
            } else if ensure_spread && idx == 0 {
                prng.range_inclusive_u64(u64::from(MIN_RATE_PPM), 965_000) as u32
            } else if ensure_spread && idx == 1 {
                prng.range_inclusive_u64(1_035_000, u64::from(MAX_RATE_PPM)) as u32
            } else {
                prng.range_inclusive_u64(u64::from(MIN_RATE_PPM), u64::from(MAX_RATE_PPM)) as u32
            };

            let base_offset_ns = 10_000_000_000_u64
                .saturating_add((idx as u64 + 1) * 7_313_000_000)
                .saturating_add(prng.range(500_000) * 1_000);
            let clk = SimNodeClock::new(node_id, rate_ppm, base_offset_ns);
            let init_ms = clk.hlc_now_ms(0);
            clocks.insert(node_id, clk);
            hlc_handles.insert(node_id, Arc::new(AtomicU64::new(init_ms)));
        }

        Self {
            global_ns: 0,
            clocks,
            hlc_handles,
        }
    }

    /// Construct a clock cluster with explicit per-node `(node_id, rate_ppm, base_offset_ns)`.
    pub fn from_explicit(entries: &[(ClusterNodeId, u32, u64)]) -> Self {
        let mut clocks = BTreeMap::new();
        let mut hlc_handles = BTreeMap::new();
        for &(node_id, rate_ppm, base_offset_ns) in entries {
            let clk = SimNodeClock::new(node_id, rate_ppm, base_offset_ns);
            let init_ms = clk.hlc_now_ms(0);
            clocks.insert(node_id, clk);
            hlc_handles.insert(node_id, Arc::new(AtomicU64::new(init_ms)));
        }
        Self {
            global_ns: 0,
            clocks,
            hlc_handles,
        }
    }

    /// Current global virtual real time in nanoseconds.
    pub const fn global_ns(&self) -> u64 {
        self.global_ns
    }

    /// Current global virtual real time in microseconds (exact floor).
    pub const fn global_us(&self) -> u64 {
        self.global_ns / 1_000
    }

    /// Monotonically advance global virtual time to `target_ns`.
    pub fn advance_to(&mut self, target_ns: u64) {
        if target_ns > self.global_ns {
            self.global_ns = target_ns;
            for (&node_id, clk) in &self.clocks {
                if let Some(handle) = self.hlc_handles.get(&node_id) {
                    handle.store(clk.hlc_now_ms(self.global_ns), Ordering::SeqCst);
                }
            }
        }
    }

    /// Monotonically advance global virtual time by `delta_ns`.
    pub fn advance_by(&mut self, delta_ns: u64) {
        self.advance_to(self.global_ns.saturating_add(delta_ns));
    }

    /// Borrow a node's clock.
    pub fn node(&self, node_id: ClusterNodeId) -> &SimNodeClock {
        self.clocks
            .get(&node_id)
            .expect("node_id registered in SimClockCluster")
    }

    /// Mutably borrow a node's clock.
    pub fn node_mut(&mut self, node_id: ClusterNodeId) -> &mut SimNodeClock {
        self.clocks
            .get_mut(&node_id)
            .expect("node_id registered in SimClockCluster")
    }

    /// Current local monotonic nanoseconds on `node_id`.
    pub fn local_ns(&self, node_id: ClusterNodeId) -> u64 {
        self.node(node_id).global_to_local_ns(self.global_ns)
    }

    /// Obtain a deterministic `data_model::Clock` handle for `node_id`.
    pub fn hlc_handle(&self, node_id: ClusterNodeId) -> SimNodeClockHandle {
        SimNodeClockHandle {
            now_ms: self
                .hlc_handles
                .get(&node_id)
                .expect("node_id registered in SimClockCluster")
                .clone(),
        }
    }

    /// Mint a monotonic HLC timestamp on `node_id` and update its handle.
    pub fn stamp_hlc_ms(&mut self, node_id: ClusterNodeId, state_logical_ms: u64) -> u64 {
        let g = self.global_ns;
        let ts = self.node_mut(node_id).stamp_hlc_ms(g, state_logical_ms);
        if let Some(handle) = self.hlc_handles.get(&node_id) {
            handle.store(ts, Ordering::SeqCst);
        }
        ts
    }

    /// Observe a remote logical timestamp on `node_id`.
    pub fn observe_hlc_ms(&mut self, node_id: ClusterNodeId, remote_ms: u64) {
        self.node_mut(node_id).observe_hlc_ms(remote_ms);
        let next = self.node(node_id).hlc_now_ms(self.global_ns);
        if let Some(handle) = self.hlc_handles.get(&node_id) {
            handle.store(next, Ordering::SeqCst);
        }
    }

    /// Map of `(node_id -> rate_ppm)` for diagnostics and digests.
    pub fn rates_ppm(&self) -> BTreeMap<ClusterNodeId, u32> {
        self.clocks
            .iter()
            .map(|(&id, c)| (id, c.rate_ppm))
            .collect()
    }
}
