//! Deterministic single-threaded failure simulator (VOPR-style) for HomeKV's
//! `cluster-actor` replication engine and on-disk [`ActorWalStore`](super::persistence::ActorWalStore).

pub mod clock;
pub mod cluster;
pub mod network;
pub mod oracle;
pub mod prng;
pub mod storage;

pub use clock::{
    align_ceil_us_ns, align_floor_us_ns, ceil_ns_to_ms, local_grantee_valid_until_ns,
    local_grantor_guard_until_ns, local_sublease_grant_ms, SimClockCluster, SimNodeClock,
    SimNodeClockHandle, DEFAULT_DRIFT_MS, DEFAULT_LEASE_MS, MAX_RATE_PPM, MIN_RATE_PPM, PPM_SCALE,
};
pub use cluster::{
    run_campaign, run_presend_fsync_regression, run_simulation, verify_all_mutations, SimConfig,
    SimRunner, VoprBugMutation, VoprProfile, VoprTopology,
};
pub use network::{LinkPolicy, NetworkStats, PacketId, QueuedPacket, SimNetwork};
pub use oracle::{
    check_key_linearizable, emit_axiom_jsonl_facts, validate_lease_skew_sample,
    DedupFailoverSample, LeaseSkewSample, LinHistorySample, LivenessHealSummary,
    MutationCatchResult, OracleViolation, RebootGuardSample, ReplicaTickState, SimClientOp,
    SimCommandKind, StorageFaultRecordOwned, TraceEvent, VoprOracle, VoprRunReport,
};
pub use prng::SimPrng;
pub use storage::{SimDiskCluster, StorageFaultClass, StorageFaultRecord, StorageFaultStats};
