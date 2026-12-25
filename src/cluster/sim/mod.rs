//! Deterministic single-threaded failure simulator (VOPR-style) shared across
//! HomeKV's `cluster-actor` and `cluster-raft` replication backends.
//!
//! This module and its core submodules ([`prng`], [`clock`], [`network`],
//! [`oracle`]) contain **zero** `tellus` or `openraft` dependencies.

use serde_derive::{Deserialize, Serialize};

use crate::cluster::types::ClusterNodeId;

pub mod clock;
pub mod network;
pub mod oracle;
pub mod prng;

#[cfg(feature = "cluster-actor")]
pub mod actor_cluster;
#[cfg(feature = "cluster-actor")]
pub mod actor_storage;

#[cfg(feature = "cluster-raft")]
pub mod raft_cluster;
#[cfg(feature = "cluster-raft")]
pub mod raft_storage;

/// Default Phase 2 core-quorum liveness healing budget in nanoseconds (`1000ms`).
pub const DEFAULT_LIVENESS_BUDGET_NS: u64 = 1_000_000_000;

/// Cluster-neutral monotonic fence / term ballot `(round, node_id)`.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct SimTermBallot {
    pub round: u64,
    pub node_id: ClusterNodeId,
}

impl SimTermBallot {
    pub const ZERO: Self = Self {
        round: 0,
        node_id: 0,
    };

    pub const fn is_zero(self) -> bool {
        self.round == 0 && self.node_id == 0
    }
}

/// Cluster-neutral ordered log/replication slot `(ballot, seq)`.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct SimLogSlot {
    pub ballot: SimTermBallot,
    pub seq: u64,
}

impl SimLogSlot {
    pub const ZERO: Self = Self {
        ballot: SimTermBallot::ZERO,
        seq: 0,
    };

    pub const fn is_zero(self) -> bool {
        self.ballot.is_zero() && self.seq == 0
    }
}

/// Distributed backend mode exercised by the shared VOPR simulator.
///
/// Both variants exist unconditionally so shared oracle reports and Axiom
/// schemas stay identical across feature combinations.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum VoprBackendMode {
    Actor,
    Raft,
}

impl VoprBackendMode {
    pub const ALL: [Self; 2] = [Self::Actor, Self::Raft];

    /// Return the modes compiled into the current build via Cargo features.
    pub fn compiled_modes() -> Vec<Self> {
        let mut out = Vec::with_capacity(2);
        #[cfg(feature = "cluster-actor")]
        out.push(Self::Actor);
        #[cfg(feature = "cluster-raft")]
        out.push(Self::Raft);
        out
    }

    /// Default backend compiled into the current build (prefers `Actor`).
    pub const fn default_compiled() -> Self {
        #[cfg(feature = "cluster-actor")]
        {
            Self::Actor
        }
        #[cfg(all(not(feature = "cluster-actor"), feature = "cluster-raft"))]
        {
            Self::Raft
        }
    }

    pub const fn is_compiled(self) -> bool {
        match self {
            Self::Actor => cfg!(feature = "cluster-actor"),
            Self::Raft => cfg!(feature = "cluster-raft"),
        }
    }

    pub const fn as_cli_name(self) -> &'static str {
        match self {
            Self::Actor => "actor",
            Self::Raft => "raft",
        }
    }

    pub const fn as_axiom_kw(self) -> &'static str {
        match self {
            Self::Actor => ":cluster-actor",
            Self::Raft => ":cluster-raft",
        }
    }

    pub fn parse_cli(s: &str) -> Result<Self, String> {
        let mode = match s {
            "actor" | "cluster-actor" | "Actor" => Self::Actor,
            "raft" | "cluster-raft" | "Raft" => Self::Raft,
            other => return Err(format!("unknown backend '{other}'")),
        };
        if !mode.is_compiled() {
            return Err(format!(
                "backend '{}' is not enabled in this build (missing feature {})",
                mode.as_cli_name(),
                match mode {
                    Self::Actor => "cluster-actor",
                    Self::Raft => "cluster-raft",
                }
            ));
        }
        Ok(mode)
    }
}

/// TigerBeetle-inspired fault profile shared across backends.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum VoprProfile {
    CityBreeze,
    RedDesert,
    Radioactive,
}

impl VoprProfile {
    pub const ALL: [Self; 3] = [Self::CityBreeze, Self::RedDesert, Self::Radioactive];

    pub const fn as_cli_name(self) -> &'static str {
        match self {
            Self::CityBreeze => "city-breeze",
            Self::RedDesert => "red-desert",
            Self::Radioactive => "radioactive",
        }
    }

    pub const fn as_axiom_kw(self) -> &'static str {
        match self {
            Self::CityBreeze => ":city-breeze",
            Self::RedDesert => ":red-desert",
            Self::Radioactive => ":radioactive",
        }
    }

    pub fn parse_cli(s: &str) -> Result<Self, String> {
        match s {
            "city-breeze" | "CityBreeze" => Ok(Self::CityBreeze),
            "red-desert" | "RedDesert" => Ok(Self::RedDesert),
            "radioactive" | "Radioactive" => Ok(Self::Radioactive),
            other => Err(format!("unknown profile '{other}'")),
        }
    }

    pub const fn base_link_policy(self) -> LinkPolicy {
        match self {
            Self::CityBreeze => LinkPolicy {
                partitioned: false,
                drop_ppm: 10_000,
                dup_ppm: 5_000,
                reorder_ppm: 15_000,
                min_delay_ns: 1_000_000,
                max_delay_ns: 4_000_000,
            },
            Self::RedDesert => LinkPolicy {
                partitioned: false,
                drop_ppm: 60_000,
                dup_ppm: 35_000,
                reorder_ppm: 60_000,
                min_delay_ns: 2_000_000,
                max_delay_ns: 9_000_000,
            },
            Self::Radioactive => LinkPolicy {
                partitioned: false,
                drop_ppm: 90_000,
                dup_ppm: 70_000,
                reorder_ppm: 90_000,
                min_delay_ns: 2_000_000,
                max_delay_ns: 12_000_000,
            },
        }
    }

    pub const fn chaos_steps(self) -> usize {
        match self {
            Self::CityBreeze => 130,
            Self::RedDesert => 165,
            Self::Radioactive => 195,
        }
    }

    pub const fn adversarial_clock_extremes(self) -> bool {
        matches!(self, Self::Radioactive)
    }

    pub const fn ensure_clock_spread(self) -> bool {
        matches!(self, Self::RedDesert)
    }
}

/// Cluster-neutral replica placement descriptor for simulation topologies.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SimNodeLocation {
    pub node_id: ClusterNodeId,
    pub cloud_region: &'static str,
    pub availability_zone: &'static str,
}

const RF3_LOCATIONS: [SimNodeLocation; 3] = [
    SimNodeLocation {
        node_id: 1,
        cloud_region: "us-east-1",
        availability_zone: "a",
    },
    SimNodeLocation {
        node_id: 2,
        cloud_region: "us-east-1",
        availability_zone: "b",
    },
    SimNodeLocation {
        node_id: 3,
        cloud_region: "us-east-1",
        availability_zone: "c",
    },
];

const RF5_LOCATIONS: [SimNodeLocation; 5] = [
    SimNodeLocation {
        node_id: 1,
        cloud_region: "us-east-1",
        availability_zone: "a",
    },
    SimNodeLocation {
        node_id: 2,
        cloud_region: "us-east-1",
        availability_zone: "b",
    },
    SimNodeLocation {
        node_id: 3,
        cloud_region: "us-west-2",
        availability_zone: "a",
    },
    SimNodeLocation {
        node_id: 4,
        cloud_region: "us-west-2",
        availability_zone: "b",
    },
    SimNodeLocation {
        node_id: 5,
        cloud_region: "eu-central-1",
        availability_zone: "a",
    },
];

/// Multi-AZ / Multi-Region replica topology shared across backends.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum VoprTopology {
    Rf3MultiAz,
    Rf5MultiRegion,
}

impl VoprTopology {
    pub const ALL: [Self; 2] = [Self::Rf3MultiAz, Self::Rf5MultiRegion];

    pub const fn rf(self) -> usize {
        match self {
            Self::Rf3MultiAz => 3,
            Self::Rf5MultiRegion => 5,
        }
    }

    pub const fn as_cli_name(self) -> &'static str {
        match self {
            Self::Rf3MultiAz => "rf3-multi-az",
            Self::Rf5MultiRegion => "rf5-multi-region",
        }
    }

    pub const fn as_axiom_kw(self) -> &'static str {
        match self {
            Self::Rf3MultiAz => ":rf3-multi-az",
            Self::Rf5MultiRegion => ":rf5-multi-region",
        }
    }

    pub fn parse_cli(s: &str) -> Result<Self, String> {
        match s {
            "rf3-multi-az" | "rf3" => Ok(Self::Rf3MultiAz),
            "rf5-multi-region" | "rf5" => Ok(Self::Rf5MultiRegion),
            other => Err(format!("unknown topology '{other}'")),
        }
    }

    pub const fn node_locations(self) -> &'static [SimNodeLocation] {
        match self {
            Self::Rf3MultiAz => &RF3_LOCATIONS,
            Self::Rf5MultiRegion => &RF5_LOCATIONS,
        }
    }

    pub fn node_ids(self) -> Vec<ClusterNodeId> {
        self.node_locations().iter().map(|n| n.node_id).collect()
    }
}

/// All 9 storage fault classes shared by `actor_storage` and `raft_storage`
/// (with `CorruptId` specific to `ActorWalStore`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum StorageFaultClass {
    ActiveWalTornTail,
    WalBitrot,
    SealedWalTruncation,
    AckedPrefixTruncated,
    SnapshotAheadOfWal,
    CorruptSnapshot,
    CorruptMeta,
    CorruptId,
    TransientIoError,
}

impl StorageFaultClass {
    /// Complete ordered list of all 9 Actor storage fault classes.
    pub const ALL: [Self; 9] = [
        Self::ActiveWalTornTail,
        Self::WalBitrot,
        Self::SealedWalTruncation,
        Self::AckedPrefixTruncated,
        Self::SnapshotAheadOfWal,
        Self::CorruptSnapshot,
        Self::CorruptMeta,
        Self::CorruptId,
        Self::TransientIoError,
    ];

    /// All 8 Raft storage fault classes (excludes `CorruptId`).
    pub const RAFT_ALL: [Self; 8] = [
        Self::ActiveWalTornTail,
        Self::WalBitrot,
        Self::SealedWalTruncation,
        Self::AckedPrefixTruncated,
        Self::SnapshotAheadOfWal,
        Self::CorruptSnapshot,
        Self::CorruptMeta,
        Self::TransientIoError,
    ];

    /// The 7 fail-closed permanent corruption classes restricted to minority nodes (Actor).
    pub const PERMANENT_CORRUPTIONS: [Self; 7] = [
        Self::WalBitrot,
        Self::SealedWalTruncation,
        Self::AckedPrefixTruncated,
        Self::SnapshotAheadOfWal,
        Self::CorruptSnapshot,
        Self::CorruptMeta,
        Self::CorruptId,
    ];

    /// The 6 fail-closed permanent corruption classes for Raft (excludes `CorruptId`).
    pub const RAFT_PERMANENT_CORRUPTIONS: [Self; 6] = [
        Self::WalBitrot,
        Self::SealedWalTruncation,
        Self::AckedPrefixTruncated,
        Self::SnapshotAheadOfWal,
        Self::CorruptSnapshot,
        Self::CorruptMeta,
    ];

    /// Whether this fault class applies to `cluster-raft` storage.
    pub const fn is_raft_supported(self) -> bool {
        !matches!(self, Self::CorruptId)
    }

    /// Axiom keyword representation.
    pub const fn as_axiom_kw(self) -> &'static str {
        match self {
            Self::ActiveWalTornTail => ":active-wal-torn-tail",
            Self::WalBitrot => ":wal-bitrot",
            Self::SealedWalTruncation => ":sealed-wal-truncation",
            Self::AckedPrefixTruncated => ":acked-prefix-truncated",
            Self::SnapshotAheadOfWal => ":snapshot-ahead-of-wal",
            Self::CorruptSnapshot => ":corrupt-snapshot",
            Self::CorruptMeta => ":corrupt-meta",
            Self::CorruptId => ":corrupt-id",
            Self::TransientIoError => ":transient-io-error",
        }
    }

    /// Expected Axiom recovery outcome keyword.
    pub const fn expected_outcome_kw(self) -> &'static str {
        match self {
            Self::ActiveWalTornTail => ":truncated-and-recovered",
            Self::TransientIoError => ":rejected-no-mutation",
            Self::WalBitrot
            | Self::SealedWalTruncation
            | Self::AckedPrefixTruncated
            | Self::SnapshotAheadOfWal
            | Self::CorruptSnapshot
            | Self::CorruptMeta
            | Self::CorruptId => ":failed-closed-quarantined",
        }
    }

    /// Whether this fault class counts against the `(RF - 1) / 2` permanent corruption cap.
    pub const fn is_permanent_corruption(self) -> bool {
        matches!(
            self,
            Self::WalBitrot
                | Self::SealedWalTruncation
                | Self::AckedPrefixTruncated
                | Self::SnapshotAheadOfWal
                | Self::CorruptSnapshot
                | Self::CorruptMeta
                | Self::CorruptId
        )
    }
}

/// One observed storage fault recovery record suitable for oracle checking and Axiom export.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageFaultRecord {
    pub record_id: String,
    pub backend: VoprBackendMode,
    pub node_id: ClusterNodeId,
    pub rf: usize,
    pub fault_class: StorageFaultClass,
    pub outcome_kw: String,
    pub torn_tails_truncated: u64,
    pub lost_acked_writes: u64,
    pub corrupt_votes_cast: u64,
    pub corrupt_replicas_total: u64,
}

/// Cumulative storage fault counters across a simulation run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageFaultStats {
    pub events_persisted: u64,
    pub snapshots_saved: u64,
    pub compactions_completed: u64,
    pub transient_io_errors: u64,
    pub active_torn_tails_injected: u64,
    pub torn_tails_truncated: u64,
    pub permanent_corruptions_injected: u64,
    pub corrupt_quarantines: u64,
}

/// Cluster-neutral configuration for a single deterministic simulation run.
#[derive(Clone, Debug)]
pub struct SimConfig {
    pub backend: VoprBackendMode,
    pub seed: u64,
    pub profile: VoprProfile,
    pub topology: VoprTopology,
    pub chaos_steps: usize,
    pub liveness_budget_ns: u64,
    /// Optional backend-specific negative-control mutation CLI name.
    pub mutation_tag: Option<String>,
    /// Optional simulated pre-send fsync delay (ns) for `S4` regression testing.
    pub presend_fsync_delay_ns: u64,
    /// Optional explicit permanent/torn storage fault class to exercise in Phase 1.
    pub forced_storage_fault: Option<StorageFaultClass>,
    pub fsync: bool,
    pub enable_trace_events: bool,
}

impl SimConfig {
    /// Construct a default config targeting the build's default compiled backend
    /// (`cluster-actor` when enabled, otherwise `cluster-raft`).
    pub fn new(seed: u64, profile: VoprProfile, topology: VoprTopology) -> Self {
        Self::with_backend(seed, VoprBackendMode::default_compiled(), profile, topology)
    }

    /// Construct a config explicitly targeting `backend`.
    pub fn with_backend(
        seed: u64,
        backend: VoprBackendMode,
        profile: VoprProfile,
        topology: VoprTopology,
    ) -> Self {
        Self {
            backend,
            seed,
            profile,
            topology,
            chaos_steps: profile.chaos_steps(),
            liveness_budget_ns: DEFAULT_LIVENESS_BUDGET_NS,
            mutation_tag: None,
            presend_fsync_delay_ns: 0,
            forced_storage_fault: None,
            fsync: false,
            enable_trace_events: false,
        }
    }
}

#[cfg(feature = "cluster-actor")]
pub use actor_cluster::{
    run_campaign, run_presend_fsync_regression, run_simulation, verify_all_mutations, SimRunner,
    VoprBugMutation,
};
#[cfg(feature = "cluster-actor")]
pub use actor_storage::SimDiskCluster;
pub use clock::{
    align_ceil_us_ns, align_floor_us_ns, ceil_ns_to_ms, local_grantee_valid_until_ns,
    local_grantor_guard_until_ns, local_sublease_grant_ms, SimClockCluster, SimNodeClock,
    SimNodeClockHandle, DEFAULT_DRIFT_MS, DEFAULT_LEASE_MS, MAX_RATE_PPM, MIN_RATE_PPM, PPM_SCALE,
};
pub use network::{LinkPolicy, NetworkStats, PacketId, QueuedPacket, SimNetwork};
pub use oracle::{
    check_key_linearizable, emit_axiom_jsonl_facts, validate_lease_skew_sample,
    validate_raft_commit_sample, validate_raft_election_sample, validate_raft_read_index_sample,
    validate_raft_snapshot_install_sample, DedupFailoverSample, LeaseSkewSample, LinHistorySample,
    LivenessHealSummary, MutationCatchResult, OracleViolation, RaftCommitSample,
    RaftElectionSample, RaftReadIndexSample, RaftSnapshotInstallSample, RebootGuardSample,
    ReplicaTickState, SimClientOp, SimCommandKind, StorageFaultRecordOwned, TraceEvent, VoprOracle,
    VoprRunReport, MAX_SAMPLE_TS_US, MAX_SIM_KEY_RECENT_TOKENS,
};
pub use prng::SimPrng;
#[cfg(feature = "cluster-raft")]
pub use raft_cluster::{
    raft_chaos_steps, run_raft_campaign, run_raft_simulation, verify_all_raft_mutations,
    verify_raft_mutation, RaftBugMutation, RaftSimRunner,
};
#[cfg(feature = "cluster-raft")]
pub use raft_storage::{run_all_raft_storage_fault_checks, SimRaftDiskCluster};

/// Route a [`SimConfig`] to the matching compiled backend (`cluster-actor` or `cluster-raft`).
pub fn dispatch_simulation(cfg: SimConfig) -> Result<VoprRunReport, String> {
    match cfg.backend {
        VoprBackendMode::Actor => {
            #[cfg(feature = "cluster-actor")]
            {
                run_simulation(cfg)
            }
            #[cfg(not(feature = "cluster-actor"))]
            {
                Err(
                    "backend 'actor' is not enabled in this build (missing feature cluster-actor)"
                        .into(),
                )
            }
        }
        VoprBackendMode::Raft => {
            #[cfg(feature = "cluster-raft")]
            {
                run_raft_simulation(cfg)
            }
            #[cfg(not(feature = "cluster-raft"))]
            {
                Err(
                    "backend 'raft' is not enabled in this build (missing feature cluster-raft)"
                        .into(),
                )
            }
        }
    }
}
