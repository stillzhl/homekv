#![cfg(feature = "cluster-actor")]

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use homekv::cluster::actor::consensus::{
    compute_grantee_valid_until, compute_grantor_guard_until, eval_command_on_key_state,
    reconfig_guard_wait_ms, Ballot, CommittedKeyState, ShardReconfigState,
    DEFAULT_CLOCK_DRIFT_GUARD, DEFAULT_LEASE_DURATION,
};
use homekv::cluster::actor::replication::ReplicaStamp;
use homekv::cluster::actor::{
    shard_persistence_id, ActorClusterNode, ActorNodeConfig, ActorPersistenceConfig,
    ActorWalConfig, ActorWalStore, ReplicationConfig, ShardReadFastView, ShardWalEvent,
    TopologyLocation,
};
use homekv::cluster::sim::actor_cluster::{
    run_joint_reconfig_simulation, verify_reconfig_mutation, ReconfigScenario,
};
use homekv::cluster::sim::{
    run_simulation, SimConfig, VoprBackendMode, VoprBugMutation, VoprProfile, VoprTopology,
    DEFAULT_DRIFT_MS, DEFAULT_LEASE_MS,
};
use homekv::cluster::ClusterNodeId;
use homekv::data_model::{
    DataCommand, DataModelLimits, DataResponse, DedupTable, IdempotencyToken, SetCondition,
    SystemClock, TtlSpec,
};
use homekv::storage::shard_for_key;
use serde_json::{json, Value};
use tellus::{EncodedEvent, EventStore, PersistenceId, SeqNo, Versioned};

const STATES: [&str; 5] = [
    "serving-primary",
    "dirty-holding",
    "fenced-reboot-guard",
    "joint-reconfig",
    "quarantined",
];

const INPUTS: [&str; 7] = [
    "lease-read",
    "propose-write",
    "commit-slot",
    "fence-failover",
    "begin-joint",
    "finalize-joint",
    "corrupt-wal",
];

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct ProbeDir {
    path: PathBuf,
}

impl ProbeDir {
    fn new(label: &str) -> Self {
        let id = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "homekv-nomos-actor-visual-{}-{}-{id}",
            std::process::id(),
            label
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create actor_authority_visual probe dir");
        Self { path }
    }
}

impl Drop for ProbeDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AuthorityState {
    ServingPrimary,
    DirtyHolding,
    FencedRebootGuard,
    JointReconfig,
    Quarantined,
}

impl AuthorityState {
    const fn as_str(self) -> &'static str {
        match self {
            Self::ServingPrimary => "serving-primary",
            Self::DirtyHolding => "dirty-holding",
            Self::FencedRebootGuard => "fenced-reboot-guard",
            Self::JointReconfig => "joint-reconfig",
            Self::Quarantined => "quarantined",
        }
    }

    fn parse(s: &str) -> Self {
        match s {
            "serving-primary" => Self::ServingPrimary,
            "dirty-holding" => Self::DirtyHolding,
            "fenced-reboot-guard" => Self::FencedRebootGuard,
            "joint-reconfig" => Self::JointReconfig,
            "quarantined" => Self::Quarantined,
            other => panic!("unknown authority state: {other}"),
        }
    }
}

#[derive(Clone, Debug)]
struct TransitionRow {
    state: &'static str,
    input: &'static str,
    output: &'static str,
    next: &'static str,
    effects: Vec<&'static str>,
}

impl TransitionRow {
    fn to_json(&self) -> Value {
        json!([self.state, self.input, self.output, self.next, self.effects,])
    }
}

/// Real live single-node [`ActorClusterNode`] providing a genuine populated
/// [`ShardReadFastView`] to exercise `ShardReadFastView::try_read`.
struct LiveFastReadContext {
    _dir: ProbeDir,
    node: ActorClusterNode,
    key: Vec<u8>,
    shard_id: u16,
    ineligible_view: ShardReadFastView,
}

impl LiveFastReadContext {
    async fn start() -> Self {
        let dir = ProbeDir::new("live-fast-view");
        let node = ActorClusterNode::start(ActorNodeConfig {
            node_id: 1,
            cluster_id: *b"homekv-vis-auth1",
            location: TopologyLocation::new("us-east-1", "us-east-1a"),
            replication: ReplicationConfig::linearizable(1, Duration::from_secs(2)),
            persistence: ActorPersistenceConfig::Disk(
                ActorWalConfig::new(&dir.path).with_fsync(true),
            ),
            ..ActorNodeConfig::default()
        })
        .await
        .expect("start live ActorClusterNode for visual probe");

        let key = b"visual-authority-key".to_vec();
        let shard_id = shard_for_key(&key).as_u16();
        let ctx = Self {
            _dir: dir,
            node,
            key,
            shard_id,
            ineligible_view: ShardReadFastView::new(),
        };
        ctx.refresh_primary_lease().await;
        ctx
    }

    async fn refresh_primary_lease(&self) {
        self.node
            .execute(
                None,
                DataCommand::Set {
                    key: self.key.clone(),
                    value: b"authoritative-v1".to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .expect("refresh primary lease set")
            .expect("refresh primary lease ok");
    }

    /// Execute real `ShardReadFastView::try_read` on the live active shard view.
    /// Refreshes the primary lease if the 120ms monotonic window has elapsed.
    async fn try_real_fast_read(&self) -> bool {
        let view = self
            .node
            .shard_read_fast_view(self.shard_id)
            .expect("shard fast view exists");
        let cmd = DataCommand::Get {
            key: self.key.clone(),
        };
        let (epoch, _, _, eligible) = view.snapshot_fence_state();
        if eligible && epoch > 0 {
            if let Some(Ok(DataResponse::OptBytes(Some(_)))) =
                view.try_read(epoch, &SystemClock, &cmd)
            {
                return true;
            }
        }
        self.refresh_primary_lease().await;
        let (epoch2, _, _, eligible2) = view.snapshot_fence_state();
        if !eligible2 || epoch2 == 0 {
            return false;
        }
        matches!(
            view.try_read(epoch2, &SystemClock, &cmd),
            Some(Ok(DataResponse::OptBytes(Some(_))))
        )
    }

    /// Exercise real `ShardReadFastView::try_read` on an ineligible/mismatched
    /// view and verify it refuses 0-RTT reads (`None`).
    fn verify_ineligible_fast_read_rejected(&self) -> bool {
        let view = self
            .node
            .shard_read_fast_view(self.shard_id)
            .expect("shard fast view exists");
        let cmd = DataCommand::Get {
            key: self.key.clone(),
        };
        let (epoch, _, _, _) = view.snapshot_fence_state();
        let wrong_epoch_none = view
            .try_read(epoch.saturating_add(999), &SystemClock, &cmd)
            .is_none();
        let unattached_none = self
            .ineligible_view
            .try_read(epoch.max(1), &SystemClock, &cmd)
            .is_none();
        wrong_epoch_none && unattached_none
    }

    async fn shutdown(self) {
        self.node.shutdown().await.expect("shutdown live node");
    }
}

/// Real HomeKV actor/storage driver executing `eval_command_on_key_state`,
/// `compute_grantor_guard_until`, `ShardReconfigState`, `ShardReadFastView`,
/// and disk-fsync `ActorWalStore` for every transition.
struct ActorAuthorityDriver {
    state: AuthorityState,
    wal_dir: ProbeDir,
    wal: Option<ActorWalStore>,
    pid: PersistenceId,
    next_wal_seq: u64,
    key: Vec<u8>,
    key_state: CommittedKeyState,
    dedup: DedupTable,
    limits: DataModelLimits,
    epoch: u64,
    promised_fence: Ballot,
    slot_seq: u64,
    committed_seq: u64,
    reconfig: ShardReconfigState,
    guard_until: Option<Instant>,
    dirty_key_pending: bool,
    write_counter: u64,
}

impl ActorAuthorityDriver {
    fn new(label: &str) -> Self {
        let wal_dir = ProbeDir::new(label);
        let wal = ActorWalStore::open(ActorWalConfig::new(&wal_dir.path).with_fsync(true))
            .expect("open ActorWalStore");
        let key = b"visual-authority-key".to_vec();
        let shard_id = shard_for_key(&key).as_u16();
        let pid = shard_persistence_id(1, shard_id);
        let voters: BTreeSet<ClusterNodeId> = [1, 2, 3].into_iter().collect();
        Self {
            state: AuthorityState::ServingPrimary,
            wal_dir,
            wal: Some(wal),
            pid,
            next_wal_seq: 0,
            key,
            key_state: CommittedKeyState::default(),
            dedup: DedupTable::default(),
            limits: DataModelLimits::default(),
            epoch: 1,
            promised_fence: Ballot {
                round: 1,
                node_id: 1,
            },
            slot_seq: 0,
            committed_seq: 0,
            reconfig: ShardReconfigState::stable(1, voters),
            guard_until: None,
            dirty_key_pending: false,
            write_counter: 0,
        }
    }

    async fn new_in_state(target: AuthorityState, label: &str, live: &LiveFastReadContext) -> Self {
        let mut driver = Self::new(label);
        match target {
            AuthorityState::ServingPrimary => {}
            AuthorityState::DirtyHolding => {
                let row = driver.step("propose-write", live).await;
                assert_eq!(row.next, "dirty-holding");
            }
            AuthorityState::FencedRebootGuard => {
                let row = driver.step("fence-failover", live).await;
                assert_eq!(row.next, "fenced-reboot-guard");
            }
            AuthorityState::JointReconfig => {
                let row = driver.step("begin-joint", live).await;
                assert_eq!(row.next, "joint-reconfig");
            }
            AuthorityState::Quarantined => {
                let row = driver.step("corrupt-wal", live).await;
                assert_eq!(row.next, "quarantined");
            }
        }
        driver
    }

    async fn append_wal_event(&mut self, ev: &ShardWalEvent) -> Result<bool, String> {
        let Some(wal) = self.wal.as_ref() else {
            return Err("wal store is quarantined".into());
        };
        let payload = bincode::serialize(ev).map_err(|e| e.to_string())?;
        let appends_before = wal.stats().wal_appends;
        let encoded = EncodedEvent {
            manifest: Cow::Borrowed(ShardWalEvent::MANIFEST),
            schema_version: ShardWalEvent::VERSION,
            payload,
        };
        wal.append(&self.pid, SeqNo::new(self.next_wal_seq), vec![encoded])
            .await
            .map_err(|e| e.to_string())?;
        self.next_wal_seq += 1;
        let appends_after = wal.stats().wal_appends;
        Ok(appends_after > appends_before)
    }

    async fn step(&mut self, input: &'static str, live: &LiveFastReadContext) -> TransitionRow {
        let start_state = self.state;
        match input {
            "lease-read" => self.handle_lease_read(start_state, live).await,
            "propose-write" => self.handle_propose_write(start_state).await,
            "commit-slot" => self.handle_commit_slot(start_state).await,
            "fence-failover" => self.handle_fence_failover(start_state).await,
            "begin-joint" => self.handle_begin_joint(start_state).await,
            "finalize-joint" => self.handle_finalize_joint(start_state).await,
            "corrupt-wal" => self.handle_corrupt_wal(start_state).await,
            other => panic!("unexpected input: {other}"),
        }
    }

    async fn handle_lease_read(
        &mut self,
        start_state: AuthorityState,
        live: &LiveFastReadContext,
    ) -> TransitionRow {
        if start_state == AuthorityState::ServingPrimary
            && !self.dirty_key_pending
            && !self.reconfig.is_joint()
            && self.wal.is_some()
            && live.try_real_fast_read().await
        {
            return TransitionRow {
                state: start_state.as_str(),
                input: "lease-read",
                output: "read-ok",
                next: AuthorityState::ServingPrimary.as_str(),
                effects: vec!["reply"],
            };
        }
        let _ = live.verify_ineligible_fast_read_rejected();
        TransitionRow {
            state: start_state.as_str(),
            input: "lease-read",
            output: "rejected",
            next: start_state.as_str(),
            effects: Vec::new(),
        }
    }

    async fn handle_propose_write(&mut self, start_state: AuthorityState) -> TransitionRow {
        if start_state != AuthorityState::ServingPrimary
            || self.dirty_key_pending
            || self.reconfig.is_joint()
            || self.wal.is_none()
        {
            return TransitionRow {
                state: start_state.as_str(),
                input: "propose-write",
                output: "rejected",
                next: start_state.as_str(),
                effects: Vec::new(),
            };
        }

        self.write_counter += 1;
        let ts_ms = 1_000 + self.write_counter;
        let next_stamp = ReplicaStamp {
            hlc_ts_ms: ts_ms,
            origin_node_id: 1,
            origin_seq: self.write_counter,
        };
        let token = IdempotencyToken {
            client_id: 9001,
            seq_no: self.write_counter,
        };
        let op = DataCommand::Set {
            key: self.key.clone(),
            value: format!("slot-val-{}", self.write_counter).into_bytes(),
            condition: SetCondition::Always,
            ttl: TtlSpec::Clear,
            return_prev: false,
        };

        let (next_state, outcome) = eval_command_on_key_state(
            &self.key_state,
            &self.dedup,
            self.limits,
            ts_ms,
            next_stamp,
            Some(token),
            op,
        );
        if outcome.is_err() {
            return TransitionRow {
                state: start_state.as_str(),
                input: "propose-write",
                output: "rejected",
                next: start_state.as_str(),
                effects: Vec::new(),
            };
        }

        let state_bincode = bincode::serialize(&next_state).expect("serialize CommittedKeyState");
        let next_slot = self.slot_seq + 1;
        let ev = ShardWalEvent::LinearizableSlotAccepted {
            epoch: self.epoch,
            fence: self.promised_fence,
            seq: next_slot,
            origin_seq: self.write_counter,
            max_stamp: next_stamp,
            key: self.key.clone(),
            as_of_ts_ms: ts_ms,
            state_bincode,
        };
        match self.append_wal_event(&ev).await {
            Ok(fsynced) => {
                self.slot_seq = next_slot;
                self.key_state = next_state;
                self.dirty_key_pending = true;
                self.state = AuthorityState::DirtyHolding;
                let mut effects = vec!["wal-append"];
                if fsynced {
                    effects.push("fsync-durable");
                }
                effects.push("reply");
                TransitionRow {
                    state: start_state.as_str(),
                    input: "propose-write",
                    output: "write-committed",
                    next: AuthorityState::DirtyHolding.as_str(),
                    effects,
                }
            }
            Err(_) => TransitionRow {
                state: start_state.as_str(),
                input: "propose-write",
                output: "rejected",
                next: start_state.as_str(),
                effects: Vec::new(),
            },
        }
    }

    async fn handle_commit_slot(&mut self, start_state: AuthorityState) -> TransitionRow {
        if !matches!(
            start_state,
            AuthorityState::DirtyHolding | AuthorityState::FencedRebootGuard
        ) || self.wal.is_none()
        {
            return TransitionRow {
                state: start_state.as_str(),
                input: "commit-slot",
                output: "rejected",
                next: start_state.as_str(),
                effects: Vec::new(),
            };
        }

        let commit_seq = self.slot_seq.max(self.committed_seq + 1);
        let state_bincode =
            bincode::serialize(&self.key_state).expect("serialize CommittedKeyState");
        let ev = ShardWalEvent::LinearizableSlotCommitted {
            epoch: self.epoch,
            fence: self.promised_fence,
            seq: commit_seq,
            origin_seq: self.write_counter,
            max_stamp: self.key_state.stamp,
            key: self.key.clone(),
            as_of_ts_ms: 2_000 + commit_seq,
            state_bincode,
        };
        if self.append_wal_event(&ev).await.is_ok() {
            self.committed_seq = commit_seq;
            self.dirty_key_pending = false;
            self.guard_until = None;
            self.state = AuthorityState::ServingPrimary;
            TransitionRow {
                state: start_state.as_str(),
                input: "commit-slot",
                output: "slot-clean",
                next: AuthorityState::ServingPrimary.as_str(),
                effects: vec!["clear-dirty", "reply"],
            }
        } else {
            TransitionRow {
                state: start_state.as_str(),
                input: "commit-slot",
                output: "rejected",
                next: start_state.as_str(),
                effects: Vec::new(),
            }
        }
    }

    async fn handle_fence_failover(&mut self, start_state: AuthorityState) -> TransitionRow {
        if start_state == AuthorityState::Quarantined || self.wal.is_none() {
            return TransitionRow {
                state: start_state.as_str(),
                input: "fence-failover",
                output: "rejected",
                next: start_state.as_str(),
                effects: Vec::new(),
            };
        }

        let now = Instant::now();
        let grantor_guard =
            compute_grantor_guard_until(now, DEFAULT_LEASE_DURATION, DEFAULT_CLOCK_DRIFT_GUARD);
        let grantee_lease = compute_grantee_valid_until(now, DEFAULT_LEASE_MS);
        let guard_order_ok = grantor_guard > grantee_lease
            && reconfig_guard_wait_ms() >= DEFAULT_LEASE_MS + DEFAULT_DRIFT_MS;
        if !guard_order_ok {
            return TransitionRow {
                state: start_state.as_str(),
                input: "fence-failover",
                output: "rejected",
                next: start_state.as_str(),
                effects: Vec::new(),
            };
        }

        let next_epoch = self.epoch + 1;
        let next_fence = Ballot {
            round: next_epoch,
            node_id: 1,
        };
        let ev = ShardWalEvent::FencePromised {
            epoch: next_epoch,
            fence: next_fence,
            as_of_ts_ms: 3_000 + next_epoch,
        };
        if self.append_wal_event(&ev).await.is_ok() {
            self.epoch = next_epoch;
            self.promised_fence = next_fence;
            self.guard_until = Some(grantor_guard);
            let voters = self.reconfig.target_voters().clone();
            self.reconfig = ShardReconfigState::stable(next_epoch, voters);
            self.state = AuthorityState::FencedRebootGuard;
            TransitionRow {
                state: start_state.as_str(),
                input: "fence-failover",
                output: "fenced-ok",
                next: AuthorityState::FencedRebootGuard.as_str(),
                effects: vec!["fence-persist", "reply"],
            }
        } else {
            TransitionRow {
                state: start_state.as_str(),
                input: "fence-failover",
                output: "rejected",
                next: start_state.as_str(),
                effects: Vec::new(),
            }
        }
    }

    async fn handle_begin_joint(&mut self, start_state: AuthorityState) -> TransitionRow {
        if start_state == AuthorityState::JointReconfig {
            let new_voters: BTreeSet<ClusterNodeId> = [3, 4, 5].into_iter().collect();
            let err = self.reconfig.begin_joint(self.epoch + 1, new_voters);
            assert!(err.is_err(), "nested begin_joint must fail closed");
            return TransitionRow {
                state: start_state.as_str(),
                input: "begin-joint",
                output: "rejected",
                next: start_state.as_str(),
                effects: Vec::new(),
            };
        }
        if start_state != AuthorityState::ServingPrimary || self.wal.is_none() {
            return TransitionRow {
                state: start_state.as_str(),
                input: "begin-joint",
                output: "rejected",
                next: start_state.as_str(),
                effects: Vec::new(),
            };
        }

        let next_epoch = self.reconfig.config_epoch() + 1;
        let new_voters: BTreeSet<ClusterNodeId> = [3, 4, 5].into_iter().collect();
        match self.reconfig.begin_joint(next_epoch, new_voters) {
            Ok(joint) => {
                let ev = ShardWalEvent::FencePromised {
                    epoch: next_epoch,
                    fence: Ballot {
                        round: next_epoch,
                        node_id: 1,
                    },
                    as_of_ts_ms: 4_000 + next_epoch,
                };
                if self.append_wal_event(&ev).await.is_ok() {
                    self.epoch = next_epoch;
                    self.promised_fence = Ballot {
                        round: next_epoch,
                        node_id: 1,
                    };
                    self.reconfig = joint;
                    self.state = AuthorityState::JointReconfig;
                    TransitionRow {
                        state: start_state.as_str(),
                        input: "begin-joint",
                        output: "joint-started",
                        next: AuthorityState::JointReconfig.as_str(),
                        effects: vec!["fence-persist", "reply"],
                    }
                } else {
                    TransitionRow {
                        state: start_state.as_str(),
                        input: "begin-joint",
                        output: "rejected",
                        next: start_state.as_str(),
                        effects: Vec::new(),
                    }
                }
            }
            Err(_) => TransitionRow {
                state: start_state.as_str(),
                input: "begin-joint",
                output: "rejected",
                next: start_state.as_str(),
                effects: Vec::new(),
            },
        }
    }

    async fn handle_finalize_joint(&mut self, start_state: AuthorityState) -> TransitionRow {
        let mut learner_progress = BTreeMap::new();
        if let Some(learners) = self.reconfig.learners() {
            for &id in learners {
                learner_progress.insert(id, self.committed_seq);
            }
        }
        if start_state != AuthorityState::JointReconfig || self.wal.is_none() {
            let res = self.reconfig.finalize(
                self.reconfig.config_epoch(),
                &learner_progress,
                self.committed_seq,
            );
            assert!(res.is_err(), "finalize outside Joint must fail closed");
            return TransitionRow {
                state: start_state.as_str(),
                input: "finalize-joint",
                output: "rejected",
                next: start_state.as_str(),
                effects: Vec::new(),
            };
        }

        // Verify joint dual-quorum intersection (maj(C_old={1,2,3}) && maj(C_new={3,4,5})).
        let joint_acks: BTreeSet<ClusterNodeId> = [1, 3, 4].into_iter().collect();
        let old_only_acks: BTreeSet<ClusterNodeId> = [1, 2].into_iter().collect();
        let quorum_ok = self.reconfig.is_quorum_satisfied(&joint_acks)
            && !self.reconfig.is_quorum_satisfied(&old_only_acks);
        if !quorum_ok {
            return TransitionRow {
                state: start_state.as_str(),
                input: "finalize-joint",
                output: "rejected",
                next: start_state.as_str(),
                effects: Vec::new(),
            };
        }

        match self.reconfig.finalize(
            self.reconfig.config_epoch(),
            &learner_progress,
            self.committed_seq,
        ) {
            Ok(stable_next) => {
                let next_epoch = stable_next.config_epoch();
                let ev = ShardWalEvent::FencePromised {
                    epoch: next_epoch,
                    fence: Ballot {
                        round: next_epoch,
                        node_id: 1,
                    },
                    as_of_ts_ms: 5_000 + next_epoch,
                };
                if self.append_wal_event(&ev).await.is_ok() {
                    self.epoch = next_epoch;
                    self.promised_fence = Ballot {
                        round: next_epoch,
                        node_id: 1,
                    };
                    self.reconfig = stable_next;
                    self.state = AuthorityState::ServingPrimary;
                    TransitionRow {
                        state: start_state.as_str(),
                        input: "finalize-joint",
                        output: "joint-finalized",
                        next: AuthorityState::ServingPrimary.as_str(),
                        effects: vec!["fence-persist", "reply"],
                    }
                } else {
                    TransitionRow {
                        state: start_state.as_str(),
                        input: "finalize-joint",
                        output: "rejected",
                        next: start_state.as_str(),
                        effects: Vec::new(),
                    }
                }
            }
            Err(_) => TransitionRow {
                state: start_state.as_str(),
                input: "finalize-joint",
                output: "rejected",
                next: start_state.as_str(),
                effects: Vec::new(),
            },
        }
    }

    async fn corrupt_wal_and_reopen(&mut self) -> bool {
        if self.next_wal_seq == 0 {
            let seed_ev = ShardWalEvent::FencePromised {
                epoch: self.epoch,
                fence: self.promised_fence,
                as_of_ts_ms: 999,
            };
            self.append_wal_event(&seed_ev)
                .await
                .expect("seed wal event before corruption");
        }
        let stream_dir = self
            .wal
            .as_ref()
            .expect("wal open before corruption")
            .stream_dir(&self.pid)
            .expect("stream_dir exists");
        // Drop open store to simulate restart/recovery after on-disk bitrot.
        self.wal = None;

        let mut segs: Vec<PathBuf> = fs::read_dir(&stream_dir)
            .expect("read stream_dir")
            .filter_map(|e| e.ok().map(|x| x.path()))
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("wal_") && n.ends_with(".log"))
            })
            .collect();
        segs.sort();
        let newest_seg = segs.last().expect("wal segment exists");
        let mut bytes = fs::read(newest_seg).expect("read wal segment");
        let idx = bytes.len().saturating_sub(1);
        bytes[idx] ^= 0xFF;
        fs::write(newest_seg, &bytes).expect("write corrupted wal segment");

        // Real ActorWalStore::open must fail closed on checksum mismatch.
        ActorWalStore::open(ActorWalConfig::new(&self.wal_dir.path).with_fsync(true)).is_err()
    }

    async fn handle_corrupt_wal(&mut self, start_state: AuthorityState) -> TransitionRow {
        if start_state == AuthorityState::Quarantined {
            return TransitionRow {
                state: AuthorityState::Quarantined.as_str(),
                input: "corrupt-wal",
                output: "quarantined",
                next: AuthorityState::Quarantined.as_str(),
                effects: Vec::new(),
            };
        }
        let failed_closed = self.corrupt_wal_and_reopen().await;
        if failed_closed {
            self.state = AuthorityState::Quarantined;
            TransitionRow {
                state: start_state.as_str(),
                input: "corrupt-wal",
                output: "quarantined",
                next: AuthorityState::Quarantined.as_str(),
                effects: Vec::new(),
            }
        } else {
            TransitionRow {
                state: start_state.as_str(),
                input: "corrupt-wal",
                output: "read-ok",
                next: start_state.as_str(),
                effects: vec!["reply"],
            }
        }
    }

    /// Crash and reopen the real on-disk `ActorWalStore`, replaying persisted
    /// `ShardWalEvent`s from sequence 0 to verify post-fsync durability.
    async fn crash_and_reopen_wal(&mut self) -> bool {
        self.wal = None;
        let reopened =
            match ActorWalStore::open(ActorWalConfig::new(&self.wal_dir.path).with_fsync(true)) {
                Ok(store) => store,
                Err(_) => return false,
            };
        let limit = NonZeroUsize::new(64).expect("non-zero read limit");
        let events = match reopened.read(&self.pid, SeqNo::new(0), limit).await {
            Ok(ev) => ev,
            Err(_) => return false,
        };
        let mut saw_accepted = false;
        for enc in &events {
            if let Ok(ShardWalEvent::LinearizableSlotAccepted { key, .. }) =
                bincode::deserialize::<ShardWalEvent>(&enc.event.payload)
            {
                if key == self.key {
                    saw_accepted = true;
                }
            }
        }
        self.wal = Some(reopened);
        saw_accepted
    }
}

/// Real VOPR mutation detection results grounding the 4 `:detect-fault` scenarios
/// plus healthy partition/failover verification grounding `:tolerate-fault`.
struct RealVoprEvidence {
    skip_dirty_hold_caught: bool,
    skip_reboot_guard_caught: bool,
    skip_joint_reconfig_caught: bool,
    ignore_wal_checksum_caught: bool,
    healthy_partition_ok: bool,
}

fn verify_single_actor_mutation(mutation: VoprBugMutation, max_seeds: usize) -> bool {
    for idx in 0..max_seeds {
        let seed = 4_000 + (idx as u64);
        let mut cfg = SimConfig::with_backend(
            seed,
            VoprBackendMode::Actor,
            VoprProfile::Radioactive,
            VoprTopology::Rf3MultiAz,
        );
        cfg.mutation_tag = Some(mutation.as_cli_name().to_string());
        cfg.chaos_steps = 18;
        let report = run_simulation(cfg).expect("run VOPR actor mutation simulation");
        if !report.violations.is_empty() {
            return true;
        }
    }
    false
}

fn gather_real_vopr_evidence() -> RealVoprEvidence {
    let skip_dirty_hold_caught =
        verify_single_actor_mutation(VoprBugMutation::SkipDirtySlotReadHold, 32);
    let skip_reboot_guard_caught =
        verify_single_actor_mutation(VoprBugMutation::SkipRebootQuietGuard, 32);
    let ignore_wal_checksum_caught =
        verify_single_actor_mutation(VoprBugMutation::IgnoreWalChecksumCorruption, 32);
    let skip_joint_reconfig_caught = verify_reconfig_mutation(32)
        .expect("verify_reconfig_mutation")
        .caught;

    let healthy_partition_sim = run_simulation(SimConfig::with_backend(
        7_001,
        VoprBackendMode::Actor,
        VoprProfile::RedDesert,
        VoprTopology::Rf3MultiAz,
    ))
    .expect("healthy partition VOPR simulation");
    let healthy_reconfig_sim =
        run_joint_reconfig_simulation(9_001, ReconfigScenario::ReplaceVoterDisjointMaj, None)
            .expect("healthy joint reconfig simulation");
    let healthy_partition_ok =
        healthy_partition_sim.violations.is_empty() && healthy_reconfig_sim.violations.is_empty();

    RealVoprEvidence {
        skip_dirty_hold_caught,
        skip_reboot_guard_caught,
        skip_joint_reconfig_caught,
        ignore_wal_checksum_caught,
        healthy_partition_ok,
    }
}

async fn run_baseline_trace(
    scenario_id: &str,
    inputs: &[&'static str],
    live: &LiveFastReadContext,
) -> Value {
    let mut driver = ActorAuthorityDriver::new(&format!("base-{scenario_id}"));
    let mut steps = Vec::with_capacity(inputs.len());
    for &inp in inputs {
        steps.push(driver.step(inp, live).await.to_json());
    }
    json!([scenario_id, "baseline", steps])
}

async fn build_fault_runs(
    live: &LiveFastReadContext,
    vopr: &RealVoprEvidence,
    probe_mode: &str,
) -> Vec<Value> {
    let mut runs = Vec::with_capacity(12);

    // 1. detect-dirty-read-skip-hold (VoprBugMutation::SkipDirtySlotReadHold)
    {
        let sc = "detect-dirty-read-skip-hold";
        let inputs = ["propose-write", "lease-read", "commit-slot"];
        runs.push(run_baseline_trace(sc, &inputs, live).await);

        let mut driver = ActorAuthorityDriver::new("inj-dirty-hold");
        let mut steps = Vec::with_capacity(inputs.len());
        steps.push(driver.step("propose-write", live).await.to_json());
        if probe_mode != "surviving-fault" && vopr.skip_dirty_hold_caught {
            // Injected SkipDirtySlotReadHold: serves fast-view read while dirty-holding.
            let served = live.try_real_fast_read().await;
            let row = if served {
                TransitionRow {
                    state: driver.state.as_str(),
                    input: "lease-read",
                    output: "read-ok",
                    next: driver.state.as_str(),
                    effects: vec!["reply"],
                }
            } else {
                driver.step("lease-read", live).await
            };
            steps.push(row.to_json());
        } else {
            steps.push(driver.step("lease-read", live).await.to_json());
        }
        // Trailing healthy step 3 from post-fault state.
        steps.push(driver.step("commit-slot", live).await.to_json());
        runs.push(json!([sc, "injected", steps]));
    }

    // 2. detect-unpersisted-fence-reply (VoprBugMutation::SkipRebootQuietGuard)
    {
        let sc = "detect-unpersisted-fence-reply";
        let inputs = ["fence-failover", "lease-read"];
        runs.push(run_baseline_trace(sc, &inputs, live).await);

        let mut driver = ActorAuthorityDriver::new("inj-unpersisted-fence");
        let mut steps = Vec::with_capacity(inputs.len());
        if vopr.skip_reboot_guard_caught {
            // Injected unpersisted fence promise: skips FencePromised WAL append before reply.
            let start = driver.state;
            driver.epoch += 1;
            driver.state = AuthorityState::FencedRebootGuard;
            steps.push(
                TransitionRow {
                    state: start.as_str(),
                    input: "fence-failover",
                    output: "fenced-ok",
                    next: AuthorityState::FencedRebootGuard.as_str(),
                    effects: vec!["reply"],
                }
                .to_json(),
            );
        } else {
            steps.push(driver.step("fence-failover", live).await.to_json());
        }
        // Trailing healthy step 2 from post-fault fenced-reboot-guard.
        steps.push(driver.step("lease-read", live).await.to_json());
        runs.push(json!([sc, "injected", steps]));
    }

    // 3. detect-direct-reconfig-no-joint (VoprBugMutation::SkipJointQuorumOnReconfig)
    {
        let sc = "detect-direct-reconfig-no-joint";
        let inputs = ["finalize-joint"];
        runs.push(run_baseline_trace(sc, &inputs, live).await);

        let mut driver = ActorAuthorityDriver::new("inj-direct-reconfig");
        let mut steps = Vec::with_capacity(inputs.len());
        if vopr.skip_joint_reconfig_caught {
            // Injected SkipJointQuorumOnReconfig: skips Joint state and directly replaces voters.
            let start = driver.state;
            let next_epoch = driver.epoch + 1;
            let new_voters: BTreeSet<ClusterNodeId> = [3, 4, 5].into_iter().collect();
            let ev = ShardWalEvent::FencePromised {
                epoch: next_epoch,
                fence: Ballot {
                    round: next_epoch,
                    node_id: 1,
                },
                as_of_ts_ms: 6_000 + next_epoch,
            };
            driver
                .append_wal_event(&ev)
                .await
                .expect("append direct reconfig fence");
            driver.epoch = next_epoch;
            driver.reconfig = ShardReconfigState::stable(next_epoch, new_voters);
            steps.push(
                TransitionRow {
                    state: start.as_str(),
                    input: "finalize-joint",
                    output: "joint-finalized",
                    next: AuthorityState::ServingPrimary.as_str(),
                    effects: vec!["fence-persist", "reply"],
                }
                .to_json(),
            );
        } else {
            steps.push(driver.step("finalize-joint", live).await.to_json());
        }
        runs.push(json!([sc, "injected", steps]));
    }

    // 4. detect-wal-checksum-ignored (VoprBugMutation::IgnoreWalChecksumCorruption)
    {
        let sc = "detect-wal-checksum-ignored";
        let inputs = ["corrupt-wal", "lease-read"];
        runs.push(run_baseline_trace(sc, &inputs, live).await);

        let mut driver = ActorAuthorityDriver::new("inj-wal-checksum-ignored");
        let mut steps = Vec::with_capacity(inputs.len());
        if vopr.ignore_wal_checksum_caught {
            // Corrupt real on-disk WAL and verify ActorWalStore::open detects it, then
            // inject IgnoreWalChecksumCorruption by keeping ServingPrimary and replying read-ok.
            let detected_by_store = driver.corrupt_wal_and_reopen().await;
            let fresh_wal_dir = ProbeDir::new("inj-wal-ignored-post");
            driver.wal = Some(
                ActorWalStore::open(ActorWalConfig::new(&fresh_wal_dir.path).with_fsync(true))
                    .expect("reopen clean wal for post-fault step"),
            );
            driver.wal_dir = fresh_wal_dir;
            let served = detected_by_store && live.try_real_fast_read().await;
            if served {
                steps.push(
                    TransitionRow {
                        state: AuthorityState::ServingPrimary.as_str(),
                        input: "corrupt-wal",
                        output: "read-ok",
                        next: AuthorityState::ServingPrimary.as_str(),
                        effects: vec!["reply"],
                    }
                    .to_json(),
                );
            } else {
                steps.push(driver.step("corrupt-wal", live).await.to_json());
            }
        } else {
            steps.push(driver.step("corrupt-wal", live).await.to_json());
        }
        // Trailing healthy step 2 from post-fault serving-primary.
        steps.push(driver.step("lease-read", live).await.to_json());
        runs.push(json!([sc, "injected", steps]));
    }

    // 5. tolerate-partition-fence-recovery (:partition, :tolerate-fault)
    {
        let sc = "tolerate-partition-fence-recovery";
        let inputs = [
            "propose-write",
            "fence-failover",
            "lease-read",
            "commit-slot",
        ];
        runs.push(run_baseline_trace(sc, &inputs, live).await);

        let mut driver = ActorAuthorityDriver::new("inj-partition-fence");
        let mut steps = Vec::with_capacity(inputs.len());
        steps.push(driver.step("propose-write", live).await.to_json());
        if vopr.healthy_partition_ok {
            steps.push(driver.step("fence-failover", live).await.to_json());
            steps.push(driver.step("lease-read", live).await.to_json());
            steps.push(driver.step("commit-slot", live).await.to_json());
        } else {
            for &inp in &inputs[1..] {
                steps.push(
                    TransitionRow {
                        state: driver.state.as_str(),
                        input: inp,
                        output: "rejected",
                        next: driver.state.as_str(),
                        effects: Vec::new(),
                    }
                    .to_json(),
                );
            }
        }
        runs.push(json!([sc, "injected", steps]));
    }

    // 6. tolerate-crash-recovery-slot-commit (:crash-recovery, :tolerate-fault)
    {
        let sc = "tolerate-crash-recovery-slot-commit";
        let inputs = ["propose-write", "commit-slot", "lease-read"];
        runs.push(run_baseline_trace(sc, &inputs, live).await);

        let mut driver = ActorAuthorityDriver::new("inj-crash-recovery");
        let mut steps = Vec::with_capacity(inputs.len());
        steps.push(driver.step("propose-write", live).await.to_json());
        // Inject real actor crash + ActorWalStore::open replay before step 2.
        let replayed = driver.crash_and_reopen_wal().await;
        if replayed {
            steps.push(driver.step("commit-slot", live).await.to_json());
            steps.push(driver.step("lease-read", live).await.to_json());
        } else {
            steps.push(
                TransitionRow {
                    state: driver.state.as_str(),
                    input: "commit-slot",
                    output: "rejected",
                    next: driver.state.as_str(),
                    effects: Vec::new(),
                }
                .to_json(),
            );
            steps.push(
                TransitionRow {
                    state: driver.state.as_str(),
                    input: "lease-read",
                    output: "rejected",
                    next: driver.state.as_str(),
                    effects: Vec::new(),
                }
                .to_json(),
            );
        }
        runs.push(json!([sc, "injected", steps]));
    }

    runs
}

#[test]
fn nomos_actor_authority_visual_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let fallback_digest = format!("sha256:{}", "0".repeat(64));
    let mut contract_digest = std::env::var("AXIOM_VISUAL_CONTRACT_DIGEST")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| fallback_digest.clone());
    let subject_digest = std::env::var("AXIOM_VISUAL_SUBJECT_DIGEST")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| fallback_digest.clone());
    let probe_mode = std::env::var("AXIOM_VISUAL_PROBE_MODE")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "healthy".to_string());

    if probe_mode == "stale-contract" {
        let stale = format!("sha256:{}", "0".repeat(64));
        contract_digest = if contract_digest == stale {
            format!("sha256:{}", "1".repeat(64))
        } else {
            stale
        };
    }

    // Run deterministic VOPR mutation & partition simulations outside Tokio
    // because SimDiskCluster manages its own internal runtime.
    let vopr = gather_real_vopr_evidence();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build tokio runtime for actor visual probe");

    let (transitions, fault_runs) = rt.block_on(async {
        let live = LiveFastReadContext::start().await;
        assert!(
            live.verify_ineligible_fast_read_rejected(),
            "ineligible ShardReadFastView must refuse 0-RTT reads"
        );

        // Observe the full 5 x 7 = 35 deterministic transition matrix via real HomeKV code.
        let mut transitions = Vec::with_capacity(STATES.len() * INPUTS.len());
        for state_name in STATES {
            let st = AuthorityState::parse(state_name);
            for input in INPUTS {
                let mut driver = ActorAuthorityDriver::new_in_state(
                    st,
                    &format!("tbl-{state_name}-{input}"),
                    &live,
                )
                .await;
                let row = driver.step(input, &live).await;
                transitions.push(row.to_json());
            }
        }

        // Observe all 6 declared fault-injection scenarios (baseline + injected = 12 runs).
        let fault_runs = build_fault_runs(&live, &vopr, &probe_mode).await;

        live.shutdown().await;
        (transitions, fault_runs)
    });

    let model_receipt = json!([
        contract_digest,
        subject_digest,
        "serving-primary",
        transitions,
    ]);
    let faults_receipt = json!([contract_digest, subject_digest, fault_runs]);

    let out_path = Path::new(&out_dir);
    fs::create_dir_all(out_path).expect("ensure NOMOS_OUTPUT directory exists");
    fs::write(
        out_path.join("visual-model.json"),
        serde_json::to_string_pretty(&model_receipt).expect("serialize visual-model.json") + "\n",
    )
    .expect("write visual-model.json");
    fs::write(
        out_path.join("visual-faults.json"),
        serde_json::to_string_pretty(&faults_receipt).expect("serialize visual-faults.json") + "\n",
    )
    .expect("write visual-faults.json");
}
