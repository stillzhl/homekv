//! Discrete-event packet-switched network with deterministic fault injection.
//!
//! Packets are stored in a `BTreeMap` keyed strictly by `(deliver_at_ns, packet_id)`
//! so delivery order is total and reproducible across runs.

use std::collections::{BTreeMap, BTreeSet};

use crate::cluster::actor::sim::clock::align_ceil_us_ns;
use crate::cluster::actor::sim::prng::SimPrng;
use crate::cluster::types::ClusterNodeId;

/// Monotonic unique identifier breaking delivery-time ties deterministically.
pub type PacketId = u64;

/// Per-directed-link network fault policy `(from -> to)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LinkPolicy {
    pub partitioned: bool,
    pub drop_ppm: u32,
    pub dup_ppm: u32,
    pub reorder_ppm: u32,
    pub min_delay_ns: u64,
    pub max_delay_ns: u64,
}

impl Default for LinkPolicy {
    fn default() -> Self {
        Self::healthy(2_000_000, 6_000_000)
    }
}

impl LinkPolicy {
    /// Construct a healthy link policy with bounded latency and no loss/duplication.
    pub const fn healthy(min_delay_ns: u64, max_delay_ns: u64) -> Self {
        Self {
            partitioned: false,
            drop_ppm: 0,
            dup_ppm: 0,
            reorder_ppm: 0,
            min_delay_ns,
            max_delay_ns,
        }
    }
}

/// Cumulative network delivery and fault injection counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NetworkStats {
    pub packets_sent: u64,
    pub packets_delivered: u64,
    pub packets_dropped: u64,
    pub packets_duplicated: u64,
    pub packets_reordered: u64,
    pub symmetric_partitions_injected: u64,
    pub asymmetric_partitions_injected: u64,
    pub heals_applied: u64,
}

/// A packet queued for future delivery inside [`SimNetwork`].
#[derive(Clone, Debug)]
pub struct QueuedPacket<M> {
    pub packet_id: PacketId,
    pub from: ClusterNodeId,
    pub to: ClusterNodeId,
    pub sent_at_ns: u64,
    pub deliver_at_ns: u64,
    pub duplicated: bool,
    pub payload: M,
}

/// Deterministic discrete-event network simulator.
#[derive(Clone, Debug)]
pub struct SimNetwork<M> {
    nodes: BTreeSet<ClusterNodeId>,
    default_policy: LinkPolicy,
    links: BTreeMap<(ClusterNodeId, ClusterNodeId), LinkPolicy>,
    queue: BTreeMap<(u64, PacketId), QueuedPacket<M>>,
    last_deliver_by_link: BTreeMap<(ClusterNodeId, ClusterNodeId), u64>,
    next_packet_id: PacketId,
    stats: NetworkStats,
}

impl<M: Clone> SimNetwork<M> {
    /// Initialize a fully connected network mesh over `node_ids`.
    pub fn new(node_ids: &[ClusterNodeId], default_policy: LinkPolicy) -> Self {
        let nodes: BTreeSet<ClusterNodeId> = node_ids.iter().copied().collect();
        let mut links = BTreeMap::new();
        for &from in &nodes {
            for &to in &nodes {
                if from != to {
                    links.insert((from, to), default_policy);
                }
            }
        }
        Self {
            nodes,
            default_policy,
            links,
            queue: BTreeMap::new(),
            last_deliver_by_link: BTreeMap::new(),
            next_packet_id: 1,
            stats: NetworkStats::default(),
        }
    }

    /// Return cumulative network statistics.
    pub const fn stats(&self) -> &NetworkStats {
        &self.stats
    }

    /// Number of packets currently in flight.
    pub fn in_flight_len(&self) -> usize {
        self.queue.len()
    }

    /// Earliest scheduled delivery timestamp in nanoseconds, if any.
    pub fn next_delivery_ns(&self) -> Option<u64> {
        self.queue.keys().next().map(|&(ns, _)| ns)
    }

    /// Read the active policy for directed link `(from -> to)`.
    pub fn link_policy(&self, from: ClusterNodeId, to: ClusterNodeId) -> LinkPolicy {
        self.links
            .get(&(from, to))
            .copied()
            .unwrap_or(self.default_policy)
    }

    /// Replace the policy for directed link `(from -> to)`.
    pub fn set_link_policy(&mut self, from: ClusterNodeId, to: ClusterNodeId, policy: LinkPolicy) {
        self.links.insert((from, to), policy);
    }

    /// Return whether directed link `(from -> to)` is currently partitioned.
    pub fn is_partitioned(&self, from: ClusterNodeId, to: ClusterNodeId) -> bool {
        self.link_policy(from, to).partitioned
    }

    /// Enqueue a packet on directed link `(from -> to)` with fault injection.
    ///
    /// Delivery timestamps are aligned upward to microsecond boundaries so
    /// lease real-time checks remain microsecond-exact. Returns the scheduled
    /// primary delivery time, or `None` if dropped or partitioned.
    pub fn send(
        &mut self,
        now_ns: u64,
        from: ClusterNodeId,
        to: ClusterNodeId,
        payload: M,
        prng: &mut SimPrng,
    ) -> Option<u64> {
        self.send_internal(now_ns, from, to, payload, prng, 0)
    }

    /// Enqueue a packet adding an explicit `extra_delay_ns` floor (e.g., to model
    /// pre-send persistence delay or link stalls without altering the link rule).
    pub fn send_with_extra_delay(
        &mut self,
        now_ns: u64,
        from: ClusterNodeId,
        to: ClusterNodeId,
        payload: M,
        prng: &mut SimPrng,
        extra_delay_ns: u64,
    ) -> Option<u64> {
        self.send_internal(now_ns, from, to, payload, prng, extra_delay_ns)
    }

    fn send_internal(
        &mut self,
        now_ns: u64,
        from: ClusterNodeId,
        to: ClusterNodeId,
        payload: M,
        prng: &mut SimPrng,
        extra_delay_ns: u64,
    ) -> Option<u64> {
        self.stats.packets_sent = self.stats.packets_sent.saturating_add(1);
        let policy = self.link_policy(from, to);
        if policy.partitioned || prng.chance_ppm(policy.drop_ppm) {
            self.stats.packets_dropped = self.stats.packets_dropped.saturating_add(1);
            return None;
        }

        let base_delay = prng.range_inclusive_u64(policy.min_delay_ns, policy.max_delay_ns);
        let mut deliver_at = align_ceil_us_ns(
            now_ns
                .saturating_add(base_delay)
                .saturating_add(extra_delay_ns),
        );

        let last_link_deliver = self
            .last_deliver_by_link
            .get(&(from, to))
            .copied()
            .unwrap_or(0);

        if prng.chance_ppm(policy.reorder_ppm) {
            self.stats.packets_reordered = self.stats.packets_reordered.saturating_add(1);
            if last_link_deliver > now_ns.saturating_add(1_000_000) {
                // Overtake the previous in-flight packet on this directed link.
                let min_early = align_ceil_us_ns(now_ns.saturating_add(1_000_000));
                if min_early < last_link_deliver {
                    deliver_at = min_early;
                } else {
                    deliver_at = align_ceil_us_ns(
                        deliver_at.saturating_add(prng.range_inclusive_u64(2_000_000, 12_000_000)),
                    );
                }
            } else {
                // Delay so a subsequent packet can overtake this one.
                deliver_at = align_ceil_us_ns(
                    deliver_at.saturating_add(prng.range_inclusive_u64(4_000_000, 18_000_000)),
                );
            }
        }

        let pkt_id = self.alloc_packet_id();
        self.queue.insert(
            (deliver_at, pkt_id),
            QueuedPacket {
                packet_id: pkt_id,
                from,
                to,
                sent_at_ns: now_ns,
                deliver_at_ns: deliver_at,
                duplicated: false,
                payload: payload.clone(),
            },
        );
        self.last_deliver_by_link
            .insert((from, to), last_link_deliver.max(deliver_at));

        if prng.chance_ppm(policy.dup_ppm) {
            self.stats.packets_duplicated = self.stats.packets_duplicated.saturating_add(1);
            let dup_extra = prng.range_inclusive_u64(1_000_000, 10_000_000);
            let dup_deliver_at = align_ceil_us_ns(deliver_at.saturating_add(dup_extra));
            let dup_id = self.alloc_packet_id();
            self.queue.insert(
                (dup_deliver_at, dup_id),
                QueuedPacket {
                    packet_id: dup_id,
                    from,
                    to,
                    sent_at_ns: now_ns,
                    deliver_at_ns: dup_deliver_at,
                    duplicated: true,
                    payload,
                },
            );
            let prev = self
                .last_deliver_by_link
                .get(&(from, to))
                .copied()
                .unwrap_or(0);
            self.last_deliver_by_link
                .insert((from, to), prev.max(dup_deliver_at));
        }

        Some(deliver_at)
    }

    /// Pop the next packet scheduled at or before `up_to_ns`.
    pub fn pop_due(&mut self, up_to_ns: u64) -> Option<QueuedPacket<M>> {
        let &(deliver_at, pkt_id) = self.queue.keys().next()?;
        if deliver_at > up_to_ns {
            return None;
        }
        let pkt = self.queue.remove(&(deliver_at, pkt_id))?;
        self.stats.packets_delivered = self.stats.packets_delivered.saturating_add(1);
        Some(pkt)
    }

    /// Cut both directions between every node in `group_a` and every node in `group_b`.
    pub fn partition_symmetric(
        &mut self,
        group_a: &BTreeSet<ClusterNodeId>,
        group_b: &BTreeSet<ClusterNodeId>,
    ) {
        let mut changed = false;
        for &a in group_a {
            for &b in group_b {
                if a == b {
                    continue;
                }
                let mut p_ab = self.link_policy(a, b);
                p_ab.partitioned = true;
                self.links.insert((a, b), p_ab);
                let mut p_ba = self.link_policy(b, a);
                p_ba.partitioned = true;
                self.links.insert((b, a), p_ba);
                changed = true;
            }
        }
        if changed {
            self.stats.symmetric_partitions_injected =
                self.stats.symmetric_partitions_injected.saturating_add(1);
        }
    }

    /// Cut only the directed link `from -> to`, leaving `to -> from` untouched
    /// (asymmetric one-way gray partition).
    pub fn partition_one_way(&mut self, from: ClusterNodeId, to: ClusterNodeId) {
        if from == to {
            return;
        }
        let mut policy = self.link_policy(from, to);
        policy.partitioned = true;
        self.links.insert((from, to), policy);
        self.stats.asymmetric_partitions_injected =
            self.stats.asymmetric_partitions_injected.saturating_add(1);
    }

    /// Heal a single directed link `from -> to` to healthy low-latency delivery.
    pub fn heal_link(&mut self, from: ClusterNodeId, to: ClusterNodeId, policy: LinkPolicy) {
        if from == to {
            return;
        }
        let mut healed = policy;
        healed.partitioned = false;
        healed.drop_ppm = 0;
        healed.dup_ppm = 0;
        healed.reorder_ppm = 0;
        self.links.insert((from, to), healed);
        self.stats.heals_applied = self.stats.heals_applied.saturating_add(1);
    }

    /// Heal all directed links strictly among nodes inside `group`, leaving
    /// links touching nodes outside `group` untouched.
    pub fn heal_between(&mut self, group: &BTreeSet<ClusterNodeId>) {
        let healthy = LinkPolicy::healthy(
            self.default_policy.min_delay_ns.min(2_000_000),
            self.default_policy.max_delay_ns.clamp(2_000_000, 5_000_000),
        );
        for &a in group {
            for &b in group {
                if a != b {
                    self.links.insert((a, b), healthy);
                }
            }
        }
        self.stats.heals_applied = self.stats.heals_applied.saturating_add(1);
    }

    /// Partition every directed link connecting a node inside `core` to a node
    /// outside `core` so non-core nodes remain isolated during Phase 2 healing.
    pub fn isolate_outside(&mut self, core: &BTreeSet<ClusterNodeId>) {
        let outside: BTreeSet<ClusterNodeId> = self
            .nodes
            .iter()
            .copied()
            .filter(|id| !core.contains(id))
            .collect();
        for &a in core {
            for &b in &outside {
                let mut p_ab = self.link_policy(a, b);
                p_ab.partitioned = true;
                self.links.insert((a, b), p_ab);
                let mut p_ba = self.link_policy(b, a);
                p_ba.partitioned = true;
                self.links.insert((b, a), p_ba);
            }
        }
    }

    fn alloc_packet_id(&mut self) -> PacketId {
        let id = self.next_packet_id;
        self.next_packet_id = self.next_packet_id.saturating_add(1);
        id
    }
}
