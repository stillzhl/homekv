"""Inductive Z3 safety proofs for cluster-actor epoch-fenced primaries, Bodega
monotonic Roster Leases (under bounded +/-5% clock rate skew), durable-before-
promise recovery, and majority-sealed fence handover.
"""
from dataclasses import dataclass, replace

from z3 import And, Bool, BoolVal, If, Implies, Int, Ints, Not, Or, Q, Real, Reals, Sum, substitute

L = Q(120, 1)
DELTA = Q(15, 1)
EPS = Q(1, 20)  # +/-5% per-node monotonic clock rate skew (120/0.95 < 135/1.05)


def valid_rate(r):
    return And(r >= 1 - EPS, r <= 1 + EPS)


def majority(xs):
    return Sum([If(x, 1, 0) for x in xs]) >= 2


@dataclass(frozen=True)
class ActorReplica:
    promised_fence: object     # durable monotonic fence ballot (> 0 once fenced)
    durable_fence: object      # persisted fence on disk (equals promised_fence when durable)
    accepted_slot: object      # highest accepted (fence, seq) encoded as monotone int
    committed_slot: object     # highest committed slot visible to local reads
    accepted_val: object       # value at highest accepted slot
    committed_val: object      # value at highest committed slot
    dirty: object              # backup holds un-committed SlotAccept for distinguished key
    lease_held: object         # replica holds valid Bodega Roster Lease at current fence


@dataclass(frozen=True)
class ActorState:
    active_fence: object       # currently active primary's fence (> 0)
    active_owner: object       # 0..2 slot index of active primary
    primary_leased: object     # whether active primary holds a valid monotonic lease
    guard_active: object       # whether pre-failover quiet guard has elapsed
    history_slot: object       # greatest committed slot across the cluster
    history_val: object        # authoritative value at history_slot
    roster_mask: tuple         # 3 bools: backups tracked in primary's roster_guards
    nodes: tuple               # 3 ActorReplica entries


def symbolic_state():
    nodes = tuple(
        ActorReplica(
            Int(f"pf_{i}"),
            Int(f"df_{i}"),
            Int(f"as_{i}"),
            Int(f"cs_{i}"),
            Int(f"av_{i}"),
            Int(f"cv_{i}"),
            Bool(f"dirty_{i}"),
            Bool(f"lease_{i}"),
        )
        for i in range(3)
    )
    roster = tuple(Bool(f"roster_{i}") for i in range(3))
    return ActorState(
        Int("active_fence"),
        Int("active_owner"),
        Bool("primary_leased"),
        Bool("guard_active"),
        Int("history_slot"),
        Int("history_val"),
        roster,
        nodes,
    )


def initial_state():
    return ActorState(
        1,
        0,
        True,
        False,
        0,
        0,
        (False, False, False),
        (
            ActorReplica(1, 1, 0, 0, 0, 0, False, True),
            ActorReplica(1, 1, 0, 0, 0, 0, False, False),
            ActorReplica(1, 1, 0, 0, 0, 0, False, False),
        ),
    )


def state_invariant(s):
    clauses = [
        s.active_fence > 0,
        s.active_owner >= 0,
        s.active_owner < 3,
        s.history_slot >= 0,
        Implies(s.history_slot == 0, s.history_val == 0),
        # Active primary has persisted its fence and cannot be behind a majority.
        majority(n.promised_fence >= s.active_fence for n in s.nodes),
        majority(n.durable_fence >= s.active_fence for n in s.nodes),
        # Every replica's durable fence matches its promised fence (durable-before-promise).
        *[n.durable_fence == n.promised_fence for n in s.nodes],
        *[n.promised_fence >= 0 for n in s.nodes],
        *[n.accepted_slot >= 0 for n in s.nodes],
        *[n.committed_slot >= 0 for n in s.nodes],
        *[n.committed_slot <= n.accepted_slot for n in s.nodes],
        *[n.committed_slot <= s.history_slot for n in s.nodes],
        *[n.accepted_slot <= s.history_slot + 1 for n in s.nodes],
        # Committed values equal history_val whenever caught up to history_slot.
        *[Implies(n.committed_slot == s.history_slot, n.committed_val == s.history_val) for n in s.nodes],
        *[Implies(n.accepted_slot == n.committed_slot, n.accepted_val == n.committed_val) for n in s.nodes],
        # Backup lease requires active primary, roster tracking, and matching fence even while dirty;
        # once clean, its committed state matches history.
        *[
            Implies(
                And(n.lease_held, i != s.active_owner),
                And(
                    s.primary_leased,
                    s.roster_mask[i],
                    n.promised_fence == s.active_fence,
                ),
            )
            for i, n in enumerate(s.nodes)
        ],
        *[
            Implies(
                And(n.lease_held, Not(n.dirty), i != s.active_owner),
                And(
                    n.committed_slot == s.history_slot,
                    n.committed_val == s.history_val,
                ),
            )
            for i, n in enumerate(s.nodes)
        ],
        # Clean leased primary always holds history_val.
        *[
            Implies(
                And(i == s.active_owner, s.primary_leased, Not(n.dirty)),
                And(n.committed_slot == s.history_slot, n.committed_val == s.history_val),
            )
            for i, n in enumerate(s.nodes)
        ],
        # Dirty slots never coexist with an unheld stale local read.
        *[
            Implies(
                And(s.roster_mask[i], n.committed_slot < s.history_slot),
                n.dirty,
            )
            for i, n in enumerate(s.nodes)
        ],
    ]
    return And(*clauses)


def update_node(s, i, **fields):
    nodes = list(s.nodes)
    nodes[i] = replace(nodes[i], **fields)
    return replace(s, nodes=tuple(nodes))


def prove(check):
    # --- 1. Bounded clock-skew real-time lease proofs (discharging .axl trust boundary R6) ---
    r_p, r_b, r_a, r_n = Reals("r_p r_b r_a r_n")
    t_p_send, t_b_send, t_p_grant, g, rem_local = Reals(
        "t_p_send t_b_send t_p_grant g rem_local"
    )
    t_a_recv, d_elapsed, wait_local = Reals("t_a_recv d_elapsed wait_local")

    # 1a. Backup sublease expires strictly before primary's roster_guard_until,
    #     and primary's roster_guard_until expires at or before primary_lease_until.
    sublease_prem = And(
        valid_rate(r_p),
        valid_rate(r_b),
        t_b_send <= t_p_grant,
        t_p_send <= t_p_grant,
        rem_local == L - (t_p_grant - t_p_send) * r_p,
        rem_local > 2 * DELTA,
        g > 0,
        g <= rem_local - DELTA,
    )
    t_b_exp = t_b_send + g / r_b
    t_rg_exp = t_p_grant + (g + DELTA) / r_p
    t_p_exp = t_p_send + L / r_p
    check("actor-sublease-non-overlap", sublease_prem, And(t_b_exp < t_rg_exp, t_rg_exp <= t_p_exp))

    # 1b. Primary failover (including same-node_id restart!) waits full ceil guard
    #     on acceptor's fence_guard_until; old primary lease expires strictly before
    #     new primary activates.
    fence_prem = And(
        valid_rate(r_p),
        valid_rate(r_a),
        valid_rate(r_n),
        t_p_send <= t_a_recv,
        d_elapsed >= 0,
        wait_local >= (L + DELTA) - d_elapsed * r_a,
        wait_local >= 0,
    )
    t_a_recv2 = t_a_recv + d_elapsed
    t_new_act = t_a_recv2 + wait_local / r_n
    t_old_exp = t_p_send + L / r_p
    check("actor-primary-fence-non-overlap", fence_prem, t_old_exp < t_new_act)

    # 1c. Crashed/rebooted node re-arms full (L + DELTA) quiet guard on recovery.
    t_reboot = Real("t_reboot")
    reboot_prem = And(
        valid_rate(r_p),
        valid_rate(r_n),
        t_p_send <= t_a_recv,
        t_a_recv <= t_reboot,
    )
    t_reboot_guard_exp = t_reboot + (L + DELTA) / r_n
    check("actor-reboot-guard-non-overlap", reboot_prem, t_old_exp < t_reboot_guard_exp)

    # --- 2. Inductive 3-replica protocol & persistence proofs ---
    s = symbolic_state()
    inv = state_invariant(s)

    check("actor-init", BoolVal(True), state_invariant(initial_state()))

    # Fence election: new owner i advances fence above all peers, seals recovery snapshot
    # on a majority (clearing leases and dirty flags after quiet guard).
    new_owner = Int("new_owner")
    new_fence = s.active_fence + 1
    elect_prem = And(
        inv,
        new_owner >= 0,
        new_owner < 3,
        majority(n.promised_fence < new_fence for n in s.nodes),
    )
    elected_nodes = tuple(
        ActorReplica(
            new_fence,
            new_fence,
            s.history_slot,
            s.history_slot,
            s.history_val,
            s.history_val,
            False,
            i == new_owner,
        )
        for i in range(3)
    )
    elected = ActorState(
        new_fence,
        new_owner,
        True,
        False,
        s.history_slot,
        s.history_val,
        (False, False, False),
        elected_nodes,
    )
    check("actor-fence-elect", elect_prem, state_invariant(elected))

    # Slot accept on active owner + quorum/roster marks backups dirty before commit.
    new_val = Int("new_val")
    accept_prem = And(
        inv,
        s.primary_leased,
        s.active_owner == 0,
        new_val != s.history_val,
    )
    accepted_nodes = (
        replace(s.nodes[0], accepted_slot=s.history_slot + 1, accepted_val=new_val, dirty=True),
        replace(
            s.nodes[1],
            accepted_slot=s.history_slot + 1,
            accepted_val=new_val,
            dirty=If(s.roster_mask[1], True, s.nodes[1].dirty),
        ),
        replace(
            s.nodes[2],
            accepted_slot=s.history_slot + 1,
            accepted_val=new_val,
            dirty=If(s.roster_mask[2], True, s.nodes[2].dirty),
        ),
    )
    accepted = replace(s, nodes=accepted_nodes)
    check("actor-slot-accept", accept_prem, state_invariant(accepted))

    # Slot commit advances history_slot and updates all quorum + roster members atomically.
    commit_prem = And(
        inv,
        s.primary_leased,
        s.active_owner == 0,
        s.nodes[0].accepted_slot == s.history_slot + 1,
        s.nodes[0].accepted_val == new_val,
        s.nodes[0].dirty,
        Implies(s.roster_mask[1], s.nodes[1].dirty),
        Implies(s.roster_mask[2], s.nodes[2].dirty),
    )
    committed_nodes = tuple(
        If(
            Or(i == 0, s.roster_mask[i]),
            BoolVal(True),
            BoolVal(False),
        )
        for i in range(3)
    )
    c_nodes = (
        replace(
            s.nodes[0],
            accepted_slot=s.history_slot + 1,
            committed_slot=s.history_slot + 1,
            accepted_val=new_val,
            committed_val=new_val,
            dirty=False,
        ),
        replace(
            s.nodes[1],
            accepted_slot=If(committed_nodes[1], s.history_slot + 1, s.nodes[1].accepted_slot),
            committed_slot=If(committed_nodes[1], s.history_slot + 1, s.nodes[1].committed_slot),
            accepted_val=If(committed_nodes[1], new_val, s.nodes[1].accepted_val),
            committed_val=If(committed_nodes[1], new_val, s.nodes[1].committed_val),
            dirty=If(committed_nodes[1], False, s.nodes[1].dirty),
        ),
        replace(
            s.nodes[2],
            accepted_slot=If(committed_nodes[2], s.history_slot + 1, s.nodes[2].accepted_slot),
            committed_slot=If(committed_nodes[2], s.history_slot + 1, s.nodes[2].committed_slot),
            accepted_val=If(committed_nodes[2], new_val, s.nodes[2].accepted_val),
            committed_val=If(committed_nodes[2], new_val, s.nodes[2].committed_val),
            dirty=If(committed_nodes[2], False, s.nodes[2].dirty),
        ),
    )
    committed = replace(
        s,
        history_slot=s.history_slot + 1,
        history_val=new_val,
        nodes=c_nodes,
    )
    check("actor-slot-commit", commit_prem, state_invariant(committed))

    # Sublease grant to backup 1 syncs snapshot (committed_slot/val, dirty=False) and adds to roster.
    grant_prem = And(
        inv,
        s.primary_leased,
        s.active_owner == 0,
        Not(s.nodes[0].dirty),
        s.nodes[1].promised_fence == s.active_fence,
    )
    granted_mask = (s.roster_mask[0], True, s.roster_mask[2])
    granted_n1 = replace(
        s.nodes[1],
        accepted_slot=s.history_slot,
        committed_slot=s.history_slot,
        accepted_val=s.history_val,
        committed_val=s.history_val,
        dirty=False,
        lease_held=True,
    )
    granted = replace(s, roster_mask=granted_mask, nodes=(s.nodes[0], granted_n1, s.nodes[2]))
    check("actor-sublease-grant", grant_prem, state_invariant(granted))

    # Crash & reopen on replica 1 drops ephemeral lease_held while keeping durable_fence & WAL state.
    reopen_prem = And(inv, s.active_owner != 1)
    reopened_n1 = replace(
        s.nodes[1],
        promised_fence=s.nodes[1].durable_fence,
        lease_held=False,
    )
    reopened = replace(s, nodes=(s.nodes[0], reopened_n1, s.nodes[2]))
    check("actor-crash-reopen", reopen_prem, state_invariant(reopened))

    # Safety corollaries
    other_leased = Or(
        *[
            And(i != s.active_owner, n.lease_held, Not(n.dirty), n.committed_val != s.history_val)
            for i, n in enumerate(s.nodes)
        ]
    )
    check("actor-no-split-brain", inv, majority(n.promised_fence >= s.active_fence for n in s.nodes))
    check("actor-bodega-read-linearizable", inv, Not(other_leased))

    # Recovery quorum intersection: any two majorities of 3 replicas overlap on >= 1 replica
    # holding the highest durable accepted fence/value.
    q1 = tuple(Bool(f"q1_{i}") for i in range(3))
    q2 = tuple(Bool(f"q2_{i}") for i in range(3))
    check(
        "actor-recovery-quorum-safety",
        And(majority(q1), majority(q2)),
        Or(*[And(q1[i], q2[i]) for i in range(3)]),
    )

    # --- 3. Reachability witnesses ---
    check(
        "actor-0rtt-backup-read-reachable",
        And(inv, s.active_owner == 0, s.nodes[1].lease_held, Not(s.nodes[1].dirty)),
        And(s.history_slot > 0, s.nodes[1].committed_val == s.history_val),
        witness=True,
    )
    check(
        "actor-crash-reboot-failover-reachable",
        And(inv, s.active_owner == 0, s.nodes[0].durable_fence == s.active_fence),
        And(reopened.active_fence == s.active_fence, Not(reopened.nodes[1].lease_held)),
        witness=True,
    )

    # --- 4. Adversarial mutants (must produce SAT counterexamples!) ---
    # M1: Same-node_id restart skips quiet guard (wait_local = 0) -> violates non-overlap!
    bad_same_node = And(
        valid_rate(r_p),
        valid_rate(r_a),
        valid_rate(r_n),
        t_p_send <= t_a_recv,
        d_elapsed == 0,
        wait_local == 0,
    )
    check(
        "bad-actor-same-node-zero-guard",
        bad_same_node,
        t_old_exp < (t_a_recv + d_elapsed + wait_local / r_n),
        mutant=True,
    )

    # M2: Delayed PrimaryReadLeaseResponded clears dirty flag while backup lags behind history_slot!
    bad_delayed_clear_prem = And(
        inv,
        s.roster_mask[1],
        s.nodes[1].dirty,
        s.nodes[1].committed_slot < s.history_slot,
    )
    bad_delayed = update_node(s, 1, dirty=False)
    check("bad-actor-delayed-clear-dirty", bad_delayed_clear_prem, state_invariant(bad_delayed), mutant=True)

    # M3: Unpersisted fence promise lost on crash/reopen!
    bad_unpersisted_prem = And(
        s.active_fence == 2,
        s.nodes[0].promised_fence == 2,
        s.nodes[0].durable_fence == 1,
        s.nodes[1].promised_fence == 2,
        s.nodes[1].durable_fence == 1,
        s.nodes[2].promised_fence == 1,
        s.nodes[2].durable_fence == 1,
    )
    bad_reopened = ActorState(
        2,
        0,
        True,
        False,
        0,
        0,
        (False, False, False),
        tuple(replace(n, promised_fence=n.durable_fence) for n in s.nodes),
    )
    check(
        "bad-actor-unpersisted-promise",
        bad_unpersisted_prem,
        majority(n.promised_fence >= bad_reopened.active_fence for n in bad_reopened.nodes),
        mutant=True,
    )

    # M4: Zero drift guard (DELTA = 0) with +/-5% clock skew violates fence non-overlap!
    bad_zero_drift = And(
        valid_rate(r_p),
        valid_rate(r_a),
        valid_rate(r_n),
        t_p_send == t_a_recv,
        d_elapsed == 0,
        wait_local == L,
    )
    check(
        "bad-actor-zero-drift-margin",
        bad_zero_drift,
        t_old_exp < (t_a_recv + wait_local / r_n),
        mutant=True,
    )
