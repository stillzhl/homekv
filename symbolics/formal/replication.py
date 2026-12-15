"""Inductive safety of a fixed three-voter shard. See README for the abstraction."""
from dataclasses import dataclass, replace

from z3 import And, Bool, BoolVal, If, Implies, Int, Ints, IntVal, Not, Or, Sum, substitute

# Arbitrary positive log position. Values are opaque identities of the complete
# deterministic state at this position, including membership and command.
K, VALUE, POS = Ints("slot image position")
LINKS = tuple(Bool(f"reachable_{i}") for i in range(3))


@dataclass(frozen=True)
class Replica:
    ballot: object     # last durable log ID, not current election term
    end: object
    entry: object      # durable entry projected at K
    applied: object
    view: object       # applied prefix projected at K
    snap: object
    saved: object      # durable snapshot prefix projected at K


@dataclass(frozen=True)
class State:
    epoch: object      # totally ordered OpenRaft leader ballot
    term: object       # ballot of last committed entry
    commit: object
    history: object    # ghost committed projection at K
    barrier: object    # one distinguished in-flight GET, -1 means idle
    observed: object   # greatest version returned to any completed client
    floor: object      # observed at GET invocation, -1 if idle
    nodes: tuple       # slot 0 is current leader, roles permute on election


def symbolic():
    nodes = tuple(Replica(*(Int(f"{key}_{i}") for key in Replica.__annotations__))
                  for i in range(3))
    return State(*Ints("epoch committed_ballot commit history barrier observed floor"), nodes)


def initial():
    return State(1, 0, 0, 0, -1, 0, -1, (Replica(0, 0, 0, 0, 0, 0, 0),) * 3)


def majority(xs):
    return Sum([If(x, 1, 0) for x in xs]) >= 2


def at_least(b, n, other_b, other_n):
    return Or(b > other_b, And(b == other_b, n >= other_n))


def fresh(s, r):
    return at_least(r.ballot, r.end, s.term, s.commit)


def durable(s, through):
    return majority(And(r.end >= through, Implies(K <= through, r.entry == s.history))
                    for r in s.nodes)


def invariant(s):
    l = s.nodes[0]
    clauses = [s.epoch > 0, s.term >= 0, s.term <= s.epoch, s.commit >= 0,
               (s.term == 0) == (s.commit == 0),
               s.barrier >= -1, s.barrier <= s.commit, s.observed >= 0,
               s.observed <= s.commit, s.floor >= -1, s.floor <= s.observed,
               Implies(s.barrier >= 0, And(s.floor >= 0, s.floor <= s.barrier)),
               fresh(s, l), majority(fresh(s, r) for r in s.nodes)]
    for r in s.nodes:
        clauses.extend([
            r.ballot >= 0, r.ballot <= s.epoch, (r.end == 0) == (r.ballot == 0),
            r.snap >= 0, r.snap <= r.applied, r.applied <= r.end, r.applied <= s.commit,
            Implies(K <= r.snap, r.saved == s.history),
            Implies(K <= r.applied, And(r.view == s.history, r.entry == s.history)),
            # A sufficiently new log includes the entire committed prefix.
            Implies(fresh(s, r), And(r.end >= s.commit,
                                     Implies(K <= s.commit, r.entry == s.history))),
            # Current-ballot tails come from a single append-only leader.
            Implies(r.ballot == s.epoch,
                    And(l.ballot == s.epoch, r.end <= l.end,
                        Implies(K <= r.end, r.entry == l.entry))),
        ])
    return And(*clauses)


def update(s, i, **fields):
    nodes = list(s.nodes)
    nodes[i] = replace(nodes[i], **fields)
    return replace(s, nodes=tuple(nodes))


def electorate(s, i):
    candidate = s.nodes[i]
    return majority(And(link, at_least(candidate.ballot, candidate.end, voter.ballot, voter.end))
                    for link, voter in zip(LINKS, s.nodes))


def elect(s, i):
    nodes = list(s.nodes)
    nodes[0], nodes[i] = nodes[i], nodes[0]
    return replace(s, epoch=s.epoch + 1, nodes=tuple(nodes), barrier=-1, floor=-1)


def commit(s):
    l = s.nodes[0]
    return replace(s, term=l.ballot, commit=l.end, history=l.entry)


def transitions(s, pos=POS):
    l = s.nodes[0]
    # Appending speculatively needs no quorum. Issuance of successful
    # responses is a separate operation. A failed flush is a stutter.
    yield "append", LINKS[0], update(s, 0, end=l.end + 1, ballot=s.epoch,
                                      entry=If(K == l.end + 1, VALUE, l.entry))
    copies = majority(And(r.ballot == s.epoch, r.end == l.end) for r in s.nodes)
    yield "commit", And(l.ballot == s.epoch, l.end > s.commit, copies), commit(s)
    yield "write-return", And(pos > 0, pos <= l.applied), replace(
        s, observed=If(pos > s.observed, pos, s.observed))
    yield "invoke", s.floor == -1, replace(s, floor=s.observed)
    yield "read-index", And(s.floor >= 0, s.barrier == -1, s.term == s.epoch, LINKS[0],
                            majority(LINKS)), replace(s, barrier=s.commit)
    yield "read-return", And(s.barrier >= 0, l.applied >= s.barrier), replace(
        s, barrier=-1, floor=-1, observed=If(l.applied > s.observed, l.applied, s.observed))
    for i, r in enumerate(s.nodes):
        if i:
            # Atomic durable prefix transfer. A shorter/partial transfer has
            # no effect here until it establishes the matching tail.
            yield f"replicate-{i}", And(LINKS[0], LINKS[i]), update(
                s, i, ballot=l.ballot, end=l.end, entry=l.entry)
        yield f"elect-{i}", And(LINKS[i], electorate(s, i)), elect(s, i)
        advance = And(fresh(s, r), r.applied <= pos, pos <= s.commit)
        yield f"apply-{i}", advance, update(s, i, applied=pos, view=r.entry)
        yield f"snapshot-{i}", True, update(s, i, snap=r.applied, saved=r.view)
        # A validated image from a matching committed prefix. Catch-up of
        # the corresponding durable log is represented by replicate first.
        yield f"install-{i}", advance, update(s, i, snap=pos, saved=s.history,
                                               applied=pos, view=s.history)
        recovered = update(s, i, applied=r.snap, view=r.saved)
        yield f"reopen-{i}", True, replace(recovered, barrier=-1, floor=-1) if i == 0 else recovered


def properties(s):
    l = s.nodes[0]
    yield "committed-quorum", True, durable(s, s.commit)
    yield "leader-completeness", K <= s.commit, And(l.end >= K, l.entry == s.history)
    yield "write-reply", K <= l.applied, And(K <= s.commit, durable(s, K), l.view == s.history)
    # The linearization point can be the barrier or a later commit, even
    # when a concurrent write has already advanced the commit watermark.
    yield "get-reply", And(s.barrier >= 0, l.applied >= s.barrier, K == l.applied), And(
        s.floor <= K, K <= s.commit, l.view == s.history)
    yield "no-minority-barrier", And(LINKS[0], majority(LINKS)), Or(LINKS[1], LINKS[2])
    for i, r in enumerate(s.nodes):
        yield f"quorum-intersection-{i}", And(electorate(s, i), LINKS[i]), And(
            r.end >= s.commit, Implies(K <= s.commit, r.entry == s.history))
        yield f"restart-prefix-{i}", K <= r.snap, And(K <= s.commit, r.saved == s.history)
        for j in range(i):
            peer = s.nodes[j]
            yield f"apply-agreement-{j}-{i}", And(K <= r.applied, K <= peer.applied), r.view == peer.view


def progress():
    # A concrete trace rules out a vacuous proof in which no request can finish.
    s = initial()
    guards = [K == 1, VALUE == 42, *LINKS]
    for name in ("append", "replicate-1", "commit", "apply-0", "write-return", "invoke", "read-index",
                 "read-return", "snapshot-0", "reopen-0", "elect-1",
                 "append", "replicate-2", "commit", "apply-0", "invoke", "read-index", "read-return"):
        guard, s = {n: (g, after) for n, g, after in transitions(s, s.commit)}[name]
        guards += [guard, invariant(s)]
    guards += [s.commit == 2, s.observed == 2, s.nodes[0].view == 42]
    return guards


def timed_out(reelect):
    """One isolated, locally appended command with two possible recoveries."""
    s = initial()
    constraints = [K == 1]

    def step(name, links, image):
        nonlocal s
        guard, after = {n: (g, target) for n, g, target in transitions(s)}[name]
        args = [(b, BoolVal(v)) for b, v in zip(LINKS, links)] + [(VALUE, IntVal(image))]
        # Freeze each step's inputs before taking another step. Only append
        # introduces a value into state. Connectivity occurs only in guards.
        if name == "append":
            after = update(after, 0, entry=substitute(after.nodes[0].entry, *args))
        constraints.extend([substitute(And(guard), *args), invariant(after)])
        s = after

    step("append", (True, False, False), 7)
    commit_guard = next(g for n, g, _ in transitions(s) if n == "commit")
    constraints.extend([Not(commit_guard), s.commit == 0, s.observed == 0])
    if reelect:
        step("elect-1", (False, True, True), 0)
        step("append", (True, False, True), 9)
        step("replicate-2", (True, False, True), 0)
    else:
        step("replicate-1", (True, True, True), 0)
    step("commit", (True, True, True), 0)
    return And(*constraints, s.commit == 1, s.history == (9 if reelect else 7))


def prove(check):
    s = symbolic()
    pre = And(K > 0, invariant(s))
    check("init", K > 0, invariant(initial()))
    for name, guard, after in transitions(s):
        # Prove response safety under the ACTUAL transition guard.
        reply = True
        if name == "read-return":
            reply = And(s.barrier >= 0, s.nodes[0].applied >= s.barrier,
                        s.nodes[0].applied >= s.floor)
        if name == "write-return":
            reply = And(POS <= s.nodes[0].applied, durable(s, POS))
        if name == "read-index":
            reply = And(majority(LINKS), LINKS[0], after.barrier == s.commit)
        check(name, And(pre, guard), And(invariant(after), reply,
              after.commit >= s.commit, after.observed >= s.observed,
              Implies(K <= s.commit, after.history == s.history),
              Implies(s.barrier >= 0, Or(after.barrier == -1, after.barrier == s.barrier))))
    for name, guard, claim in properties(s):
        check(name, And(pre, guard), claim)
    check("reachable", True, And(*progress()), witness=True)
    check("timeout-then-commit", True, timed_out(False), witness=True)
    check("timeout-then-replace", True, timed_out(True), witness=True)
    # Each broken rule must have a counterexample. They exercise the same
    # predicates as the positive proofs, on unrestricted symbolic prestates.
    l = s.nodes[0]
    check("bad-election", pre, invariant(elect(s, 1)), mutant=True)
    check("bad-commit", And(pre, l.ballot == s.epoch, l.end > s.commit),
          invariant(commit(s)), mutant=True)
    check("bad-read", And(pre, s.barrier > 0), l.applied >= s.barrier, mutant=True)
    check("bad-ack", And(pre, K <= s.commit), K <= l.applied, mutant=True)
    check("bad-restart", And(pre, K <= s.commit),
          durable(update(s, 0, end=0, ballot=0, entry=0), s.commit), mutant=True)
