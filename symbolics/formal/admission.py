"""Equivalence of syn-extracted rejection predicates with the install contract."""
import hashlib
import json
from pathlib import Path

from z3 import And, Bools, If, Implies, Ints, Not, Or

# Normalized Rust method with each of the four predicates replaced by __guard.
# Fail closed if bindings, lock placement, early returns or mutation order change.
FRAME = "a2863fed060cba7a40238740ebba704275778439e619ddb907b0c49e33dbb2ba"
RADIX = 1 << 64


def translate(tree, leaves):
    if isinstance(tree, str):
        return leaves[tree]
    op, x, y = tree
    a, b = translate(x, leaves), translate(y, leaves)
    return {"&&": And, "||": Or, "<": lambda x, y: x < y, ">": lambda x, y: x > y,
            "<=": lambda x, y: x <= y, ">=": lambda x, y: x >= y,
            "==": lambda x, y: x == y, "!=": lambda x, y: x != y}[op](a, b)


def prove(check, path):
    guards, frame = Path(path).read_bytes().split(b"\n", 1)
    if hashlib.sha256(frame).hexdigest() != FRAME:
        raise RuntimeError("install_snapshot control flow changed. Review the translation.")
    n, limit, t, node, i, old_t, old_node, old_i = Ints("size limit t node i t0 node0 i0")
    m, mm, om, data, old_data, meta_id = Ints("membership metadata prior payload old_payload meta_id")
    live, incoming = Bools("has_current has_incoming")
    bounds = And(*(And(v >= 0, v < RADIX) for v in (n, limit, t, node, i, old_t, old_node, old_i)))
    # Derived Ord in OpenRaft 0.9.25 compares (term, node_id, index).
    new_id = (t * RADIX + node) * RADIX + i
    old_id = (old_t * RADIX + old_node) * RADIX + old_i
    nullable = If(incoming, new_id, -1)
    leaves = {
        "bytes . len ()": n, "self . snapshot_receive_limit_bytes": limit,
        "image . last_applied": nullable, "meta . last_log_id": meta_id,
        "image . membership": m, "meta . last_membership": mm, "state . membership": om,
        "incoming . index": i, "current . index": old_i, "incoming": new_id, "current": old_id,
        "image . data": data, "state . data": old_data,
    }
    oversized, mismatch, regress, conflict = [translate(g, leaves) for g in json.loads(guards)]
    # Condition on successful decode and persistence. The pinned Rust frame
    # contains both Option branches and the early returns for all four guards.
    accept = And(Not(oversized), Not(mismatch),
                 Implies(live, And(incoming, Not(regress), Not(conflict))))
    # Independent lexicographic specification. Only a strictly newer index
    # or an exact retry is admissible when state already exists.
    metadata = And(nullable == meta_id, m == mm)
    newer = And(i > old_i, Or(t > old_t, And(t == old_t, node >= old_node)))
    retry = And(i == old_i, t == old_t, node == old_node, m == om, data == old_data)
    ideal = And(n <= limit, metadata, Implies(live, And(incoming, Or(newer, retry))))
    check("rust-install-equivalence", bounds, accept == ideal)
    check("rust-install-retry", And(bounds, live, incoming, retry, n == limit, metadata), accept)
    check("bad-term-only", And(bounds, live, incoming, metadata, n <= limit,
                               new_id > old_id, i < old_i), ideal, mutant=True)
