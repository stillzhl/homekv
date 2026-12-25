"""Fail closed on counterexamples, solver unknown, dead guards and broken controls."""
import json
import sys

from z3 import And, Not, Solver, get_version_string, sat, unsat
import replication
import admission
import actor_leases


def query(name, formula, expected):
    solver = Solver()
    solver.set(timeout=20_000)
    solver.add(formula)
    status = solver.check()
    if status != expected:
        detail = solver.model() if status == sat else solver.reason_unknown()
        raise RuntimeError(f"{name}: expected {expected}, got {status}\n{detail}")


def check(name, premise, conclusion, *, mutant=False, witness=False):
    if name in passed:
        raise RuntimeError(f"duplicate theorem {name}")
    if witness:
        query(name, And(premise, conclusion), sat)
    else:
        query(name + "/enabled", premise, sat)
        query(name, And(premise, Not(conclusion)), sat if mutant else unsat)
    passed[name] = "witness" if witness else "mutant" if mutant else "proof"


if __name__ == "__main__":
    if get_version_string() != "4.13.3":
        raise RuntimeError("install the pinned Z3 wheel")
    passed = {}
    replication.prove(check)
    admission.prove(check, sys.argv[1])
    actor_leases.prove(check)
    print("{" + " ".join(f"{json.dumps(key)} :{kind}" for key, kind in passed.items()) + "}")
