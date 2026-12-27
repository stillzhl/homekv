"""Replay standalone HomeKV design fixtures. Emit one checked JSON index per run."""

import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess
import sys


AXL = Path(__file__).resolve().parents[1] / "axl"
MODE = "offline-meta-harness"
CASES = {"allow": (0, "satisfied"), "deny": (2, "violated"), "defer": (3, "unknown")}

# Retain each named finding, even if a shared edit drops it from all three files.
FAMILIES = {
    "actor_persistence": ("0010", """
        lease-drift-chain-safe no-split-brain-primary no-stale-bodega-read
        durable-before-promise wal-append-fenced snapshot-tail-recovery-exact
        corrupt-frame-fail-closed tellus-lifecycle-sound shard-boot-and-isolation-safe
        fault-matrix-observed domain-bindings-complete scenario-coverage-complete"""),
    "formal_migration": ("Wave 4B", """
        no-unpinned-or-inconclusive-formal-run no-unverified-ast-frame
        no-legacy-solver-or-duplicate-relation no-ci-controller-regression
        no-missing-migration-evidence"""),
    "vopr_simulation": ("0011", """
        seed-replay-deterministic per-tick-linearizable-and-dedup-safe
        bodega-skew-and-guard-safe raft-quorum-and-read-index-safe
        storage-corruption-quarantined core-quorum-liveness-converged
        non-vacuous-faults-and-mutations"""),
    "v040_release": ("0012", """
        server-hardening-safe observability-bounded hkvctl-v2-safe release-artifacts-valid"""),
    "consensus_v1": ("0013", """
        raft-wire-rpc-safe actor-joint-reconfig-safe formal-z3-extension-valid
        protected-boundary-untouched"""),
    "tls_auth": ("0014", """
        tls-transport-safe session-auth-rbac-safe raft-peer-tls-safe boundary-and-axiom-valid"""),
    "gateway_admin": ("0015", """
        v1-api-and-dp-safe engine-perf-safe resp-gateway-safe actor-fastpath-and-wal-safe
        boundary-and-axiom-valid"""),
    "v100_release": ("0016", """
        single-node-bench-safe cluster-bench-safe opt-and-docs-valid release-cut-valid
        boundary-and-axiom-valid"""),
    "tunable_consistency": ("0017", """
        cli-and-admin-valid repl-and-fastpath-valid eventual-bench-safe tc-docs-valid
        tc-boundary-valid"""),
    "actor_write_amp": ("0018", """
        ephemeral-store-bounded slot-ref-commit-minimal-and-safe replica-memory-single-copy-slim
        shared-wal-r3-sound per-stream-and-boundary-compat"""),
    "range_scan_index": ("0019", """
        ordered-index-batch-atomic scan-entries-live-and-ordered actor-and-raft-scan-linearizable
        scan-wire-and-rbac-bounded memory-accounting-exact repo-compat-boundary"""),
    "tiered_sst_kvs": ("0020", """
        kv-sep-and-compaction-sound sst-blob-integrity-fail-closed cold-eviction-hydration-exact
        benchmarks-non-auth-and-rss-bounded repo-compat-boundary"""),
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def invoke(binary, path, action, *args, expected=0):
    result = subprocess.run([binary, action, "--input", path, "--format", "json", *args],
                            capture_output=True, text=True, timeout=60)
    if result.returncode != expected:
        raise ValueError(f"{action} exited {result.returncode}, expected {expected}. "
                         f"{result.stderr[:300]} {result.stdout[:500]}")
    return json.loads(result.stdout)


def check_actor_recovery(binary, path):
    """A different violation of domain-bindings-complete cannot replace this witness."""
    goal = '[:domain-gap "rec-dangling"]'
    query = invoke(binary, path, "query", "--goal", goal)
    proof = query["query/matches"][0]["proof"]
    expected, missing = proof["proof/children"]
    require(query["query/truth"] == "satisfied" and proof["proof/rule"] == "rec-dangling"
            and expected["proof/rule"] == "d-expected-recovery"
            and expected["proof/children"][0]["proof/goal"] == ["expected-recovery", "rec-dangling"]
            and missing["proof/goal"][0] == "not"
            and missing["proof/goal"][1][:2] == ["wal-recovery", "rec-dangling"],
            "expected a scheduled recovery with no matching WAL record")


def check_case(binary, path, family, case, index):
    code, truth = CASES[case]
    require(invoke(binary, path, "validate")["valid?"] is True, "invalid harness")
    report = invoke(binary, path, "evaluate", expected=code)
    project = "homekv-" + path.stem.replace("_", "-")
    require(report["project/id"] == project and report["mode"] == MODE
            and report["verdict"] == report["result"] == case, f"expected {project} {case}")

    # Compare the expanded contract too. A different configuration can silently
    # change thresholds in a byte-identical macro. Only events and project IDs vary.
    harness = invoke(binary, path, "macroexpand")[-1]
    require(harness[:2] == ["defharness", project], "unexpected harness expansion")
    contract = dict(zip(harness[2::2], harness[3::2]))
    events = contract.pop("events")
    source = path.read_bytes()
    start = source.index(b"(defmacro ")
    end = source.index(b":events ~events)))", start) + len(b":events ~events)))")
    call = source.index(b"\n(def", end) + 1
    # The range and SST probes also compare the leading file comments.
    macro = source[:call] if family in ("range_scan_index", "tiered_sst_kvs") else source[start:end]
    require(index.setdefault("_macro", macro) == macro, "macro differs across scenarios")
    require(index.setdefault("_contract", contract) == contract, "expanded contract differs")

    invariants = [row["invariant/id"] for row in report["invariants"]]
    require(sorted(invariants) == sorted(FAMILIES[family][1].split()),
            f"unexpected invariant inventory {invariants}")
    require(all(row["invariant/severity"] == "deny" and row["invariant/truth"] == truth
                for row in report["invariants"]), f"expected all invariants {truth}")
    findings = [row["source"] for row in report["counterexamples"]]
    require(sorted(findings) == (sorted(invariants) if case == "deny" else []),
            f"unexpected counterexamples {findings}")
    index["invariants"] = invariants
    index["tasks"] = [row["task/id"] for row in report["tasks"]]
    index["required_observations"] = required = contract["required-observations"]
    claims = [event for event in events if event["type"] == "claim-asserted"]
    observations = [e["payload"] for e in events if e["type"] == "observation-recorded"]
    require(claims == report["quarantined-claims"], "unquarantined claim")
    require(required and sorted(report["missing-observations"]) ==
            (sorted(required) if case == "defer" else []), "wrong missing observation domains")
    if case == "defer":
        require(events == claims and len(claims) == 1, "expected one self-claim only")
        plan = invoke(binary, path, "next")
        index["ready_tasks"] = [row["task"] for row in plan["eligible"]]
        require(index["ready_tasks"], "no initial task")
    else:
        require(sorted(o["kind"] for o in observations) == sorted(required)
                and all(o["complete?"] is True for o in observations), "incomplete trace")
    if family == "actor_persistence" and case == "deny":
        check_actor_recovery(binary, path)

    # List supplied predicates separately from the conclusions in the decision.
    raw = Counter(fact[0] for obs in observations for fact in obs["facts"])
    index["cases"][case] = {
        "path": f"symbolics/axl/{path.name}", "line": source[:call].count(b"\n") + 1,
        "verdict": report["verdict"], "exit": code, "decision_id": report["decision/id"],
        "counterexamples": findings, "quarantined_claims": len(claims),
        "fixture_facts": dict(sorted(raw.items())),
    }


def main(binary):
    expected = {f"{family}_{case}.axl" for family in FAMILIES for case in CASES}
    actual = {path.name for path in AXL.glob("*.axl")}
    require(actual == expected, f"missing or unregistered scenarios {sorted(actual ^ expected)}")
    families = {}
    for family, (spec, _) in FAMILIES.items():
        index = {"spec": spec, "cases": {}}
        for case in CASES:
            path = AXL / f"{family}_{case}.axl"
            try:
                check_case(binary, path, family, case, index)
            except (ValueError, OSError, IndexError, TypeError, KeyError, subprocess.TimeoutExpired) as exc:
                raise ValueError(f"{path.name} failed. {exc}") from exc
        del index["_macro"], index["_contract"]
        families[family] = index
    counts = Counter(c["verdict"] for f in families.values() for c in f["cases"].values())
    totals = {"families": len(families), "scenarios": sum(counts.values()),
              "invariants": sum(len(f["invariants"]) for f in families.values()), **counts}
    print(json.dumps({"mode": MODE, "families": families, "totals": totals}, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("axiom", type=Path, help="Axiom executable")
    try:
        main(parser.parse_args().axiom.resolve())
    except ValueError as exc:
        sys.exit(f"Design scenarios failed. {exc}")
