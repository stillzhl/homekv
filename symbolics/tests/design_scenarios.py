"""Replay native Common Lisp / static Canonical v1 EDN design fixtures. Emit one checked JSON index per run."""

import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess
import sys


SYMBOLICS = Path(__file__).resolve().parents[1]
DSL = SYMBOLICS / "dsl"
MODE = "offline-meta-harness"
CASES = {"allow": (0, "satisfied"), "deny": (2, "violated"), "defer": (3, "unknown")}

FAMILIES = {
    "axiom_migration": (
        "0022",
        {
            "allow": "homekv-spec-0021-verified-target-allow",
            "deny": "homekv-spec-0021-adversarial-deny",
            "defer": "homekv-spec-0021-bootstrap-defer",
        },
        """
        no-pin-loader-gap no-model-migration-gap no-formal-proof-law-gap
        no-visual-contract-gap no-probe-binding-gap no-gate-review-gap
        no-freshness-negative-gap no-protected-boundary-breach
        no-base-controller-regression no-self-review
        no-missing-pin-loader-coverage no-missing-models-formal-coverage
        no-missing-visual-contract-coverage no-missing-gate-ci-coverage
        no-missing-boundaries-compat-coverage no-missing-review-coverage
        """,
        [
            "hkv21/boundaries-compat-and-review-audit",
            "hkv21/gate-ci-and-review-html-audit",
            "hkv21/models-and-formal-audit",
            "hkv21/pin-and-loader-audit",
            "hkv21/visual-fault-contract-audit",
        ],
        b"(defun defhomekv-spec0021-harness ",
        b"\n(defhomekv-spec0021-harness ",
    ),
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


def check_case(binary, lisp_path, edn_path, family, case, index):
    code, truth = CASES[case]
    _, project_ids, inv_text, expected_domains, helper_start, call_marker = FAMILIES[family]
    project = project_ids[case]

    source = lisp_path.read_bytes()
    start = source.index(helper_start)
    call = source.index(call_marker, start) + 1
    helper = source[start:call]
    require(index.setdefault("_helper", helper) == helper,
            "shared Common Lisp helper differs across scenarios")

    require(invoke(binary, edn_path, "validate")["valid?"] is True, "invalid static EDN harness")
    report = invoke(binary, edn_path, "evaluate", expected=code)
    require(report["project/id"] == project and report["mode"] == MODE
            and report["verdict"] == report["result"] == case,
            f"expected {project} {case}")

    invariants = [row["invariant/id"] for row in report["invariants"]]
    require(sorted(invariants) == sorted(inv_text.split()),
            f"unexpected invariant inventory {invariants}")
    require(all(row["invariant/severity"] == "deny" and row["invariant/truth"] == truth
                for row in report["invariants"]),
            f"expected all invariants {truth}")
    findings = [row["source"] for row in report["counterexamples"]]
    require(sorted(findings) == (sorted(invariants) if case == "deny" else []),
            f"unexpected counterexamples {findings}")

    claims = report["quarantined-claims"]
    require(len(claims) == 1, f"expected 1 quarantined claim, got {len(claims)}")
    require(sorted(report["missing-observations"]) ==
            (sorted(expected_domains) if case == "defer" else []),
            "wrong missing observation domains")

    index["invariants"] = invariants
    index["tasks"] = [row["task/id"] for row in report["tasks"]]
    index["required_observations"] = list(expected_domains)

    if case == "defer":
        plan = invoke(binary, edn_path, "next")
        index["ready_tasks"] = [row["task"] for row in plan["eligible"]]
        require(index["ready_tasks"] == ["T2-pin-loader-models-and-formal"],
                f"unexpected initial tasks {index['ready_tasks']}")
    elif case == "deny":
        query = invoke(binary, edn_path, "query", "--goal", "[:pin-loader-gap ?pid ?why]")
        require(query["query/truth"] == "satisfied" and len(query["query/matches"]) >= 1,
                "expected concrete proof tree for [:pin-loader-gap ?pid ?why]")

    index["cases"][case] = {
        "path": f"symbolics/dsl/{edn_path.name}",
        "source": f"symbolics/dsl/{lisp_path.name}",
        "line": source[:call].count(b"\n") + 1,
        "verdict": report["verdict"],
        "exit": code,
        "decision_id": report["decision/id"],
        "counterexamples": findings,
        "quarantined_claims": len(claims),
    }


def main(binary):
    legacy_axl = sorted(str(p.relative_to(SYMBOLICS)) for p in SYMBOLICS.rglob("*.axl"))
    require(not legacy_axl, f"legacy .axl files must be retired: {legacy_axl}")

    expected_edn = {f"{family}_{case}.edn" for family in FAMILIES for case in CASES}
    expected_lisp = {f"{family}_{case}.lisp" for family in FAMILIES for case in CASES}
    actual_edn = {path.name for path in DSL.glob("*.edn")}
    actual_lisp = {path.name for path in DSL.glob("*.lisp")}
    require(actual_edn == expected_edn, f"missing or unregistered EDN scenarios {sorted(actual_edn ^ expected_edn)}")
    require(actual_lisp == expected_lisp, f"missing or unregistered Lisp scenarios {sorted(actual_lisp ^ expected_lisp)}")

    families = {}
    for family, (spec, _, _, _, _, _) in FAMILIES.items():
        index = {"spec": spec, "cases": {}}
        for case in CASES:
            lisp_path = DSL / f"{family}_{case}.lisp"
            edn_path = DSL / f"{family}_{case}.edn"
            try:
                check_case(binary, lisp_path, edn_path, family, case, index)
            except (ValueError, OSError, IndexError, TypeError, KeyError, subprocess.TimeoutExpired) as exc:
                raise ValueError(f"{edn_path.name} failed. {exc}") from exc
        del index["_helper"]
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
