"""Build a read-only architecture and evidence index from the controller's reports."""

import json
from pathlib import Path
import re
import sys


HERE = Path(__file__).resolve().parent


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def index(architecture, system, contracts):
    """Link to the selected source export. Changed evidence cannot grant an allow."""
    owners = {}
    operations = {}

    def assign(name, owner):
        if name in owners:
            raise ValueError(f"duplicate relation assignment {name}")
        owners[name] = owner

    for name in architecture["crosscutting"]:
        assign(name, {"component": "Cross-cutting checks"})
    for container in architecture["containers"]:
        for component in container["components"]:
            path = component["source"]
            owner = {"container": container["name"], "component": component["name"], "implementation": path}
            for name in component["relations"]:
                assign(name, owner)
            for op in component.get("operations", []):
                action, symbol = op["input"], op["symbol"]
                if action in operations:
                    raise ValueError(f"duplicate operation assignment {action}")
                location = None
                if Path(path).is_file():
                    lines = Path(path).read_text(encoding="utf-8").splitlines()
                    matches = [i for i, line in enumerate(lines, 1)
                               if re.search(r"\bfn\s+" + re.escape(symbol) + r"\s*\(", line)]
                    if len(matches) == 1:
                        location = f"{path}:L{matches[0]}"
                operations[action] = {
                    **owner, **op, "location": location,
                    "rules": [r for r in system["transitions"] if r[1] == action],
                    "traces": [r["id"] for r in system["requirements"]
                               if any(pair[0] == action for pair in r["trace"])],
                }
    if set(operations) != set(system["inputs"]):
        raise ValueError("operation assignments disagree with the declared inputs")
    if set(owners) != {r["name"] for r in contracts}:
        raise ValueError("relation assignments disagree with the controller registry")
    return owners, operations


def build(out):
    architecture = read(HERE / "architecture.json")
    inventory = read(out / "contracts.json")
    design = read(out / "design-scenarios.json")
    decision = read(out / "conditional-key-decision.json")
    obligation, = decision["obligations"]
    system = obligation["obligation/system"]
    report = obligation["obligation/report"]
    relations = inventory["relations"]
    owners, operations = index(architecture, system, relations)
    gate = read(out / "gate.json") if (out / "gate.json").exists() else None
    actual = {}
    if gate:
        if gate["conditional-key"] != decision["decision/id"]:
            raise ValueError("the system decision belongs to a different gate")
        rows = read(out / "relations.json")["checks"]
        actual = {r["model"]: r for r in rows}
        if len(actual) != len(rows) or set(actual) != {r["id"] for r in relations}:
            raise ValueError("relation report and registry disagree")
    for relation in relations:
        result = actual.get(relation["id"])
        if result and result["model-digest"] != relation["digest"]:
            raise ValueError(f"changed contract for {relation['name']}")
        relation.update(owners[relation["name"]], evidence=result)
    counts = {key: len(inventory["formal"][key]) for key in ("proofs", "witnesses", "mutants")}
    counts.update(models=len(relations), rules=sum(len(r["rules"]) for r in relations),
                  rows=sum(r["expected"] for r in relations))
    review = {"advisory": True, "gate": gate, "architecture": architecture, "operations": operations,
              "contracts": inventory, "counts": counts, "design": design, "conditional_key": decision}
    (out / "review.json").write_text(json.dumps(review, indent=2) + "\n", encoding="utf-8")
    status = gate["decision"].upper() if gate else "DESIGN · no candidate checked"
    lines = [
        "# HomeKV · " + status, "", architecture["context"], "",
        f"Declared scope covers {counts['models']} relations with {counts['rules']} rules and "
        f"{counts['rows']} required rows. The manifest requires {counts['proofs']} proofs, "
        f"{counts['witnesses']} witnesses and {counts['mutants']} negative controls.", "",
        "The architecture is maintained by hand. The evaluator decides the gate.", "",
    ]
    if gate:
        lines += [f"Commit `{gate['commit']}` · Axiom `{gate['axiom']}`",
                  f"Decision `{gate['decision/id']}`", "",
                  "Inspect [replication](replication.md), [admission](admission.md) and "
                  "[actor leases](actor_leases.md) for the solver checks.", ""]
    lines += ["## Conditional key", "", f"**{decision['verdict'].upper()}** · "
              f"{report['observed']} of {report['expected']} transitions supplied.", "",
              "| Input | Spec | Implementation | Affected traces |", "|---|---|---|---|"]
    for action, link in operations.items():
        lines.append(f"| {action} · {link['request']} | {link['requirement']} | "
                     f"`{link['symbol']}` · {link['location'] or 'unresolved'} | "
                     f"{', '.join(link['traces'])} |")
    if gate:
        lines += ["", "[Replay the checked sequences](conditional-key.md). "
                  "These steps use a projection of one unexpired Bytes key. "
                  "Version, expiry, other values and concurrent histories require separate evidence."]
    lines += ["", "## Architecture and bounded evidence", "",
              "| Component | Contract | Rules | Required rows | Evidence |", "|---|---|---:|---:|---|"]
    for r in relations:
        ev = r["evidence"]
        evidence = f"{ev['observed']} · {ev['result']}" if ev else "Unchecked"
        lines.append(f"| {r['component']} | `{r['source']}` | {len(r['rules'])} | {r['expected']} | {evidence} |")
    totals = design["totals"]
    lines += ["", "## Design controls", "",
              f"{totals['families']} families · {totals['allow']} allow · {totals['deny']} deny · "
              f"{totals['defer']} defer. These fixtures exercise the rules. They supply no runtime evidence.",
              "", "[Inspect scenario results](design-scenarios.json) · [Machine index](review.json)", ""]
    (out / "review.md").write_text("\n".join(lines), encoding="utf-8")
    print(f"Review: {out / 'review.md'}", file=sys.stderr)


if __name__ == "__main__":
    build(Path(sys.argv[1]))
