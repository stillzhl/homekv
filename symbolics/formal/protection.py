"""Admin tool. Read-only by default. Never run with a PR token in CI."""
import argparse
import json
import subprocess
from pathlib import Path

REPO = "repos/stillzhl/homekv"
POLICY = json.loads(Path(__file__).with_name("main.ruleset.json").read_text())


def api(path, data=None):
    cmd = ["gh", "api", "--hostname", "github.com", f"{REPO}/{path}"]
    if data is not None:
        cmd += ["--method", "POST", "--input", "-"]
    raw = subprocess.run(cmd, input=json.dumps(data) if data else None, check=True,
                         capture_output=False, stdout=subprocess.PIPE, text=True)
    return json.loads(raw.stdout)


def verify(rule):
    for field in ("name", "target", "enforcement", "bypass_actors", "conditions"):
        if rule.get(field) != POLICY[field]:
            raise SystemExit(f"Unexpected {field} in GitHub ruleset, review manually")
    rules = {r["type"]: r.get("parameters", {}) for r in rule["rules"]}
    for required in POLICY["rules"]:
        if required["type"] not in rules:
            raise SystemExit(f"Missing {required['type']}")
    checks = rules["required_status_checks"]
    if not checks.get("strict_required_status_checks_policy"):
        raise SystemExit("Strict status checks are off")
    if not all(c in checks["required_status_checks"]
               for c in POLICY["rules"][-1]["parameters"]["required_status_checks"]):
        raise SystemExit("Required GitHub Actions contexts do not match")


def main(apply):
    rulesets = api("rulesets?per_page=100")
    matches = [r for r in rulesets if r["name"] == POLICY["name"]]
    if len(matches) > 1 or len(rulesets) == 100:
        raise SystemExit("Ambiguous or paged ruleset list, review manually")
    if matches:
        rule_id = matches[0]["id"]
    elif not apply:
        raise SystemExit("HomeKV main safety ruleset absent")
    else:
        sha = api("branches/main")["commit"]["sha"]
        checks = api(f"commits/{sha}/check-runs?per_page=100")["check_runs"]
        for required in POLICY["rules"][-1]["parameters"]["required_status_checks"]:
            found = [c for c in checks if c["name"] == required["context"]
                     and c["app"]["id"] == required["integration_id"]]
            if len(found) != 1 or found[0]["conclusion"] != "success":
                raise SystemExit(f"Need one green {required['context']} check on main at {sha}")
        if sha != api("branches/main")["commit"]["sha"]:
            raise SystemExit("main advanced, check the new results")
        rule_id = api("rulesets", POLICY)["id"]
    verify(api(f"rulesets/{rule_id}"))
    effective = api("rules/branches/main")
    if not any(r.get("ruleset_id") == rule_id and r["type"] == "required_status_checks"
               for r in effective):
        raise SystemExit("Ruleset not yet observed on main, check again without --apply")
    print(f"Verified https://github.com/stillzhl/homekv/rules/{rule_id} on main")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="create the additive rule if absent")
    main(parser.parse_args().apply)
