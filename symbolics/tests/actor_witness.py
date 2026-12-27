"""Require the real actor failover witness to reject broken schedules."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile


WITNESS = "actor-crash-reboot-failover-reachable"
RESTRICTIONS = {
    "startup-only": "[:and [:= :t_crash R0] [:= :t_reboot R0] [:= :t_elect R0]]",
    "reopen-before-crash": "[:<= :t_reboot :t_crash]",
    "lost-promise": "[:not= :recovered_fence :old_fence]",
    # Check the entire quiet period independently of the model's deadline.
    "skip-drift-margin": "[:< :t_elect [:+ :t_reboot [:rat 135 1]]]",
    "same-owner": "[:= :new_owner :old_owner]",
    "reuse-fence": "[:<= :new_fence :old_fence]",
    "premature-delivery": "[:<= :t_delivery :t_elect]",
    "accept-stale-request": ":old_request_accepted",
}


def test_suite(source):
    # Capture the evaluated suite. Keep the real definitions, sorts, guards
    # and conclusion intact. Each extra premise restricts just one execution.
    before, marker, rest = source.partition('(defformal-suite "actor_leases"')
    if not marker:
        raise ValueError("Missing actor suite")
    cases = "\n".join(f'(restrict "{name}" {condition})'
                      for name, condition in RESTRICTIONS.items())
    return f'''{before}
(def actor-suite {marker}{rest})
(def trace (first (filter (fn [d] (= (get d :id) "{WITNESS}"))
                          (get actor-suite :declarations))))
(defn restrict [id condition]
  (assoc trace :id id :premise [:and (get trace :premise) condition]))
(defformal-suite "failover-controls" :declarations [trace {cases}])
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("axiom", nargs="?", default=os.getenv("AXIOM_BIN", "axiom"))
    args = parser.parse_args()
    source = Path(__file__).resolve().parents[1] / "formal" / "actor_leases.axl"
    with tempfile.TemporaryDirectory() as directory:
        suite = Path(directory) / "controls.axl"
        suite.write_text(test_suite(source.read_text(encoding="utf-8")), encoding="utf-8")
        check = subprocess.run(
            [args.axiom, "prove", "--input", str(suite), "--z3", shutil.which("z3") or "z3",
             "--require-z3-version", "4.13.3", "--format", "json"],
            stdout=subprocess.PIPE, text=True, timeout=60, check=False,
        )
    if check.returncode != 2:
        raise SystemExit(f"Expected a denied suite, got exit {check.returncode}\n{check.stdout}")
    report = json.loads(check.stdout)
    actual = [(d["id"], d["kind"], d["verdict"], d["reason"]) for d in report["declarations"]]
    expected = [(WITNESS, "witness", "allow", "witness-sat")]
    expected.extend((name, "witness", "deny", "unreachable-witness") for name in RESTRICTIONS)
    if report["z3-version"] != "4.13.3" or actual != expected:
        raise SystemExit(f"Unexpected actor controls {actual}")
    print(f"Actor failover reachable, {len(RESTRICTIONS)} broken executions unreachable")


if __name__ == "__main__":
    main()
