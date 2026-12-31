"""Exercise the conditional key model with independent design fixtures."""
from itertools import product
from pathlib import Path
import json
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parents[1]
AXIOM = Path(sys.argv.pop(1)).resolve()
CONTRACT = HERE / "systems/conditional-key.axl"


def fixture():
    """A compact truth table for tests only. The merge gate requires the Rust probe."""
    return ["absent", [
        ["absent", "create", "applied", "Alice"],
        ["absent", "replace", "rejected", "absent"],
        ["absent", "remove", "rejected", "absent"],
        ["absent", "read", "missing", "absent"],
        ["Alice", "create", "rejected", "Alice"],
        ["Alice", "replace", "applied", "Bob"],
        ["Alice", "remove", "applied", "absent"],
        ["Alice", "read", "Alice", "Alice"],
        ["Bob", "create", "rejected", "Bob"],
        ["Bob", "replace", "applied", "Bob"],
        ["Bob", "remove", "rejected", "Bob"],
        ["Bob", "read", "Bob", "Bob"],
    ]]


class ConditionalKey(unittest.TestCase):
    def check(self, model, code):
        with tempfile.TemporaryDirectory() as tmp:
            arguments = ["--input", CONTRACT, "--format", "json"]
            if model is not None:
                blob = Path(tmp) / "candidate.json"
                blob.write_text(json.dumps(model))
                arguments += ["--blob", f"model={blob}"]
            decisions = []
            for command in ["evaluate", "agent-gate"]:
                run = subprocess.run([AXIOM, command, *arguments], text=True, capture_output=True)
                self.assertEqual(run.returncode, code, (command, run.stdout, run.stderr))
                if code != 4:
                    decisions.append(json.loads(run.stdout))
            if decisions:
                self.assertEqual(decisions[0]["decision/id"], decisions[1]["decision/id"])
                return decisions[0]["obligations"][0]["obligation/report"]

    def test_required_and_forbidden(self):
        report = self.check(fixture(), 0)
        self.assertEqual(report["observed"], 12)
        self.assertEqual(report["expected"], 12)
        self.assertEqual([r["result"] for r in report["requirements"]], ["allow"] * 4)

    def test_every_transition_matters(self):
        initial, rows = fixture()
        states = sorted({row[0] for row in rows})
        replies = sorted({row[2] for row in rows})
        self.assertEqual((len(rows), len(states), len(replies)), (12, 3, 5))
        for start in states:
            if start != initial:
                self.check([start, rows], 2)
        for i, (state, action, reply, after) in enumerate(rows):
            # Leave all other pairs unchanged, including their replies.
            others = rows[:i] + rows[i + 1:]
            with self.subTest(state=state, action=action):
                report = self.check([initial, others], 3)
                self.assertEqual(report["missing"], [[state, action]])
                self.check([initial, rows + [rows[i]]], 4)
                for output, successor in product(replies, states):
                    if (output, successor) == (reply, after):
                        continue
                    bad = others + [[state, action, output, successor]]
                    where = self.check([initial, bad], 2)["counterexample"]
                    self.assertEqual((where["state"], where["input"]), (state, action))

    def test_stale_delete(self):
        bad = fixture()
        bad[1][10][2:] = ["applied", "absent"]
        report = self.check(bad, 2)
        self.assertEqual(report["counterexample"]["input"], "remove")
        self.assertEqual(report["counterexample"]["state"], "Bob")
        results = {r["id"]: r for r in report["requirements"]}
        self.assertEqual(results["replacement-survives-stale-delete"]["result"], "deny")
        self.assertEqual(results["stale-delete-loses-replacement"]["result"], "deny")
        self.assertEqual(len(results["replacement-survives-stale-delete"]["steps"]), 3)

    def test_reject_every_operation_is_not_enough(self):
        bad = fixture()
        for row in bad[1]:
            if row[1] != "read":
                row[2:] = ["rejected", row[0]]
        report = self.check(bad, 2)
        self.assertEqual(report["requirements"][0]["result"], "deny")
        self.assertEqual(report["requirements"][2]["result"], "allow")

    def test_missing_and_duplicate(self):
        self.assertEqual(self.check(None, 3)["observed"], 0)
        partial = fixture()
        partial[1].pop(10)
        result = self.check(partial, 3)
        self.assertEqual(result["requirements"][2]["result"], "defer")
        partial[1].append(partial[1][0])
        self.check(partial, 4)


if __name__ == "__main__":
    unittest.main()
