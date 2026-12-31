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
    "startup-only": "[:and [:= :t_crash [:rat 0 1]] [:= :t_reboot [:rat 0 1]] [:= :t_elect [:rat 0 1]]]",
    "reopen-before-crash": "[:<= :t_reboot :t_crash]",
    "lost-promise": "[:not= :recovered_fence :old_fence]",
    # Check the entire quiet period independently of the model's deadline.
    "skip-drift-margin": "[:< :t_elect [:+ :t_reboot [:rat 135 1]]]",
    "same-owner": "[:= :new_owner :old_owner]",
    "reuse-fence": "[:<= :new_fence :old_fence]",
    "premature-delivery": "[:<= :t_delivery :t_elect]",
    "accept-stale-request": ":old_request_accepted",
}


def _skip_ws(text, i):
    n = len(text)
    while i < n:
        ch = text[i]
        if ch in " \t\r\n,":
            i += 1
        elif ch == ";":
            while i < n and text[i] != "\n":
                i += 1
        else:
            break
    return i


def _read_edn_span(text, i):
    """Parse one Canonical v1 EDN form at index i, returning (raw_text, parsed, next_i).

    Maps return a list of (key_raw, val_raw, val_parsed) tuples; vectors return a list
    of (item_raw, item_parsed) tuples; strings decode via JSON; all other atoms return raw text.
    """
    i = _skip_ws(text, i)
    n = len(text)
    if i >= n:
        raise ValueError("Unexpected EOF while parsing EDN")
    start = i
    ch = text[i]
    if ch == '"':
        i += 1
        while i < n:
            c = text[i]
            if c == "\\":
                i += 2
            elif c == '"':
                i += 1
                raw = text[start:i]
                return raw, json.loads(raw), i
            else:
                i += 1
        raise ValueError("Unterminated EDN string")
    if ch == "{":
        i += 1
        entries = []
        while True:
            i = _skip_ws(text, i)
            if i >= n:
                raise ValueError("Unterminated EDN map")
            if text[i] == "}":
                i += 1
                return text[start:i], entries, i
            k_raw, _, i = _read_edn_span(text, i)
            v_raw, v_val, i = _read_edn_span(text, i)
            entries.append((k_raw, v_raw, v_val))
    if ch == "[":
        i += 1
        items = []
        while True:
            i = _skip_ws(text, i)
            if i >= n:
                raise ValueError("Unterminated EDN vector")
            if text[i] == "]":
                i += 1
                return text[start:i], items, i
            item_raw, item_val, i = _read_edn_span(text, i)
            items.append((item_raw, item_val))
    if ch == "#" and i + 1 < n and text[i + 1] == "{":
        i += 2
        items = []
        while True:
            i = _skip_ws(text, i)
            if i >= n:
                raise ValueError("Unterminated EDN set")
            if text[i] == "}":
                i += 1
                return text[start:i], items, i
            item_raw, item_val, i = _read_edn_span(text, i)
            items.append((item_raw, item_val))
    while i < n and text[i] not in " \t\r\n,{}[]();\"":
        i += 1
    raw = text[start:i]
    return raw, raw, i


def _format_map(entries):
    return "{" + ", ".join(f"{k} {v}" for k, v in entries) + "}"


def test_suite_edn(source_edn):
    """Extract the real witness from static actor_leases.edn and derive restricted controls."""
    _, suite_entries, end = _read_edn_span(source_edn, 0)
    if _skip_ws(source_edn, end) != len(source_edn) or not isinstance(suite_entries, list):
        raise ValueError("Malformed actor_leases.edn suite")
    suite_map = {k: (v_raw, v_val) for k, v_raw, v_val in suite_entries}
    if ":declarations" not in suite_map:
        raise ValueError("Missing :declarations in actor_leases.edn")

    trace_raw = None
    trace_entries = None
    for decl_raw, decl_entries in suite_map[":declarations"][1]:
        if not isinstance(decl_entries, list):
            continue
        for k_raw, _, v_val in decl_entries:
            if k_raw == ":id" and v_val == WITNESS:
                trace_raw = decl_raw
                trace_entries = decl_entries
                break
        if trace_raw is not None:
            break

    if trace_raw is None or trace_entries is None:
        raise ValueError(f"Missing witness {WITNESS} in actor_leases.edn")

    def restrict(name, condition):
        out = []
        replaced_id = False
        replaced_premise = False
        for k_raw, v_raw, _ in trace_entries:
            if k_raw == ":id":
                out.append((k_raw, json.dumps(name)))
                replaced_id = True
            elif k_raw == ":premise":
                out.append((k_raw, f"[:and {v_raw} {condition}]"))
                replaced_premise = True
            else:
                out.append((k_raw, v_raw))
        if not (replaced_id and replaced_premise):
            raise ValueError(f"Witness {WITNESS} missing :id or :premise")
        return _format_map(out)

    declarations = [trace_raw]
    declarations.extend(restrict(name, condition) for name, condition in RESTRICTIONS.items())
    out_entries = [
        (":declarations", "[" + " ".join(declarations) + "]"),
        (":id", '"failover-controls"'),
        (":schema/version", "1"),
    ]
    if ":defs" in suite_map:
        out_entries.insert(1, (":defs", suite_map[":defs"][0]))
    return _format_map(out_entries) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("axiom", nargs="?", default=os.getenv("AXIOM_BIN", "axiom"))
    args = parser.parse_args()
    source = Path(__file__).resolve().parents[1] / "formal" / "actor_leases.edn"
    with tempfile.TemporaryDirectory() as directory:
        suite = Path(directory) / "controls.edn"
        suite.write_text(test_suite_edn(source.read_text(encoding="utf-8")), encoding="utf-8")
        check = subprocess.run(
            [args.axiom, "prove", "--input", str(suite), "--z3", shutil.which("z3") or "z3",
             "--require-z3-version", "4.13.3", "--format", "json"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=60, check=False,
        )
    if check.returncode != 2:
        raise SystemExit(
            f"Expected a denied suite, got exit {check.returncode}\n{check.stdout}\n{check.stderr}"
        )
    report = json.loads(check.stdout)
    actual = [(d["id"], d["kind"], d["verdict"], d["reason"]) for d in report["declarations"]]
    expected = [(WITNESS, "witness", "allow", "witness-sat")]
    expected.extend((name, "witness", "deny", "unreachable-witness") for name in RESTRICTIONS)
    if report["z3-version"] != "4.13.3" or actual != expected:
        raise SystemExit(f"Unexpected actor controls {actual}")
    print(f"Actor failover reachable, {len(RESTRICTIONS)} broken executions unreachable")


if __name__ == "__main__":
    main()
