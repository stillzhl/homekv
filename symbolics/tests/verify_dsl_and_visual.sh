#!/usr/bin/env bash
# Verify native Common Lisp -> static Canonical v1 EDN freshness across all 34
# migrated files via `symbolics/emit`, plus fail-closed negative controls on
# `symbolics/contracts/actor_authority_visual_fault.edn`.
set -euo pipefail

if [[ $# -eq 2 ]]; then
  root=$1
  engine="${AXIOM_DIR:-"$root/../Axiom"}"
  axiom_bin=$2
elif [[ $# -eq 3 ]]; then
  root=$1
  engine=$2
  axiom_bin=$3
else
  echo "usage: $0 ROOT [AXIOM_DIR] AXIOM_BIN" >&2
  exit 4
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# 1. Freshness check across all 34 migrated .lisp -> .edn files via symbolics/emit.
#    - 27 relation models under symbolics/models/dsl/*.lisp (excluding contracts.lisp helper)
#    - 1 system contract under symbolics/systems/conditional-key.lisp
#    - 2 formal SMT suites under symbolics/formal/{replication,actor_leases}.lisp
#    - 1 C4 architecture & failure-injection contract under symbolics/contracts/actor_authority_visual_fault.lisp
#    - 3 pre-implementation DSL migration models under symbolics/dsl/axiom_migration_{defer,deny,allow}.lisp
pairs=(
  "symbolics/models/dsl/structure.lisp:symbolics/models/structure.edn"
  "symbolics/models/dsl/requests.lisp:symbolics/models/requests.edn"
  "symbolics/models/dsl/snapshot.lisp:symbolics/models/snapshot.edn"
  "symbolics/models/dsl/snapshot_lifecycle.lisp:symbolics/models/snapshot_lifecycle.edn"
  "symbolics/models/dsl/wal.lisp:symbolics/models/wal.edn"
  "symbolics/models/dsl/corruption.lisp:symbolics/models/corruption.edn"
  "symbolics/models/dsl/recovery_ops.lisp:symbolics/models/recovery_ops.edn"
  "symbolics/models/dsl/data_model.lisp:symbolics/models/data_model.edn"
  "symbolics/models/dsl/shard_engine.lisp:symbolics/models/shard_engine.edn"
  "symbolics/models/dsl/replicated_data.lisp:symbolics/models/replicated_data.edn"
  "symbolics/models/dsl/deterministic_ttl.lisp:symbolics/models/deterministic_ttl.edn"
  "symbolics/models/dsl/idempotency_and_metrics.lisp:symbolics/models/idempotency_and_metrics.edn"
  "symbolics/models/dsl/protocol_v2_wire.lisp:symbolics/models/protocol_v2_wire.edn"
  "symbolics/models/dsl/protocol_v2_ingress.lisp:symbolics/models/protocol_v2_ingress.edn"
  "symbolics/models/dsl/client_sdk.lisp:symbolics/models/client_sdk.edn"
  "symbolics/models/dsl/client_e2e.lisp:symbolics/models/client_e2e.edn"
  "symbolics/models/dsl/actor_cluster.lisp:symbolics/models/actor_cluster.edn"
  "symbolics/models/dsl/vopr_simulation.lisp:symbolics/models/vopr_simulation.edn"
  "symbolics/models/dsl/release_readiness.lisp:symbolics/models/release_readiness.edn"
  "symbolics/models/dsl/cluster_v1_consensus.lisp:symbolics/models/cluster_v1_consensus.edn"
  "symbolics/models/dsl/transport_security.lisp:symbolics/models/transport_security.edn"
  "symbolics/models/dsl/gateway_and_admin_ops.lisp:symbolics/models/gateway_and_admin_ops.edn"
  "symbolics/models/dsl/v1_release_certification.lisp:symbolics/models/v1_release_certification.edn"
  "symbolics/models/dsl/tunable_consistency.lisp:symbolics/models/tunable_consistency.edn"
  "symbolics/models/dsl/actor_write_amp.lisp:symbolics/models/actor_write_amp.edn"
  "symbolics/models/dsl/range_scan_index.lisp:symbolics/models/range_scan_index.edn"
  "symbolics/models/dsl/tiered_sst_kvs.lisp:symbolics/models/tiered_sst_kvs.edn"
  "symbolics/systems/conditional-key.lisp:symbolics/systems/conditional-key.edn"
  "symbolics/formal/replication.lisp:symbolics/formal/replication.edn"
  "symbolics/formal/actor_leases.lisp:symbolics/formal/actor_leases.edn"
  "symbolics/contracts/actor_authority_visual_fault.lisp:symbolics/contracts/actor_authority_visual_fault.edn"
  "symbolics/dsl/axiom_migration_defer.lisp:symbolics/dsl/axiom_migration_defer.edn"
  "symbolics/dsl/axiom_migration_deny.lisp:symbolics/dsl/axiom_migration_deny.edn"
  "symbolics/dsl/axiom_migration_allow.lisp:symbolics/dsl/axiom_migration_allow.edn"
)

if [[ ${#pairs[@]} -ne 34 ]]; then
  echo "Expected 34 freshness pairs, found ${#pairs[@]}" >&2
  exit 4
fi

check_one_pair() {
  local idx=$1
  local pair=$2
  local src="${pair%%:*}"
  local dst="${pair#*:}"
  local out="$tmp/emitted-${idx}.edn"
  if [[ ! -f "$root/$src" || ! -f "$root/$dst" ]]; then
    echo "Freshness check missing file: $src or $dst" >&2
    return 1
  fi
  AXIOM_DIR="$engine" bash "$root/symbolics/emit" \
    --input "$root/$src" \
    --format edn \
    --output "$out"
  if ! cmp -s "$root/$dst" "$out"; then
    echo "Stale EDN artifact: $dst does not match live symbolics/emit output of $src" >&2
    diff -u "$root/$dst" "$out" | head -n 40 >&2 || true
    return 1
  fi
}

pids=()
idx=0
max_jobs=4
failed=0
for pair in "${pairs[@]}"; do
  idx=$((idx + 1))
  check_one_pair "$idx" "$pair" &
  pids+=("$!")
  if [[ ${#pids[@]} -ge $max_jobs ]]; then
    for pid in "${pids[@]}"; do
      if ! wait "$pid"; then
        failed=1
      fi
    done
    pids=()
  fi
done
for pid in "${pids[@]}"; do
  if ! wait "$pid"; then
    failed=1
  fi
done
if [[ $failed -ne 0 ]]; then
  echo "FAIL: .lisp -> .edn re-emission freshness check failed" >&2
  exit 2
fi
echo "Freshness check passed: 34/34 .lisp -> .edn artifacts match symbolics/emit byte-for-byte."

# 2. Negative controls on symbolics/contracts/actor_authority_visual_fault.edn.
visual_lisp="$root/symbolics/contracts/actor_authority_visual_fault.lisp"
visual_edn="$root/symbolics/contracts/actor_authority_visual_fault.edn"

# Extract canonical contract/digest via standalone offline axiom binary (exit 3 expected without blobs).
ev_rc=0
ev_json=$("$axiom_bin" evaluate --input "$visual_edn" --format json) || ev_rc=$?
if [[ $ev_rc -ne 0 && $ev_rc -ne 3 ]]; then
  echo "FAIL: unexpected exit $ev_rc extracting contract/digest from $visual_edn" >&2
  exit 4
fi
contract_digest=$(python3 -c 'import json, sys; d = json.loads(sys.stdin.read()).get("contract/digest", ""); assert isinstance(d, str) and d.startswith("sha256:"), f"bad contract/digest: {d!r}"; print(d)' <<< "$ev_json")

# Emit contract JSON via symbolics/emit so negative-control fixtures derive directly from the contract.
AXIOM_DIR="$engine" bash "$root/symbolics/emit" \
  --input "$visual_lisp" \
  --format json \
  --output "$tmp/contract.json"

python3 - "$tmp/contract.json" "$contract_digest" "$tmp" <<'PY'
import json
import os
import sys

contract_path, contract_digest, out_dir = sys.argv[1], sys.argv[2], sys.argv[3]
with open(contract_path, "r", encoding="utf-8") as fh:
    contract = json.load(fh)

system = None
campaign = None
for ob in contract.get("obligations", []):
    kind = ob.get("kind")
    if kind == "finite-system":
        system = ob["system"]
    elif kind == "fault-injection":
        campaign = ob["campaign"]

assert system is not None, "missing finite-system obligation"
assert campaign is not None, "missing fault-injection obligation"

initial = system["initial"]
transitions = system["transitions"]
trans_map = {}
for row in transitions:
    s, inp, out, nxt, effs = row
    trans_map[(s, inp)] = [s, inp, out, nxt, effs]

subject_digest = "sha256:" + ("a" * 64)
stale_digest = "sha256:" + ("0" * 64)
if stale_digest == contract_digest:
    stale_digest = "sha256:" + ("1" * 64)

def run_baseline(inputs):
    cur = initial
    steps = []
    for inp in inputs:
        row = trans_map[(cur, inp)]
        steps.append(row)
        cur = row[3]
    return steps

def run_healthy_injected(sc):
    inputs = sc["inputs"]
    inject_at = sc["inject-at"]
    mode = sc["mode"]
    cur = initial
    steps = []
    for i, inp in enumerate(inputs, start=1):
        if mode == "detect-fault":
            if i == inject_at:
                out, nxt, effs = sc["expect-fault"]
                steps.append([cur, inp, out, nxt, effs])
                cur = nxt
            else:
                row = trans_map[(cur, inp)]
                steps.append(row)
                cur = row[3]
        elif mode == "tolerate-fault":
            if i >= inject_at:
                rec = sc["expect-recovery"][i - inject_at]
                out, nxt, effs = rec
                steps.append([cur, inp, out, nxt, effs])
                cur = nxt
            else:
                row = trans_map[(cur, inp)]
                steps.append(row)
                cur = row[3]
        else:
            raise AssertionError(f"unexpected fault mode: {mode}")
    return steps

healthy_runs = []
surviving_runs = []
for sc in campaign["scenarios"]:
    sid = sc["id"]
    base_steps = run_baseline(sc["inputs"])
    inj_steps = run_healthy_injected(sc)
    healthy_runs.append([sid, "baseline", base_steps])
    healthy_runs.append([sid, "injected", inj_steps])
    surviving_runs.append([sid, "baseline", base_steps])
    if sid == "detect-dirty-read-skip-hold":
        # Surviving fault: injected run stays identical to healthy baseline.
        surviving_runs.append([sid, "injected", base_steps])
    else:
        surviving_runs.append([sid, "injected", inj_steps])

def write_json(name, obj):
    with open(os.path.join(out_dir, name), "w", encoding="utf-8") as fh:
        json.dump(obj, fh)
        fh.write("\n")

write_json("subject.json", subject_digest)
write_json("model-healthy.json", [contract_digest, subject_digest, initial, transitions])
write_json("faults-healthy.json", [contract_digest, subject_digest, healthy_runs])
write_json("faults-surviving.json", [contract_digest, subject_digest, surviving_runs])
write_json("model-stale.json", [stale_digest, subject_digest, initial, transitions])
write_json("faults-stale.json", [stale_digest, subject_digest, healthy_runs])
PY

z3_flags=()
if z3_bin=$(command -v z3 2>/dev/null) && "$z3_bin" --version 2>/dev/null | grep -q "4.13.3"; then
  z3_flags=(--z3 "$z3_bin" --require-z3-version 4.13.3)
fi

# Positive control when pinned Z3 4.13.3 is available on PATH.
if [[ ${#z3_flags[@]} -gt 0 ]]; then
  pos_rc=0
  "$axiom_bin" evaluate \
    --input "$visual_edn" \
    --blob "subject=$tmp/subject.json" \
    --blob "model=$tmp/model-healthy.json" \
    --blob "faults=$tmp/faults-healthy.json" \
    "${z3_flags[@]}" \
    --format json > "$tmp/pos.json" || pos_rc=$?
  if [[ $pos_rc -ne 0 ]]; then
    echo "FAIL: healthy positive control exited $pos_rc (expected 0)" >&2
    cat "$tmp/pos.json" >&2
    exit 2
  fi
fi

# Negative control 1: surviving fault -> exit 2 (:deny, :fault-survived) + review HTML pins fast-read-view & shard_actor.rs.
surv_rc=0
"$axiom_bin" evaluate \
  --input "$visual_edn" \
  --blob "subject=$tmp/subject.json" \
  --blob "model=$tmp/model-healthy.json" \
  --blob "faults=$tmp/faults-surviving.json" \
  "${z3_flags[@]}" \
  --format json > "$tmp/surviving.json" || surv_rc=$?
if [[ $surv_rc -ne 2 ]]; then
  echo "FAIL: surviving-fault negative control exited $surv_rc (expected 2)" >&2
  cat "$tmp/surviving.json" >&2
  exit 2
fi
python3 - "$tmp/surviving.json" <<'PY'
import json, sys
with open(sys.argv[1], "r", encoding="utf-8") as fh:
    raw = fh.read()
doc = json.loads(raw)
assert doc.get("result") == "deny", f"expected result=deny, got {doc.get('result')!r}"
assert "fault-survived" in raw, "expected fault-survived in surviving-fault decision"
assert "fast-read-view" in raw, "expected fast-read-view in surviving-fault decision"
PY

rev_rc=0
"$axiom_bin" review \
  --input "$visual_edn" \
  --blob "subject=$tmp/subject.json" \
  --blob "model=$tmp/model-healthy.json" \
  --blob "faults=$tmp/faults-surviving.json" \
  "${z3_flags[@]}" \
  --format html > "$tmp/surviving-review.html" || rev_rc=$?
if [[ $rev_rc -ne 0 ]]; then
  echo "FAIL: axiom review --format html on surviving fault exited $rev_rc (expected 0)" >&2
  exit 2
fi
rev_md_rc=0
"$axiom_bin" review \
  --input "$visual_edn" \
  --blob "subject=$tmp/subject.json" \
  --blob "model=$tmp/model-healthy.json" \
  --blob "faults=$tmp/faults-surviving.json" \
  "${z3_flags[@]}" \
  --format markdown > "$tmp/surviving-review.md" || rev_md_rc=$?
if [[ $rev_md_rc -ne 0 ]]; then
  echo "FAIL: axiom review --format markdown on surviving fault exited $rev_md_rc (expected 0)" >&2
  exit 2
fi
python3 - "$tmp/surviving-review.html" "$tmp/surviving-review.md" <<'PY'
import re
import sys
import xml.etree.ElementTree as ET

html = open(sys.argv[1], "r", encoding="utf-8").read()
md = open(sys.argv[2], "r", encoding="utf-8").read()

assert "Axiom C4 Architecture &amp; Failure Injection Review" in html, "HTML missing C4 Architecture & Failure Injection Review heading"
assert "http://" not in html.lower() and "https://" not in html.lower(), "HTML review must remain strictly offline with zero http(s):// literals"
assert '<svg id="c4-svg-ns"' in html, "HTML missing hidden c4-svg-ns namespace probe"
assert "c4-svg" in html and "c4-arrow-dep" in html and "c4-arrow-fail" in html, "HTML missing interactive vector SVG C4 markers"
assert "fast-read-view" in html and "src/cluster/actor/shard_actor.rs" in html, "HTML missing fast-read-view or shard_actor.rs attribution"
assert '"depends-on"' in html and "actor-wal-store" in html, "HTML missing projected inter-component :depends-on edges"

ns_match = re.search(r"<noscript>(.*?)</noscript>", html, re.DOTALL)
assert ns_match is not None, "HTML missing <noscript> fallback block"
svg_match = re.search(r"(<svg\b.*?</svg>)", ns_match.group(1), re.DOTALL)
assert svg_match is not None, "<noscript> fallback missing static <svg> C4 diagram"
root = ET.fromstring(svg_match.group(1))
assert root.tag == "svg", f"unexpected <noscript> SVG root tag: {root.tag!r}"
assert "c4-ns-arrow-dep" in svg_match.group(1), "<noscript> static SVG missing inter-component dependency marker"

assert "# C4 architecture & failure-injection review" in md, "Markdown missing retitled C4 heading"
assert "### Component dependencies" in md, "Markdown missing Component dependencies table"
assert "-.->" in md, "Markdown missing dashed Mermaid inter-component dependency edges"
assert "fast-read-view" in md and "src/cluster/actor/shard_actor.rs" in md, "Markdown missing failure attribution"
PY

# Negative control 2: stale contract digest -> exit 3 (:defer, :stale-contract).
stale_rc=0
"$axiom_bin" evaluate \
  --input "$visual_edn" \
  --blob "subject=$tmp/subject.json" \
  --blob "model=$tmp/model-stale.json" \
  --blob "faults=$tmp/faults-stale.json" \
  "${z3_flags[@]}" \
  --format json > "$tmp/stale.json" || stale_rc=$?
if [[ $stale_rc -ne 3 ]]; then
  echo "FAIL: stale-contract negative control exited $stale_rc (expected 3)" >&2
  cat "$tmp/stale.json" >&2
  exit 2
fi
python3 - "$tmp/stale.json" <<'PY'
import json, sys
with open(sys.argv[1], "r", encoding="utf-8") as fh:
    raw = fh.read()
doc = json.loads(raw)
assert doc.get("result") == "defer", f"expected result=defer, got {doc.get('result')!r}"
assert "stale-contract" in raw, "expected stale-contract in stale-contract decision"
PY

# Negative control 3: .lisp non-execution in offline axiom evaluate & review -> exit 4 (:invalid).
lisp_ev_rc=0
"$axiom_bin" evaluate --input "$visual_lisp" --format json > "$tmp/lisp-ev.out" 2>&1 || lisp_ev_rc=$?
if [[ $lisp_ev_rc -ne 4 ]]; then
  echo "FAIL: axiom evaluate on .lisp exited $lisp_ev_rc (expected 4)" >&2
  cat "$tmp/lisp-ev.out" >&2
  exit 2
fi
lisp_rev_rc=0
"$axiom_bin" review --input "$visual_lisp" --format html > "$tmp/lisp-rev.out" 2>&1 || lisp_rev_rc=$?
if [[ $lisp_rev_rc -ne 4 ]]; then
  echo "FAIL: axiom review on .lisp exited $lisp_rev_rc (expected 4)" >&2
  cat "$tmp/lisp-rev.out" >&2
  exit 2
fi

echo "C4 architecture & failure-injection negative controls passed: :fault-survived (exit 2 + HTML), :stale-contract (exit 3), .lisp non-exec (exit 4)."
