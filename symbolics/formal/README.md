# HomeKV safety proofs and the merge gate

Use the [parent guide](../README.md) to set up the pinned Axiom revision
and Z3 4.13.3. From a trusted HomeKV checkout, run either command with
`HEAD` or another candidate commit. Both use the **committed controller at
HEAD** and a fresh export of the candidate. Uncommitted edits are outside
both inputs.

```bash
bash symbolics/run prove HEAD
bash symbolics/run gate HEAD
```

`prove` extracts Rust snapshot guards, runs the three solver suites and
tests the actor failover witness. In the printed evidence directory, open
the Markdown files below to review the premises, conclusions and solver
results from the same run. [The runner](prove.lisp) also writes the full
`formal-report.edn` and, on success, the ID-to-kind map in `proofs.edn`.

| Suite | Review file | Proofs (`defproof-law`) | Witnesses | Mutants |
| --- | --- | ---: | ---: | ---: |
| [Fixed three-voter shard](replication.edn) ([source](replication.lisp)) | `replication.md` | 38 | 3 | 5 |
| [Rust snapshot admission](admission.lisp) | `admission.md` | 2 | 0 | 1 |
| [Actor leases and fences](actor_leases.edn) ([source](actor_leases.lisp)) | `actor_leases.md` | 15 | 3 | 5 |
| **Total** | | **55** | **6** | **11** |

All 55 proofs use Axiom Spec 0020 `defproof-law` with explicit `:assumptions`
and `:premise-witness? +ax-true+`, so pinned Z3 `4.13.3` verifies both a
satisfiable premise (`:premise-witness`) and no counterexample to the
conclusion (`unsat` on the negated conclusion). A witness needs one solution
satisfying both. A mutant must admit a counterexample. Some mutants start in
arbitrary invariant states, so the solver's example need not come from an
execution starting at boot.

`gate` repeats these checks, compares all 72 IDs and kinds with
[the manifest](obligations.edn), verifies four pinned requirement blobs,
runs checker and design tests, checks independent Rust observations (28 static
`.edn` relation models + `conditional-key.edn`), and evaluates the flagship C4
visual architecture review & failure-injection contract
([`../contracts/actor_authority_visual_fault.edn`](../contracts/actor_authority_visual_fault.edn)).

## Fixed-membership induction

[`replication.edn`](replication.edn) (authored in [`replication.lisp`](replication.lisp)
and emitted via `symbolics/emit`, loaded strictly via `axr:read-strict-data`
with zero `.axl` VM evaluation) models one shard with three stable voters
as an Axiom SMT suite (`axsmt`, evaluated by [prove.lisp](prove.lisp) via
Axiom's bounded Z3 `4.13.3` adapter `axadz3`).
Ballots and log indices are mathematical integers. Position zero is the
empty prefix. K is an arbitrary positive position, with an opaque value
representing the deterministic image at K. A field projected at K is
meaningful only once its prefix reaches K. The quorum is two distinct
voters. Role zero represents the current authority. Election permutes
replica state and advances the ordered ballot.

For every K, Z3 checks the initial invariant and each transition from an
arbitrary state satisfying that invariant. The guarded premise must be
satisfiable. Adding the negated conclusion must make it unsatisfiable.
Thus the invariant holds for every finite execution of these transitions,
without an execution-length cutoff.

| Event | Safety argument |
| --- | --- |
| Append and replicate | Leaders extend their log. A successful transfer copies a durable prefix, including the leader's speculative tail. Appending alone creates no acknowledgment. |
| Commit | A quorum durably holds the leader's full current-ballot tail. The commit position never decreases and the projection of each previously committed position is immutable. |
| Elect | Voters in the reachable quorum compare candidates by last ballot and index. The invariant puts a sufficiently fresh log on a quorum. Their intersection establishes that the elected leader contains the committed prefix. |
| Apply and reply | Projection at an applied index agrees across replicas. A successful write response needs local application and the proof establishes quorum durability for that index. |
| Read | A distinguished GET records the largest version returned before invocation. It acquires a quorum barrier in the current ballot and waits for local application. A completed read sees the committed image at a position between that barrier and the current commit. |
| Snapshot and reopen | Saving copies the applied projection. Installing a matching committed image advances local state. Reopen restores the last saved prefix, discards a local pending read and preserves durable log entries. |

The three witnesses exercise restart and election, delayed commit after
connectivity returns, and replacement of a timed-out command by another
leader. The induction assumes one authorized leader per ballot, log
matching, faithful durable storage and deterministic application. It
abstracts away message scheduling, partial transfers, concurrent elections
and changes to uncommitted suffixes during restart. Membership stays fixed.

## Actor leases and fences

Read [`actor_leases.lisp`](actor_leases.lisp) (emitted via `symbolics/emit` to
static Canonical v1 [`actor_leases.edn`](actor_leases.edn) using native `:/`
real division) in three parts. The timing
lemmas assume clock rates between 0.95 and 1.05, a 120 ms lease and a
15 ms drift margin. A backup lease ends before its roster guard, which
ends by primary expiry. A successor waiting out the remaining fence guard
or a full guard after reboot starts after the old primary lease expires.

The three-replica invariant equates each promised fence with its durable
copy. The model checks initialization and preservation by atomic election,
slot accept, commit, sublease grant and non-owner reopen. A majority enables
election, then the model installs the new fence and history on all three
replicas atomically. The model assumes durable updates and skips the
intermediate network and disk operations.

| Declaration | What the conclusion establishes |
| --- | --- |
| `actor-no-split-brain` | In an invariant state a majority has promised at least the active fence. The state has a single owner field. |
| `actor-bodega-read-linearizable` | Each clean, leased backup has the history value. The invariant already requires this agreement. The lemma does not order concurrent client histories. |
| `actor-recovery-quorum-safety` | Any two majorities of the same three replicas intersect. |
| `actor-joint-quorum-intersection` | For groups {0,1,2} and {2,3,4}, two joint majorities intersect in each group. A joint majority also meets any majority of either group. |
| `actor-joint-fence-handover` | If one group has accepted the history slot on a majority, no slot is higher and equal slots agree, the maximum from a joint quorum recovers history. Durable updates on responders seal both majorities. Finalization assumes learners have caught up. |
| `actor-joint-bodega-read-safe` | Given the joint invariant, timing bounds and catch-up barrier, clean leased backups agree with history, the old lease expires before takeover and finalized learners match history. |

The five-node checks use a separate invariant. Their scope excludes
sequences of configuration changes. The `actor-0rtt-backup-read-reachable`
and `actor-joint-reconfig-reachable` witnesses each exhibit one satisfying
state. Their names do not imply a path from initialization.

Separately, the flagship C4 visual architecture & failure-injection contract
[`../contracts/actor_authority_visual_fault.edn`](../contracts/actor_authority_visual_fault.edn)
(authored in [`../contracts/actor_authority_visual_fault.lisp`](../contracts/actor_authority_visual_fault.lisp))
embeds its own `defproof-law` suite (`actor-authority-epoch-laws`, proving
unbounded epoch monotonicity across failover fencing and joint reconfiguration
on pinned Z3 `4.13.3` with a non-vacuous premise witness) alongside its bounded
`defcompleteness` transition table (`5 × 7 = 35` transitions) and 6-scenario
`:fault-injection` campaign.

### Reviewing the failover witness

`actor-crash-reboot-failover-reachable` checks one connected execution
at unit clock rates. Follow `failover-trace` in the actor suite. Each step
consumes the previous step's output, checks its guard and checks the
three-replica invariant on the result.

1. Owner 0 starts at fence 1. It crashes during its lease, goes offline
   and loses its volatile lease.
2. The same node reopens later, restores its nonzero durable promise
   and starts a fresh 135 ms guard.
3. At or after the deadline, a different owner takes over at fence 2.
4. During the new lease, replica 0 rejects a delayed fence-1 request and
   permits fence 2 through the fence check.

Compare the reboot guard and `HandleLinearizableSlotAccept` in
[the shard actor](../../src/cluster/actor/shard_actor.rs). The trace models
the fence comparison under stable membership. It neither runs the Rust
handler nor proves eventual recovery or safety under every crash schedule.

[The regression test](../tests/actor_witness.py) requires the actual witness
to succeed and eight restricted versions to be unreachable. For example,
the early-election case asks whether takeover can occur at any time less
than 135 ms after reboot. These tests are separate from the 72 declarations.
To check a **working-tree** edit with the matching Axiom CLI and Z3 on
`PATH`, run

```bash
python3 -I symbolics/tests/actor_witness.py
```

## Snapshot admission in Rust

[The syn extractor](../probes/structure/examples/admission.rs) reads the
candidate's `RaftStateMachine::install_snapshot`. It exports the four
binary rejection conditions as expression trees. A digest pins the rest
of the normalized method, including the Option cases, lock acquisition, early
returns, persistence call and live-state publication. Unexpected method
structure requires reviewing the translation. Never refresh this digest
without inspecting the normalized method and its Rust types.

[`admission.lisp`](admission.lisp) executes strictly from the committed trusted
controller (`HEAD:symbolics`, never from candidate edits, under `*read-eval* nil`
and a clean readtable), verifies the frame SHA-256 fail-closed, parses the
bounded `syn` JSON AST, emits a validated Canonical v1 `defproof-law` suite
(`axv:check-strict-data!` + `axsmt:validate-suite!`), and checks equivalence to
an independently written admission predicate over all u64 indices, terms, node
IDs and size bounds. Equality of data and membership is abstracted by identity.
The proof assumes successful decoding and I/O, the derived ordering of OpenRaft
0.9.25 with the checked features, and the current field types. Removing the
independent index comparison leaves a counterexample even when the incoming
leader ballot is greater.

## Bounded observations vs formal proofs

The [28 static `.edn` relation models](../models.lisp) declare 198 rules and
require 341 observation rows. The gate recomputes `relations.edn` from the raw
probe data. Each model requires one row per input tuple. These checks cover
selected Rust behaviors and source structure. They cannot establish full
refinement of Rust or OpenRaft, progress, arbitrary concurrent histories,
power-loss behavior or cross-shard transaction safety.

Separately, [the conditional-key model](../systems/conditional-key.edn)
(authored in [`../systems/conditional-key.lisp`](../systems/conditional-key.lisp))
checks 12 state/input pairs against [a Rust probe](../probes/conditional_key.rs).
It covers one unexpired `Bytes` key, three states (absent, Alice, Bob) and
four inputs (create, replace, conditional delete, read). Compare the
measured replies and next states in `conditional-key.json` with the path
results in `conditional-key.md` and `conditional-key-decision.json`.
After replacing Alice with Bob, deleting only if the value is Alice must
fail and a read must return Bob. The forbidden path accepts that stale
delete and loses Bob. Exhaustiveness applies only to this projection.

Likewise, [`../contracts/actor_authority_visual_fault.edn`](../contracts/actor_authority_visual_fault.edn)
pairs its `defcompleteness` (`5 × 7 = 35` transitions) and 6-scenario
`:fault-injection` campaign (measured on real actor code by
[`../probes/actor_authority_visual.rs`](../probes/actor_authority_visual.rs)
with Spec 0018 digest-bound receipts) with explicit `:exclusions` separating
bounded observations from the unbounded `defproof-law` SMT laws above.

## Evidence and enforcement

A proof failure, solver timeout, version mismatch, unsupported syntax,
changed requirement pin, incomplete observations, a surviving or un-tolerated
fault-injection scenario, a stale digest-bound receipt, or a gate verdict other
than allow fails the job. Inspect `gate.json` for the summary,
`scenario.edn` for the input, `decision.edn` for the decision, `review.md` /
`review.json` for the contract inventory, and `visual-decision.json` /
`visual-review.html` / `visual-review.md` for the C4 visual architecture review
and failure-injection report (emitted unconditionally even on `:deny` or
`:defer`). Generated reviews have no decision authority.

The Axiom scenario checks a single tree. Its base and head are
identical because no patch is applied by this read-only task. The workflow uses
the base controller for the proposed merge tree, also exercises a changed
candidate controller, and appends `visual-review.md` to `$GITHUB_STEP_SUMMARY`
(`if: always()`).
The initial installation bootstraps at base 8863b10. Treat subsequent
changes to workflows, proof assumptions and probes as trust-boundary changes.

[The workflow](../../.github/workflows/safety.yml) runs on pull requests
to `main` or `codex/**`, merge groups and pushes to `main`. It uses a read-only token.
[The separate ruleset](main.ruleset.json) requires a PR, an up-to-date
branch, and both GitHub Actions checks, `build` and `HomeKV Axiom safety`.
It also blocks branch deletion and non-fast-forward updates. It defines no
bypass actors, adds no reviewer quota and leaves existing rules intact.
Check names and app identity alone cannot prevent an authorized editor
from changing a workflow. Review workflow edits independently.

After both checks are green on main, a repository administrator can apply
the additive ruleset once from a trusted checkout with authenticated GitHub
CLI access. The tool verifies the effective branch rule and refuses to
replace an existing policy. Omitting `--apply` performs read-only verification.
Never pass admin credentials into a pull request job.

```bash
python3 symbolics/formal/protection.py --apply
python3 symbolics/formal/protection.py
```
