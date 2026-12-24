# Fixed-membership safety and the merge gate

Run [the commands in the parent guide](../README.md) from a committed,
trusted HomeKV checkout. Set `AXIOM_DIR` to an Axiom clone containing the
pinned revision if necessary. `prove REF` runs the solver and Rust extraction.
`gate REF` also runs the checker tests, compiles the candidate in a fresh
directory, gathers and rechecks all nineteen Rust relations, then evaluates
[the obligations](obligations.edn) with Axiom. Both commands use the
**committed controller at HEAD** and the Git object named by REF.
Uncommitted edits are outside both inputs.

## What the induction establishes

[replication.py](replication.py) models one shard with three stable voters.
Ballots and log indices are mathematical integers. Position zero is the
empty prefix. K is an arbitrary positive position, with an opaque value
representing the deterministic image at K. A field projected at K is
meaningful only once its prefix reaches K. The quorum is two distinct
voters. Role zero represents the current authority. Election permutes
replica state and advances the ordered ballot.

For every K, Z3 checks the initial invariant and each transition from an
arbitrary state satisfying that invariant. Each guarded premise must also
be satisfiable. The negation of every conclusion must be unsatisfiable.
Thus the checked invariant holds for every finite execution of these
transitions, without an execution-length cutoff.

| Event | Safety argument |
| --- | --- |
| Append and replicate | Leaders extend their log. A successful transfer copies a durable prefix, including the leader's speculative tail. Appending alone creates no acknowledgment. |
| Commit | A quorum durably holds the leader's full current-ballot tail. The commit position never decreases and the projection of each previously committed position is immutable. |
| Elect | Voters in the reachable quorum compare candidates by last ballot and index. The invariant puts a sufficiently fresh log on a quorum. Their intersection establishes that the elected leader contains the committed prefix. |
| Apply and reply | Projection at an applied index agrees across replicas. A successful write response needs local application and the proof establishes quorum durability for that index. |
| Read | A distinguished GET records the largest version returned before invocation. It acquires a quorum barrier in the current ballot and waits for local application. A completed read sees the committed image at a position between that barrier and the current commit. |
| Snapshot and reopen | Saving copies the applied projection. Installing a matching committed image advances local state. Reopen restores the last saved prefix, discards a local pending read and preserves durable log entries. |

The solver checks 40 proof obligations and nine controls. Three concrete
traces witness normal operation across restart and election, delayed commit
after connectivity returns, and replacement of a timed-out command by
another leader. Six deliberately broken predicates must admit a violating
state. Some negative controls start from arbitrary inductive states, so
their models need not be reachable traces.

## Connecting proof to Rust

[The syn extractor](../probes/structure/examples/admission.rs) reads the
candidate's `RaftStateMachine::install_snapshot`. It exports the four
binary rejection conditions as expression trees. A digest pins the rest
of the normalized method, including the Option cases, lock acquisition, early
returns, persistence call and live-state publication. Unexpected method
structure requires reviewing the translation. Never refresh this digest
without inspecting the normalized method and its Rust types.

[admission.py](admission.py) interprets the supported expressions and checks
equivalence to an independently written admission predicate over all u64
indices, terms, node IDs and size bounds. Equality of data and membership
is abstracted by identity. The proof assumes successful decoding and I/O,
the derived ordering of OpenRaft 0.9.25 with the checked features, and
the current field types. Removing the independent index comparison leaves
a counterexample even when the incoming leader ballot is greater.

The nineteen additional Rust reports cover 319 observations. They exercise the
actual request, storage and snapshot paths and inspect source and Cargo dependencies.
The actor relation compares finite TCP histories with an executable AXL register.
The OpenRaft induction makes no claim about actor consistency or liveness.
The induction abstracts away message scheduling, partial transfers,
uncommitted suffixes on restart and concurrent elections. It assumes one
authorized leader per ordered ballot, faithful durable storage, log matching
and deterministic state-machine application. No machine-checked refinement
of all Rust or OpenRaft code is claimed. The proof does not cover progress,
joint membership, arbitrary overlapping client histories, torn writes or
cross-shard transactions.

## Evidence and enforcement

A proof failure, solver timeout, unsupported syntax, drift in a pinned
requirements file, incomplete observations or a Nomos result other than
allow fails the job. Inspect `proofs.edn`, `relations.edn`, `scenario.edn`
and `decision.edn` in the printed evidence directory. The Nomos scenario
checks a single tree. Its base and head are identical because no patch is
applied by this read-only task. The workflow uses the base controller for
the proposed merge tree and also exercises a changed candidate controller.
The initial installation bootstraps at base 8863b10. Treat subsequent
changes to workflows, proof assumptions and probes as trust-boundary changes.

[The workflow](../../.github/workflows/safety.yml) runs on pull requests
to main, merge groups and pushes to main. It uses a read-only token.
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
