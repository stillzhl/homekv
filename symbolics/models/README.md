# HomeKV observation contracts

Start with [WAL append and reopen](wal.edn) (authored in [dsl/wal.lisp](dsl/wal.lisp)).
Its `:domains` cross four faults with two append widths. Each of the eight rows
must contain the typed fields in `:observations`. For example,
`REQ-M5-WAL-005/no-unacknowledged-suffix` requires both the live and reopened
log to equal the prior log after a rejected append.

## Reading a relation

[The controller](../models.lisp) registers 28 relations and loads all 28
strictly as static bounded EDN via `axr:read-strict-data` (zero runtime `.axl`
VM or host Lisp evaluation). [architecture.edn](architecture.edn) is maintained
directly as static EDN; the other 27 models are authored in native Common Lisp
(`axiom.dsl`) under `dsl/*.lisp` sharing [dsl/contracts.lisp](dsl/contracts.lisp)
and emitted byte-for-byte into static Canonical v1 `symbolics/models/*.edn` via
`bash symbolics/emit`. Each `defrelation` defines a schema and a list of
invariants. Candidate observations always enter as strict EDN and never execute.

| Vocabulary | Meaning for one row |
| --- | --- |
| `requirement`, `together` | Give a predicate a stable ID and combine checks with AND. |
| `given`, `in-scenario`, `outside-scenario` | Require checks when the condition holds, the scenario matches or the scenario differs. |
| `status-matrix` | Match each case to its expected status or predicate in declared mode order. |
| `on-surface` | Limit a requirement to one probe surface. Bare flags must be true. |
| `replica-digests`, `followers-agree` | Check that all three digests are present and compare followers to the leader separately. |
| `fixed-metrics` | Check the series count, key count and agreement of the key sets. |
| `repository-observations`, `repository-checks` | Share measured fields and expected values across Specs 0017–0020. |

The 28 declarations yield **198 invariants and 341 required rows**. Axiom
requires one row per domain tuple. It rejects malformed or duplicate rows.
A failing row yields `:deny` with a witness, even if coverage is incomplete.
Otherwise missing tuples yield `:defer` and complete coverage yields
`:allow`. These checks cover only the declared cases. Repository metrics
such as `formal-counts` describe the manifest. The [formal suites](../formal/README.md)
establish their own results.

## Checking the migration

HomeKV `f7b9b22` (Axiom `b02cdee`), `1ccacd2` (Axiom `e6f2a30`), and the Spec
0022 native Common Lisp -> static `.edn` models (Axiom `46333045`) produce
byte-identical canonical data for every loaded declaration.
The Axiom canonical digest of the model vector in registry order is
`sha256:9117096de4a6b0677dbd0f7f90d750631002c538b081f5349196cf82068a30bc`.
Replaying the same 341 baseline observations through the controllers produces
identical `relations.edn` reports with all 28 relations allowed, and 30
relation tests pass with 615 assertions.

Run `bash symbolics/run test` from the repository root to exercise the
[relation tests](../tests/relation_test.lisp), design scenario controls, and
byte-for-byte `.lisp -> .edn` freshness via `symbolics/emit` across all 34
emitted artifacts (including all 27 `models/dsl/*.lisp -> models/*.edn` pairs).
To reproduce the model-vector digest, load the pinned engine and evaluate the
registry:

```bash
export AXIOM_ENGINE_DIR=$(mktemp -d)
git -C "${AXIOM_DIR:-../Axiom}" archive "$(sed -n 's/^pin=//p' symbolics/run)" |
  tar -x -C "$AXIOM_ENGINE_DIR"
sbcl --noinform --non-interactive --load symbolics/engine.lisp --load symbolics/models.lisp \
  --eval '(write-line (axc:digest (axv:seq->ax-vec
             (mapcar (function hkv-models:model) hkv-models:*models*))))'
```
