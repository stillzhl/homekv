# HomeKV observation contracts

Start with [WAL append and reopen](wal.axl). Its `:domains` cross four
faults with two append widths. Each of the eight rows must contain the
typed fields in `:observations`. For example, `REQ-M5-WAL-005/no-unacknowledged-suffix`
requires both the live and reopened log to equal the prior log after a
rejected append.

## Reading a relation

[The controller](../models.lisp) registers 28 relations. It reads
[architecture.edn](architecture.edn) as data and prepends
[contracts.axl](contracts.axl) to each of the 27 AXL models before
evaluating it in a fresh bounded AXL VM. Each `defrelation` defines a
schema and a list of invariants. Candidate observations always enter as strict
EDN and never execute.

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

HomeKV `f7b9b22` with Axiom `b02cdee` and the rewritten models with
Axiom `e6f2a30` produced byte-identical EDN for every loaded declaration.
The Axiom canonical digest of the model vector in registry order was
`sha256:9117096de4a6b0677dbd0f7f90d750631002c538b081f5349196cf82068a30bc`.
Replaying the same 341 baseline observations through both controllers
produced identical `relations.edn` reports with all 28 relations allowed.
Both versions passed 30 relation tests with 615 assertions.

Run `bash symbolics/run test` from the repository root to exercise the
[relation tests](../tests/relation_test.lisp). To reproduce the digest in
either checkout, load its pinned engine and evaluate the registry.

```bash
export AXIOM_ENGINE_DIR=$(mktemp -d)
git -C "${AXIOM_DIR:-../Axiom}" archive "$(sed -n 's/^pin=//p' symbolics/run)" |
  tar -x -C "$AXIOM_ENGINE_DIR"
sbcl --noinform --non-interactive --load symbolics/engine.lisp --load symbolics/models.lisp \
  --eval '(write-line (axc:digest (axv:seq->ax-vec
             (mapcar (function hkv-models:model) hkv-models:*models*))))'
```
