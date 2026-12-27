# Verification plan

Status **Draft**. Run all scenario checks, the relation self-tests, live Z3
with the pinned version, and the full gate against the committed candidate.
Test missing, duplicate, stale and inconsistent evidence. Verify proof and
relation coverage independently. Preserve all four existing requirement pins.
No production implementation or external model review is claimed.

## Before candidate admission

- `bash symbolics/run test` passed 30 relation tests with 615 assertions and
  four initial conditional-key fixture tests. The expanded five-test suite
  also passed through both Axiom CLI entry points. It changed each
  transition in 14 ways, tried both incorrect starting states and
  independently removed and duplicated each row.
- `bash symbolics/run design` checked 36 scenarios across 12 families.
  The finite system deferred without a candidate as required.
- The original and rewritten definitions produced byte-identical canonical
  forms for 28 relation models. Replaying the baseline's 341 observations
  against both sets of definitions produced identical results.
- The separate Spec 0009 supervised pilot rejected its stale tree pin on
  the unchanged baseline and the rewrite. The historical pin remains intact.

## Candidate admission

Use the commit ID from the private branch as the argument to
`bash symbolics/run gate` in both the original and new controller checkouts.
Keep each resulting evidence directory separate. Inspect the new
`review.md` and replay the evidence with `bash symbolics/run replay DIR`.
The generated decision binds the exact commit and tree. Check changes to
the evidence on copies and retain the original directory for review.
