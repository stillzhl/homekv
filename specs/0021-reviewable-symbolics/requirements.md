# 0021 — Reviewable HomeKV symbolics

Status **Draft**. Scope is the verification layer. No database behavior,
protected Rust implementation, protocol or historical requirement is changed.

- **REQ-SYM-001** Use the merged Axiom revision for local and CI checks.
  Keep all existing relation obligations, formal IDs, negatives and baseline
  requirement pins. Report observations independently of solver results.
- **REQ-SYM-002** Give reviewers reusable HomeKV vocabulary and an inventory
  of states, operations, requirements, decision sources and component owners.
  Derive coverage counts from the executed declarations.
- **REQ-SYM-003** Validate the design scenarios and check each expected
  allow, deny or defer. Inputs must never assert a derived fact.
- **REQ-SYM-004** Require an ordered, state-connected actor failover example.
  An initial-state assignment cannot demonstrate recovery. Explain the
  precise safety statement behind each broad historical theorem name.
- **REQ-SYM-005** Check a closed finite projection of Spec 0008 CAS behavior
  against independent Rust observations. Fail closed on missing or wrong
  pairs. Show at least one required and one forbidden path.
- **REQ-SYM-006** Provide a reproducible human review and machine index
  with explicit model boundaries. A source link or a scenario fixture
  cannot by itself admit a candidate.
