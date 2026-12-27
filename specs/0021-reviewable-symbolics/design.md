# Design

Keep the existing trusted controller, immutable Git export, pinned Z3,
formal declaration manifest and probe-backed relations. The Axiom v2
finite-system obligation adds a second view of conditional mutations. A
one-key, byte-value model has three states (absent, Alice, Bob) and four
inputs (claim if absent, replace if present, delete if Alice, read). Every
pair specifies both the reply and next projected state. Epochs, other data
types, expiry, concurrency and arbitrary values require different checks.
Keep samples and predicted transitions separate.

Organize the evidence by stable operation and requirement IDs. The C4
context names external callers, the container view distinguishes the
execution boundaries, and component mappings locate the implementation
and observations. Diagrams and tables consume checked results and have no
decision authority. The actor witness remains a symbolic existence claim.
The Rust probe, the finite projection and the solver answer different questions.
