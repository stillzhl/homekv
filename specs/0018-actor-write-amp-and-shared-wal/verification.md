# Spec 0018 — Verification

- Status: Draft
- Requirements: [`requirements.md`](requirements.md)
- Design: [`design.md`](design.md)
- Tasks: [`tasks.md`](tasks.md)

## Review-Gate Status

- **Wave 1 (Spec + Axiom `.axl` Modeling First)**: Complete and machine-validated. Zero `src/` or `tests/` edits made.
- **Wave 2 (Claude Opus 5.5 Review Gate)**: **PENDING** (`[ ]` unchecked in [`tasks.md`](tasks.md)). Wave 2 review `#200` returned `REQUEST_CHANGES` from fallback model `gemini-flash-worker-agy` (after `claude-opus-5-5-high` hit `generic::resource_exhausted`); all `#200` findings were resolved in Wave 3 Step 0 below prior to editing `src/`.

## Requirement-to-Verification Matrix

| Requirement | Planned Verification Mechanism | Status |
| --- | --- | --- |
| `REQ-WA-001` | `EphemeralMemoryStore` unit tests (`tellus::persistence_tests::{event_store_contract, snapshot_store_contract, snapshot_with_event_tail}`, prefix drain, snap-ahead/behind reject, empty-stream append, `u64::MAX` read, cap shrink) | Pending (Wave 3) |
| `REQ-WA-002` | Slot-reference 2-phase commit tests (local empty WAL commit, acked-sibling empty wire commit, lagging-sibling full bytes, single-voter full bytes, coordinator empty branch, empty-hint promote/idempotent-noop-lease-extend-and-ooo-drain/unknown-ignore, no tombstone decode) | Pending (Wave 3) |
| `REQ-WA-003` | Slim `LinearizableKeyState` + `FxHashMap<Box<[u8]>, ...>` tests (resting `pending_accepted.is_none()`, `committed_slot.is_zero()` default reconstruction, `accepted_slot` parity, bit-for-bit `state_digest()` and `ShardReplicaSnapshot` parity) | Pending (Wave 3) |
| `REQ-WA-004` | Unified `Arc<RwLock<ShardData>>` backing tests (zero second clone, `AcqRel`+RAII seqlock guard, `ShardDurableState::clone()` isolation, `reset_and_clear`/passivation detach, Bodega lease + `LocalOne` + seqlock tests) | Pending (Wave 3) |
| `REQ-WA-005` | `ActorWalLayout::SharedLog` tests (single `write_all` + single `sync_data()`, `0` `meta.bin` renames, per-segment `RegisterStream`, `gc_floor.bin` + snapshot-gated sealed GC, leader atomicity + truncate-on-failure, R3 torn-tail vs fail-closed hygiene matrix, `hkvwal --engine actor inspect|verify` 0-mutation test, `--actor_wal_mode` CLI tests) | Pending (Wave 3) |
| `REQ-WA-006` | `symbolics/run gate` (`25/25` `:allow` + new 26th probe, `72/72` Z3), `0` diff across `16` `architecture.edn` modules & `4` pinned `requirements.md` blobs & `14` benchmark JSONs, `Cargo.lock == 330`, `0` `parking_lot`, metrics `24`/`24`/`33`/`61`/`31`, `docs/roadmap.md` `6x` `— \`Verified\`` | Pending (Wave 4) |

## Wave 3 Step 0 Patched Axiom `.axl` Meta-Harness Validation

- Files:
  - `symbolics/axl/actor_write_amp_defer.axl` (`44,028` bytes)
  - `symbolics/axl/actor_write_amp_deny.axl` (`52,247` bytes)
  - `symbolics/axl/actor_write_amp_allow.axl` (`51,132` bytes)
- Shared macro `(defmacro defactor-write-amp-harness [pid events] ...)`:
  - **Byte-for-byte identical** across all 3 files: `43,384` bytes
  - **SHA-256**: `4a224ffe8e66e52153d6c73311143bc9964854476b89deac4624df5ac3de5711`
- Tool: `/home/antigravity/stillzhl/Axiom/.cache/cl-out/bin/axiom`

| Command | Input | Exit Code | Key Output |
| --- | --- | --- | --- |
| `axiom validate --format json` | `actor_write_amp_defer.axl` | `0` | `valid?: true` |
| `axiom validate --format json` | `actor_write_amp_deny.axl` | `0` | `valid?: true` |
| `axiom validate --format json` | `actor_write_amp_allow.axl` | `0` | `valid?: true` |
| `axiom evaluate --format json` | `actor_write_amp_defer.axl` | `3` | `verdict: "defer"`, `decision/id: "sha256:4447e9372b3fe8c507804f76116c860964b80012452660c29f29c8f571ba05e2"`, `ev-claim-untrusted` quarantined |
| `axiom agent-gate --format json` | `actor_write_amp_defer.axl` | `3` | `verdict: "defer"`, `11` blocking obligations (incl. `ob-actor-write-amp-verification-complete`) |
| `axiom next --format json` | `actor_write_amp_defer.axl` | `0` | `eligible: ["T1-ephemeral-memory-store"]`, `waiting: ["T2-...", "T3-...", "T4-...", "T5-..."]` |
| `axiom evaluate --format json` | `actor_write_amp_deny.axl` | `2` | `verdict: "deny"`, `decision/id: "sha256:cfe4cadcbd0c98a10e5493d8c8d3dc61d8eb26e85178ce5df64fd2121c7d6adb"` |
| `axiom agent-gate --format json` | `actor_write_amp_deny.axl` | `2` | `verdict: "deny"`, `10` blocking obligations (5 invariant obligations + test/FM obligations) |
| `axiom evaluate --format json` | `actor_write_amp_allow.axl` | `0` | `verdict: "allow"`, `decision/id: "sha256:5c0b9b3a6af9b8e4591e24f62966fb3121884e85addfa55ade6ecc5bf22f71cd"` |
| `axiom agent-gate --format json` | `actor_write_amp_allow.axl` | `0` | `verdict: "allow"`, `0` blocking obligations |
| `axiom query` (`[:actor-write-amp-verification-complete "spec-0018"]`) | `actor_write_amp_allow.axl` | `0` | `query/truth: "satisfied"`, `1` match |

### `axiom query` Proof-Tree Summary on `actor_write_amp_deny.axl` (All 5 Predicates, `46` Matches Total)

| Predicate | Matches | Verified `proof/rule` Derivations (`id`) |
| --- | --- | --- |
| `:ephemeral-store-unbounded-event-retention` | `5` | `es-v-drain` (`es-bad-retain-and-cap`), `es-v-snap-ahead` (`es-bad-snap-ahead`), `es-v-reject-valid` (`es-bad-reject-valid`), `es-v-cap` (`es-bad-retain-and-cap`), `es-v-shrink-flag` (`es-bad-retain-and-cap`) |
| `:duplicate-commit-value-serialization` | `7` | `sr-v-dup-local` (`sr-bad-local-dup`), `sr-v-dup-acked` (`sr-bad-acked-dup`), `sr-v-tombstone` (`sr-bad-tombstone`), `sr-v-unknown-hint` (`sr-bad-tombstone`), `sr-v-noop-lease` (`sr-bad-tombstone`), `sr-v-coord-branch` (`sr-bad-tombstone`), `sr-v-noop-precond` (`sr-bad-precond`) |
| `:redundant-replica-memory-clones` | `10` | `ml-v-pending`, `ml-v-dup-state`, `ml-v-key-map`, `ml-v-lin-map`, `ml-v-digest` (`ml-bad-resting-and-maps`); `ml-v-second-clone`, `ml-v-clone-alias`, `ml-v-clear-leak`, `ml-v-data-model`, `ml-v-seqlock` (`ml-bad-second-clone`) |
| `:shared-wal-corruption-or-torn-tail-violation` | `11` | `sw-v-zero-body`, `sw-v-batch-nosync` (`sw-bad-zero-body-and-sync`); `sw-v-hygiene-accepted` (`sw-bad-hygiene-accept`); `sw-v-sealed-torn` (`sw-bad-sealed-torn`); `sw-v-meta-storm`, `sw-v-multi-sync`, `sw-v-gc` (`sw-bad-storm-and-sync`); `sw-v-cksum-accepted`, `sw-v-seq-accepted`, `sw-v-snap-accepted`, `sw-v-inspect-mut` (`sw-bad-corrupt-accept`) |
| `:broken-per-stream-backward-compat` | `13` | `cb-v-default`, `cb-v-autodetect`, `cb-v-cli`, `cb-v-schema`, `cb-v-lock`, `cb-v-pl`, `cb-v-arch`, `cb-v-pinned`, `cb-v-roadmap`, `cb-v-probes`, `cb-v-z3`, `cb-v-metrics`, `cb-v-vopr` (`cb-bad-compat-drift`) |

## Honest Disclosures

- `symbolics/axl/actor_write_amp_allow.axl` currently holds **target architecture witness facts** (modeling contract validation only). Wave 4 (`T5`) must replace/verify those against real Rust test, recovery, and `hkvwal` outputs before marking Spec 0018 `Verified`.
- Wave 2 review `#200` was executed by `gemini-flash-worker-agy` (fallback after `claude-opus-5-5-high` hit `generic::resource_exhausted`); the global **Claude Opus 5.5** review gate remains honestly unchecked (`[ ]`).
- Removing per-batch `meta.bin` in `SharedLog` eliminates per-append fsync/rename amplification, which means whole-frame acked-tail loss beyond `snapshot.next_seq_no` is undetectable without external checksums/metadata.
- Passing `.axl` evaluations check declared obligations over finite trace facts; they do not establish universal formal proof of arbitrary executions.
