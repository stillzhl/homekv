# Spec 0008 — Rich Data Structures, Deterministic TTL, CAS, and Replicated Deduplication Design

- Status: Accepted
- Requirements: `requirements.md`
- Tracking issue: #115

## 1. Architecture and component boundaries

Spec 0008 introduces a pure, allocation-conscious, consensus-agnostic domain module **`src/data_model.rs`** (exported as `homekv::data_model`) containing all value representations, TTL logic, CAS evaluators, bounded idempotency deduplication, and `logical_bytes` accounting.

```text
Ingress / API layers (unchanged M2/gRPC in Spec 0008; v2/RESP in Specs 0009-0010)
  │
  ├── Local engine (`src/storage/shard_engine.rs`)
  │     └── Own `ShardData` per shard (`OwnerState` holds inline typed values)
  │
  └── Replicated engine (`src/raft.rs`)
        ├── Leader proposal: stamps monotonic `command_ts_ms` (`ProposalClock`)
        ├── Quorum WAL durability + commit (`src/raft_storage.rs`, unchanged M5 WAL)
        └── `HomeKvStateMachine::apply()`: executes `DataCommand` against `ShardData`
              ├── Evaluates TTL at `logical_clock_ms`
              ├── Checks `DedupTable` for `IdempotencyToken`
              ├── Mutates `DataValue` inline & updates `version` + `logical_bytes`
              └── Snapshot v2 (`SNAPSHOT_VERSION = 2`) persists full `ShardData`
```

### 1.1 Dependency firewall (`symbolics/models/architecture.edn`)
Per HomeKV's Axiom/Nomos boundary model:
- `src/data_model.rs` is a pure leaf crate module (`imports = #{}` with zero dependency on `raft`, `raft_storage`, `placement`, `network`, or async runtimes).
- When `M8-T1`/`M8-T2`/`M8-T3` land, `symbolics/models/architecture.edn` will be updated strictly in sync to add `data_model` to the allowed import sets of `raft` (`#{"data_model" "placement" "openraft"}`) and `storage`, keeping `raft_storage`, `raft_transport`, `placement`, and `honey_bees` strictly isolated (`REQ-DM-BASE-004`).

### 1.2 Deterministic simulation readiness (TigerBeetle Simulator / DST, `REQ-DM-BASE-006`)
Inspired by the TigerBeetle Simulator (`https://sim.tigerbeetle.com/`), Data Model v2 guarantees that all shard state transitions, clocks, randomness, and expiry sweeps are deterministically drivable inside a single-threaded discrete-event simulator without modifying production semantics:

```rust
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

pub struct SystemClock; // production wall clock wrapper
pub struct SimClock { /* AtomicU64 virtual milliseconds driven by discrete-event scheduler */ }

pub struct SeededRng(u64); // deterministic splitmix64/xorshift64* PRNG from a single u64 seed

impl ShardData {
    /// Canonical hash of bincode(self) via xxh3_64 for lockstep replica and seed-replay checks.
    pub fn state_digest(&self) -> u64 { ... }
}

pub struct ExpirySweeper;
impl ExpirySweeper {
    /// Pure step-able expired-key selector decoupled from Tokio timers.
    pub fn collect_expired(
        data: &ShardData,
        as_of_ts_ms: u64,
        max_batch: usize,
        rng: &mut SeededRng,
    ) -> Vec<Vec<u8>> { ... }
}
```

- **Time injection**: `ProposalClock` reads `now_ms` exclusively via `&dyn Clock`; `apply()`, `ShardData`, and `ShardEngine::execute_at(..., now_ms)` take explicit `u64` timestamps and make zero `SystemTime::now()` / `Instant::now()` calls.
- **Pure state digest**: Because `ShardData` uses only `BTreeMap`, `BTreeSet`, and `VecDeque`, any two replicas (or two runs of the same `u64` simulation seed) produce identical `ShardData::state_digest()` values at every transition and byte-identical Snapshot v2 images.
- **Event observability hooks**: Transition outcomes carry structured metadata (proposal `command_ts_ms`, committed `logical_clock_ms`, expirations, CAS `applied`/`version`, and `DedupTable` hit/conflict/eviction events) ready for a discrete-event multi-cluster DST runner and trace visualizer (`Spec 0011` / M6).

## 2. Canonical data structures and memory model

### 2.1 `TotalF64` and `SortedSet` (`REQ-DM-TYPE-008`)
Floating-point `f64` violates Rust's `Eq`/`Ord`/`Hash` contracts (`NaN != NaN`, `-0.0 == +0.0` with differing bit patterns). `TotalF64` enforces a canonical total order at construction:
```rust
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct TotalF64(u64);

impl TotalF64 {
    pub fn new(raw: f64) -> Result<Self, DataError> {
        if !raw.is_finite() {
            return Err(DataError::InvalidArgument("zset score must be finite".into()));
        }
        let normalized = if raw == 0.0 { 0.0_f64 } else { raw };
        // Canonical total-order float encoding via f64::total_cmp / IEEE-754 order-preserving bits,
        // or derive custom Ord/Eq delegating to f64::total_cmp after rejecting NaN/inf and -0.0.
        ...
    }
}
```
Specifically, storing the normalized `f64` (never `NaN`, never `±inf`, `-0.0` normalized to `+0.0`) inside `TotalF64(pub f64)` with `PartialEq`/`Eq` on `to_bits()`, `Hash` on `to_bits()`, and `Ord`/`PartialOrd` using `self.0.total_cmp(&other.0)` guarantees total, transitive ordering identical across all CPUs and identical after bincode round-trip.

`SortedSet` uses deterministic ordered dual indexing:
```rust
#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
pub struct SortedSet {
    scores: BTreeMap<Vec<u8>, TotalF64>,
    by_score: BTreeSet<(TotalF64, Vec<u8>)>,
}
```
- `ZSCORE` / `ZCARD` / membership update: $O(\log N)$ lookup in `scores`.
- `ZRANGE` / `ZREVRANGE` / `ZRANGEBYSCORE` / `ZRANK`: $O(\log N + K)$ ordered traversal or position lookup over `by_score`.
- Why `BTreeMap` + `BTreeSet` instead of `HashMap`? Because `HashMap` randomized `RandomState` per-node causes non-deterministic serialization byte order across replicas (`bincode::serialize` on `HashMap`), whereas `BTreeMap`/`BTreeSet` produce **canonical, byte-identical serialized `SnapshotImage` images** on every replica and satisfy `Eq` directly inside `install_snapshot`'s conflict check (`REQ-DM-BASE-003`, `REQ-DM-SNAP-003`).

### 2.2 `DataValue`, `EntryRecord`, and `ShardData` (`REQ-DM-TYPE-001..009`)
```rust
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum DataValue {
    Bytes(Vec<u8>),
    Int64(i64),
    Hash(BTreeMap<Vec<u8>, Vec<u8>>),
    List(VecDeque<Vec<u8>>),
    Set(BTreeSet<Vec<u8>>),
    ZSet(SortedSet),
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct EntryRecord {
    pub value: DataValue,
    pub version: u64,               // >= 1; increments +1 on each mutating state transition
    pub expires_at_ms: Option<u64>, // expired iff logical_clock_ms >= expires_at_ms
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
pub struct ShardData {
    pub logical_clock_ms: u64,
    pub entries: BTreeMap<Vec<u8>, EntryRecord>,
    pub dedup: DedupTable,
    pub logical_bytes: u64,
    pub limits: DataModelLimits,
}
```
Design invariants enforced structurally on every mutation and on snapshot decode (`validate_structural()`):
1. `EntryRecord::version >= 1` for every entry in `entries`.
2. Empty collections are never retained in `entries` (`Hash::is_empty()`, `List::is_empty()`, `Set::is_empty()`, `ZSet::is_empty()` trigger automatic key deletion, `REQ-DM-TYPE-009`).
3. `SortedSet::scores.len() == SortedSet::by_score.len()` and every `(member, score)` pair agrees bijectively.
4. `logical_bytes` equals the deterministic sum of key lengths + value payload bytes (e.g., `Bytes`: `val.len()`, `Int64`: `8`, `Hash`: `sum(k.len() + v.len())`, `List`: `sum(elem.len())`, `Set`: `sum(elem.len())`, `ZSet`: `sum(elem.len() + 8)`) plus `key.len()`, updated in $O(1)$ / $O(\Delta)$ on each mutation rather than rescanning the shard (`REQ-DM-BASE-005`).
5. Already-compatible M0–M5 behaviors: legacy `RaftCommand::Set`, `Delete`, `Batch`, `Initialize` map cleanly onto `Bytes` updates inside `ShardData` with `command_ts_ms = None` (or `0`, preserving `expires_at_ms = None` and deterministic `version` increment), and existing `StateMachineView::data: BTreeMap<Vec<u8>, Vec<u8>>` projects live `DataValue::Bytes` keys (excluding expired keys at `logical_clock_ms`) so every M3/M4/M5 test continues functioning unmodified (`REQ-DM-BASE-004`). `HomeKvStateMachine::view_v2()` exposes the complete `ShardData` + metrics view.

### 2.3 Configurable safety limits (`REQ-DM-TYPE-009`)
```rust
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct DataModelLimits {
    pub max_key_bytes: usize,              // default: 8 KiB
    pub max_value_bytes: usize,            // default: 16 MiB
    pub max_command_elements: usize,       // default: 10,000 items per batch/ZADD/HSET/RPUSH
    pub max_collection_elements: usize,    // default: 1_000_000 elements per collection
    pub max_dedup_entries: usize,          // default: 4_096 per shard
    pub max_dedup_response_bytes: usize,   // default: 2 MiB per shard
    pub max_dedup_clients: usize,          // default: 8_192 tracked client watermarks per shard
}
```
Inputs violating `max_key_bytes`, `max_value_bytes`, `max_command_elements`, or `max_collection_elements` return `DataError::LimitExceeded` deterministically before mutating live state.

## 3. Command, CAS, and TTL design

### 3.1 Commands & envelopes (`REQ-DM-TYPE-*`, `REQ-DM-CAS-*`, `REQ-DM-TTL-*`)
```rust
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum TtlSpec {
    Keep,
    Clear,
    RelativeMs(u64),
    AbsoluteMs(u64),
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum SetCondition {
    Always,
    IfAbsent,
    IfPresent,
    IfVersion(u64),
    IfValueEq(Vec<u8>),
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum DeleteCondition {
    Always,
    IfVersion(u64),
    IfValueEq(Vec<u8>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct IdempotencyToken {
    pub client_id: u64,
    pub seq_no: u64,
}
```
`RaftCommand` adds a typed v2 variant:
```rust
RaftCommand::Data {
    command_ts_ms: u64,
    token: Option<IdempotencyToken>,
    op: DataCommand,
}
RaftCommand::ExpireBatch {
    as_of_ts_ms: u64,
    keys: Vec<Vec<u8>>,
}
```
while preserving existing `Set`, `Delete`, `Batch`, `Initialize`, and `CatalogMutation` variants intact (`REQ-DM-BASE-004`). Notice `CATALOG_STATE_KEY` (`placement.rs`) continues operating exclusively via `CatalogMutation` / `Bytes`.

### 3.2 Proposal timestamping & deterministic TTL apply (`REQ-DM-TTL-001..006`)
1. **Leader stamper (`ProposalClock`)**:
   Each shard runtime maintains `last_stamped_ts_ms: AtomicU64`, initialized upon leadership gain or node open to `max(state_machine.logical_clock_ms().await, system_now_ms())`.
   Every write call stamps `command_ts_ms` via atomic `fetch_max`:
   ```rust
   let wall = system_now_ms();
   // Guarantee strict monotonicity >= prior stamps and logical_clock_ms
   let command_ts_ms = self.proposal_clock.tick(wall, state_machine.logical_clock_ms_hint());
   ```
2. **State-machine `apply()`**:
   - First: `data.logical_clock_ms = data.logical_clock_ms.max(command_ts_ms);`.
   - Next: if targeting `key`, check if `entries.get(&key)` has `expires_at_ms.is_some_and(|exp| data.logical_clock_ms >= exp)`. If expired, lazily remove it and update `logical_bytes` + `metrics.lazy_expirations += 1` **before** evaluating `SetCondition` / `DeleteCondition` / `WrongType` / `INCR`.
   - When computing a new `expires_at_ms`:
     - `RelativeMs(0)`: immediate expiry (do not store new entry / delete if replacing).
     - `RelativeMs(delta)`: `command_ts_ms.saturating_add(delta)`.
     - `AbsoluteMs(ts)`: if `ts <= command_ts_ms`, immediate expiry; else `Some(ts)`.
   - Notice: follower replicas never consult `SystemTime::now()` during `apply()`. Replay, catch-up, and snapshot install derive the exact same `logical_clock_ms` and expiration decisions (`REQ-DM-BASE-003`, `REQ-DM-TTL-006`).

### 3.3 Linearizable read-time expiration barrier (`REQ-DM-TTL-002`)
Under concurrent reads on a key that has `expires_at_ms = Some(exp)`:
```text
Client read (after ensure_linearizable())
   │
   ▼
Read lock `StateMachine` at `logical_clock_ms`:
  ├─ Key missing -> return None / absent
  ├─ logical_clock_ms >= exp -> return None / absent (already logically expired)
  ├─ leader_clock_ms < exp -> return live value (fresh & linearizable)
  └─ leader_clock_ms >= exp > logical_clock_ms (expired in wall time, clock not yet committed!)
       │
       ▼ (drop read lock; commit synchronous barrier through leader Raft)
     raft.client_write(RaftCommand::ExpireBatch {
         as_of_ts_ms: proposal_clock.stamp(), // guaranteed >= exp
         keys: vec![key],
     }).await?
       │
       ▼
     Re-read `StateMachine` under read lock -> return post-barrier state (absent unless an
     interleaved write refreshed the key after exp, in which case return that linearized write!)
```
Why this eliminates zombie reads completely:
- Even if a leader crashes 1 millisecond after returning `None` for an expired read, `ExpireBatch` already committed `logical_clock_ms >= exp` and removed the key across a quorum WAL before returning `None`. A newly elected leader inherits `logical_clock_ms >= exp` (and initialized stamper `>= exp`), so no subsequent linearizable read on any leader can observe the key as alive again!
- Note also: `HomeKvStateMachine::get()` for simple `Bytes` keys (`Spec 0005` internal helper) remains available while linearizable ingress handlers invoke `get_with_expiry_barrier(...)` or `read_data(...)` cleanly.

### 3.4 Active background expiry sweep (`REQ-DM-TTL-005`)
A lightweight periodic task on active shard leaders scans up to `N` keys (bounded cursor sweep, e.g., `64` sampled keys per tick) checking `expires_at_ms <= Some(leader_now_ms)` and submits `RaftCommand::ExpireBatch { as_of_ts_ms, keys }` only for expired keys. Inside `apply()`, each key in `keys` is evicted **only if** it currently exists and `entry.is_expired(data.logical_clock_ms)` holds (protecting concurrent writes that extended the key's TTL).

## 4. Replicated bounded idempotency deduplication (`REQ-DM-DEDUP-001..005`)

### 4.1 Deterministic `DedupTable` layout
To satisfy `Eq`, canonical serialization, determinism, and strict memory bounds without `HashMap`:
```rust
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct DedupEntry {
    pub seq_ordinal: u64,        // monotonic arrival counter inside DedupTable
    pub client_id: u64,
    pub seq_no: u64,
    pub command_hash: u64,       // XXH3_64 of canonical DataCommand payload
    pub response: DataResponse,
    pub response_bytes: usize,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
pub struct DedupTable {
    pub next_ordinal: u64,
    pub total_response_bytes: usize,
    pub active: BTreeMap<(u64, u64), DedupEntry>,           // (client_id, seq_no) -> entry
    pub fifo: BTreeMap<u64, (u64, u64)>,                    // seq_ordinal -> (client_id, seq_no)
    pub evicted_watermark: BTreeMap<u64, (u64, u64)>,       // client_id -> (max_evicted_seq, last_ordinal)
    pub watermark_fifo: BTreeMap<u64, u64>,                 // last_ordinal -> client_id
}
```
Every state transition is $O(\log C)$ deterministic:
1. **Command hash (`command_hash`)**: Computed deterministically by serializing `op: &DataCommand` with `bincode` and hashing via `xxh3_64` — independent of `command_ts_ms` so leader failovers/retries with a newer stamped timestamp still produce the exact same `command_hash`.
2. **Lookup on apply**:
   - Check `active.get(&(client_id, seq_no))`:
     - Hit with matching `command_hash` -> return `entry.response.clone()`, increment `metrics.dedup_hits += 1`. No state mutation occurs.
     - Hit with mismatched `command_hash` -> return `Err(DataError::IdempotencyConflict)` / response variant without mutating state, increment `metrics.dedup_conflicts += 1`.
   - Else check `evicted_watermark.get(&client_id)`:
     - If `seq_no <= max_evicted_seq` -> return `IdempotencyWindowExpired`, increment `metrics.dedup_window_expired += 1`.
   - Otherwise execute `op` normally.
3. **Record & deterministic eviction**:
   - Deterministic committed command outcomes (including domain rejections such as `WrongType`, `IntegerOverflow`, and `MutationResult { applied: false, .. }`) are cached so retries observe identical responses; `IdempotencyConflict` and `IdempotencyWindowExpired` rejections are returned directly without overwriting existing entries.
   - `DedupTable::insert()` computes the response payload size `response_bytes`. If `response_bytes <= max_dedup_response_bytes`, it evicts oldest `fifo` entries while `active.len() >= max_dedup_entries || total_response_bytes + response_bytes > max_dedup_response_bytes` (updating `evicted_watermark[client_id]` to `max(old, evicted.seq_no)`) before inserting. If a single oversized response exceeds `max_dedup_response_bytes`, it updates `evicted_watermark[client_id] = max(old, seq_no)` directly so memory stays strictly bounded (`<= max_dedup_response_bytes`) while never allowing silent double-execution on retry (`REQ-DM-DEDUP-005`).
   - When `evicted_watermark.len() > max_dedup_clients`, the oldest `watermark_fifo` client entry is evicted, keeping total client watermark metadata strictly bounded (`<= max_dedup_clients`, default `8,192`).

## 5. Snapshot v2 wire layout and upgrade (`REQ-DM-SNAP-001..003`)

Existing `SnapshotImage` (`SNAPSHOT_VERSION = 1`) serializes inside:
```text
MAGIC 8B "HKVSNAP1" | LEN u64 LE | CRC u64 LE (xxh3_64(payload)) | bincode(SnapshotImage)
```
Spec 0008 keeps the outer `HKVSNAP1` framing (`encode_snapshot` / `decode_snapshot` header checks unchanged) and defines:
```rust
const SNAPSHOT_VERSION_V1: u16 = 1;
const SNAPSHOT_VERSION_V2: u16 = 2;
```
- **Encode (`build_snapshot`)**: writes `SnapshotImageV2 { format_version: 2, shard_id, last_applied, membership, data: ShardData }`.
- **Decode (`decode_snapshot`)**: reads the outer `HKVSNAP1` header & verifies CRC (`REQ-M5-COR-001`). Peeks `format_version: u16` (first 2 bytes of `bincode` struct payload):
  - `1`: deserializes legacy `SnapshotImageV1` (`BTreeMap<Vec<u8>, Vec<u8>>`), checks exact trailing consumption, and deterministically upgrades to `ShardData` (`DataValue::Bytes`, `version: 1`, `expires_at_ms: None`, `logical_clock_ms: 0`, empty `DedupTable`).
  - `2`: deserializes `SnapshotImageV2`, checks exact trailing consumption, and runs `data.validate_structural()` (failing closed on `version == 0`, empty collections, unnormalized/non-finite floats, mismatched `SortedSet` indices, mismatched `logical_bytes`, or over-cap `DedupTable`).
  - Any other version: fails closed with `StorageError`.
- **`install_snapshot` & Axiom AST proof**: Notice `HomeKvStateMachine::install_snapshot` only interacts with `image.last_applied`, `image.membership`, `image.data: ShardData`, and `decode_snapshot(&bytes)`. Its four extracted binary comparison guards and method structure (`symbolics/probes/structure/examples/admission.rs`) remain **100% preserved**. Only the `symbolics/probes/corruption.rs` helper wire struct (which previously deserialized v1 directly when building an artificial structural-corruption test case) will be updated cleanly alongside `M8-T3`.

## 6. Local `ShardEngine` integration (`REQ-DM-BASE-005`)

In `src/storage/shard_engine.rs`, each shard worker (`OwnerState`) replaces `HashMap<Vec<u8>, Vec<u8>>` with `ShardData` (without idempotency dedup overhead for purely local engine calls, or honoring the exact `DataCommand` / TTL / CAS / `logical_bytes` operations). `put`, `get`, `delete`, `apply_batch` remain unchanged wrappers around `DataCommand::Set` / `Get` / `Delete`, while new `execute(&self, command)` methods expose the full Data Model v2 surface to `M1`-style local tests and future protocol adapters.

## 7. Observability (`REQ-DM-OPS-001..002`)

```rust
#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
pub struct DataModelMetricsSnapshot {
    pub keys_bytes: u64,
    pub keys_int64: u64,
    pub keys_hash: u64,
    pub keys_list: u64,
    pub keys_set: u64,
    pub keys_zset: u64,
    pub logical_bytes: u64,
    pub logical_clock_ms: u64,
    pub lazy_expirations: u64,
    pub active_expirations: u64,
    pub cas_attempts: u64,
    pub cas_succeeded: u64,
    pub cas_rejected: u64,
    pub wrong_type_errors: u64,
    pub overflow_errors: u64,
    pub limit_exceeded_errors: u64,
    pub dedup_entries: u64,
    pub dedup_bytes: u64,
    pub dedup_hits: u64,
    pub dedup_conflicts: u64,
    pub dedup_window_expired: u64,
    pub dedup_evictions: u64,
}
```
All fields are fixed-cardinality scalar gauges/counters per shard/group (`REQ-DM-OPS-002`).

## 8. Alternatives considered

- **Follower wall-clock TTL during `apply()`**: Rejected. Clock skew between leader and followers produces divergent states after expiration, violating `REQ-DUR-003` and Axiom's deterministic state-machine assumption (`apply-agreement`).
- **Storing collections as serialized blobs inside `BTreeMap<Vec<u8>, Vec<u8>>`**: Rejected. Turns $O(1)$/`O(log N)` hash/set/zset field edits into $O(N)$ encode+decode amplification (`REQ-PERF-004`).
- **Using `HashMap`/`HashSet` inside `ShardData`**: Rejected for replicated state. Per-process SipHash keys break deterministic snapshot bytes and `image.data == state.data` equality checks.
- **Unbounded client idempotency log**: Rejected. Unbounded memory growth across ephemeral clients violates `REQ-OPS-003` and `REQ-DM-DEDUP-005`.

## 9. Requirement traceability

| Requirements | Design section | Mechanism |
|---|---|---|
| `REQ-DM-BASE-001..006` | §1, §1.2, §2, §6 | Pure leaf `src/data_model.rs`, DST `Clock`/`SeededRng`/`state_digest`/`ExpirySweeper`, inline shard state, deterministic `apply()`, `architecture.edn` |
| `REQ-DM-TYPE-001..009` | §2.1–§2.3 | `TotalF64`, `SortedSet`, `DataValue`, `EntryRecord`, auto empty cleanup, `DataModelLimits` |
| `REQ-DM-TTL-001..006` | §3.2–§3.4 | `ProposalClock`, `logical_clock_ms`, synchronous `ExpireBatch` read barrier, bounded sweep |
| `REQ-DM-CAS-001..004` | §3.1–§3.2 | Post-expiry `SetCondition`/`DeleteCondition`, monotonic `version`, `MutationResult` |
| `REQ-DM-DEDUP-001..005` | §4.1 | Bounded `DedupTable` (`active`, `fifo`, `evicted_watermark`), canonical `command_hash` |
| `REQ-DM-SNAP-001..003` | §5 | `SNAPSHOT_VERSION = 2`, v1 upgrade, `validate_structural()`, `install_snapshot` AST preserved |
| `REQ-DM-OPS-001..002` | §7 | Fixed-cardinality `DataModelMetricsSnapshot` |
