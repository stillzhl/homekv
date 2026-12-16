# Spec 0008 — Rich Data Structures, Deterministic TTL, CAS, and Replicated Deduplication Requirements

- Status: Accepted
- Parent: `specs/0001-homekv-v1/requirements.md`
- Depends on: Verified Spec 0003, Verified Spec 0005, Verified Spec 0006, Verified Spec 0007
- Tracking issue: #115

## 1. Purpose

HomeKV v1 (`Spec 0001`–`0007`) proved single-shard and 1,024-shard Raft replication, linearizable reads, segmented WAL durability, group commit, and fail-closed snapshot/corruption recovery over raw `BTreeMap<Vec<u8>, Vec<u8>>` / `HashMap<Vec<u8>, Vec<u8>>` byte entries. While foundational for correctness, raw byte KV entries lack native counters, structured collections, time-to-live expiration, optimistic compare-and-set (CAS), and safe replicated retry semantics for non-idempotent mutations (`REQ-RETRY-003`).

**Spec 0008** defines **HomeKV Data Model v2** across both the local shard engine (`Spec 0003`) and replicated Raft state machines (`Spec 0005`–`0007`), delivering:

1. **Native typed entries (`Bytes`, `Int64`, `Hash`, `List`, `Set`, `ZSet`)** stored inline under shard ownership without double-serialization on hot paths.
2. **Deterministic consensus TTL** using leader-stamped monotonic `command_ts_ms` and a linearizable read-time expiration barrier so expired keys never resurrect on lagging replicas or across restarts.
3. **Optimistic conditional mutations (CAS)** backed by monotonic per-key `version` tags and value predicates.
4. **Replicated bounded idempotency deduplication** per shard so retrying non-idempotent commands (`CAS`, `INCR`, `LPOP`, `RPOP`, `GETSET`) after network drops or leader failover executes at-most-once within a bounded window (`REQ-RETRY-003`).
5. **Snapshot v2 integrity** with seamless v1 read-upgrade and full preservation of Verified M0–M5 consistency, durability, and Axiom/Nomos proof obligations.

Downstream wire protocols, client SDKs, RESP3 compatibility, gRPC/HTTP extensions, and `hkvctl` UX (`Specs 0009`–`0010`) build directly on Spec 0008 without re-specifying replication or storage semantics.

## 2. Inherited contract and scope

**REQ-DM-BASE-001** — All Data Model v2 commands routed through replicated shards MUST preserve the Verified M3/M5 linearizability and write acknowledgement boundary: quorum-flushed Raft WAL persistence plus local leader apply before acknowledgement (`REQ-CONS-001`, `REQ-DUR-005`, `REQ-M5-BASE-001`).

**REQ-DM-BASE-002** — Every key (`Bytes`, `Int64`, or collection) MUST belong to one logical shard (`XXH3_64(key) & 1023`), and all operations MUST remain atomic within that single shard. Cross-shard transactions remain out of scope (`REQ-DATA-004`, `REQ-DATA-005`, `REQ-SHARD-005`).

**REQ-DM-BASE-003** — State-machine application (`apply()`) MUST remain a pure deterministic function of `(prior_state, RaftCommand)`. `apply()` MUST NOT read follower/local wall clocks, random number generators, environment state, or non-deterministic hash iteration order (`REQ-DUR-003`).

**REQ-DM-BASE-004** — All Verified M0–M5 regression gates, existing raw `Bytes` `Set`/`Delete`/`Batch`/`Initialize` behaviors, and placement catalog commands MUST remain green and unweakened (`REQ-M5-BASE-004`).

**REQ-DM-BASE-005** — Typed collections MUST execute inline on shard-owned data without copying whole-shard state on mutation and MUST maintain accurate, deterministic `logical_bytes` accounting (`REQ-PERF-003`, `REQ-PERF-004`).

**REQ-DM-BASE-006** — **Deterministic simulation readiness (TigerBeetle Simulator / DST compatibility)**: Data Model v2 core logic (`src/data_model.rs`), proposal timestamping (`ProposalClock`), read-time expiry barrier selection, and active expiry selection MUST support fully deterministic discrete-event simulation across single or multi-cluster topologies:
- time reads MUST go through an injectable clock abstraction (`Clock` trait / explicit `now_ms: u64`) with zero bare `SystemTime::now()` or `Instant::now()` calls inside `data_model` or `apply()`;
- randomized sampling and simulated workloads MUST accept an explicit seeded PRNG (`u64` seed; zero ambient `thread_rng()`);
- `ShardData` MUST derive solely from canonical ordered collections (`BTreeMap`/`BTreeSet`/`VecDeque`) and expose a canonical `ShardData::state_digest() -> u64` (`xxh3_64`) for lockstep cross-replica comparison and seed-replay verification;
- background expiry selection (`ExpirySweeper::collect_expired`) MUST expose a pure step-able selector separated from async Tokio timers so a deterministic single-threaded cluster simulator can advance virtual clocks, inject network/disk faults, and replay failures identically from a single `u64` seed.

## 3. Unified entry model and rich data types

**REQ-DM-TYPE-001** — Every live key stores a uniform `EntryRecord { value: DataValue, version: u64, expires_at_ms: Option<u64> }`:
- Creating a new key (or recreating an absent or expired key) initializes `version` to `1` (`version >= 1` invariant for all live keys), and every mutating transition that updates an existing entry's value or expiration metadata strictly increments `version` by `+1`.
- Reads and failed or no-op conditional checks MUST NOT advance `version`.

**REQ-DM-TYPE-002** — Runtime type safety:
- Every key has exactly one active `DataValue` variant at a time (`Bytes`, `Int64`, `Hash`, `List`, `Set`, `ZSet`).
- Operating on a key with an incompatible type command (e.g., `HSET` on a `List`, `INCR` on a `Hash`, `INCR` on non-integer `Bytes`) MUST fail deterministically with `DataError::WrongType` and MUST leave value, `version`, and TTL unchanged.
- Explicit cross-type key replacement/removal via `SET`, `GETSET`, or `DEL` succeeds regardless of prior type.

**REQ-DM-TYPE-003** — **Bytes / String** (`DataValue::Bytes(Vec<u8>)`):
- MUST support `GET`, `GET_WITH_META` (value, version, `expires_at_ms`), `SET` (with condition & TTL options), `GETSET`, `APPEND` (concatenates suffix bytes; creates `Bytes` if absent), `STRLEN`, `DEL` (with condition), `EXISTS`, and `TYPE`.

**REQ-DM-TYPE-004** — **Atomic Counter** (`DataValue::Int64(i64)`):
- MUST store a native signed 64-bit integer without string parsing on every increment after creation and support `INCR`, `DECR`, `INCRBY(delta: i64)`, and `DECRBY(delta: i64)`.
- If absent (or expired), initializes from `0` and applies `delta`. If holding `DataValue::Bytes`, parses canonical signed ASCII base-10 integer bytes (no leading or trailing whitespace) and promotes the entry deterministically to `DataValue::Int64`, returning `DataError::WrongType` on collections or unparseable bytes.
- Signed overflow/underflow (`checked_add` / `checked_sub` returning `None`) MUST fail deterministically with `DataError::IntegerOverflow` without mutating state.

**REQ-DM-TYPE-005** — **Hash / Map** (`DataValue::Hash`):
- MUST support `HSET` (single or multi field-value pairs, returning count of newly inserted fields), `HGET`, `HMGET`, `HDEL` (returns removed field count), `HGETALL` (returning entries in deterministic lexicographic `field` byte order), `HLEN`, `HEXISTS`, and `HINCRBY(field, delta: i64)` (checked arithmetic; fails with `IntegerOverflow` or invalid integer field error cleanly).

**REQ-DM-TYPE-006** — **List / Deque** (`DataValue::List`):
- MUST support $O(1)$ amortized head/tail operations `LPUSH`, `RPUSH`, `LPOP(count)`, `RPOP(count)`, indexed read `LINDEX(index: i64)`, slice `LRANGE(start: i64, stop: i64)` (supporting negative indices matching standard Redis deque indexing), and `LLEN`.

**REQ-DM-TYPE-007** — **Set** (`DataValue::Set`):
- MUST support `SADD` (returns newly added member count), `SREM` (returns removed member count), `SISMEMBER`, `SMEMBERS` (returning members in deterministic lexicographic byte order), and `SCARD`.

**REQ-DM-TYPE-008** — **Sorted Set / ZSet** (`DataValue::ZSet`):
- Scores MUST wrap `f64` in `TotalF64`: rejects `NaN` and non-finite `±inf` with `DataError::InvalidArgument("score must be finite")`, normalizes `-0.0` to `+0.0`, and establishes a strict total order (`score`, `member`).
- MUST support `ZADD` (supporting `NX`, `XX`, `GT`, `LT`, `CH` modifiers; `NX` and `XX` are mutually exclusive -> `InvalidArgument`, `GT`/`LT` require `XX` or apply only to updates consistently without updating new inserts unless allowed -> reject impossible flag combinations explicitly with `InvalidArgument`), `ZINCRBY` (rejecting non-finite resulting scores), `ZREM`, `ZSCORE`, `ZRANK` / `ZREVRANK`, `ZRANGE` / `ZREVRANGE` (by inclusive rank bounds), `ZRANGEBYSCORE` / `ZREVRANGEBYSCORE`, and `ZCARD`.

**REQ-DM-TYPE-009** — **Container lifecycle and bounds**:
- When a mutation empties a `Hash`, `List`, `Set`, or `ZSet`, the parent key MUST be removed automatically from the shard map (`EXISTS == false`, freeing metadata and `logical_bytes`).
- Single-command element counts and per-key/per-element payload sizes MUST respect configurable bounded caps so malformed oversized inputs fail closed with `DataError::LimitExceeded` before OOM.

## 4. Deterministic consensus TTL

**REQ-DM-TTL-001** — Leader-stamped monotonic timestamp:
- Every replicated `RaftCommand` envelope carrying or triggering time-aware mutations carries `command_ts_ms: u64` stamped by the authoritative shard leader prior to Raft proposal: `command_ts_ms = max(last_stamped_ts_ms, wall_clock_ms)`.
- Inside `apply()`, `ShardData::logical_clock_ms` advances monotonically: `logical_clock_ms = logical_clock_ms.max(command_ts_ms)`. An entry is expired at timestamp `ts_ms` iff `expires_at_ms.is_some_and(|exp| ts_ms >= exp)`.

**REQ-DM-TTL-002** — Linearizable read-time expiration (no zombie resurrection):
- Under `ensure_linearizable()`, an entry with `expires_at_ms = Some(exp)` is visibly expired iff `state.logical_clock_ms >= exp`.
- If the leader's local clock (`max(state.logical_clock_ms, wall_clock_ms)`) reaches `>= exp` while `state.logical_clock_ms < exp`, the leader MUST commit a synchronous `ExpireBatch { keys: [key], as_of_ts_ms }` through Raft before answering the linearizable read (`GET`, `GET_WITH_META`, `EXISTS`, `TTL`, `PTTL`, `TYPE`, or collection read), ensuring `logical_clock_ms` and the key deletion are durably replicated across a quorum so neither a later read nor a newly elected leader can ever resurrect the expired key (`REQ-CONS-001`, `REQ-DUR-003`).

**REQ-DM-TTL-003** — Supported TTL operations:
- `SET` supports optional `TtlSpec`: `Keep`, `Clear`, `RelativeMs(u64)`, `AbsoluteMs(u64)`.
- Dedicated commands: `EXPIRE(secs)`, `PEXPIRE(ms)`, `EXPIREAT(unix_secs)`, `PEXPIREAT(unix_ms)`, `PERSIST`, `TTL` (remaining whole seconds, `-1` if persistent, `-2` if absent/expired), and `PTTL` (remaining milliseconds, `-1` / `-2`). All `AT` timestamps compare deterministically against `command_ts_ms` inside `apply()`, never against follower wall clocks.
- Setting a non-positive relative TTL or an `AT` timestamp `<= command_ts_ms` on an existing key deletes the key immediately inside `apply()` (or treats a `SET` as immediate expiry / no-op without leaving an expired key behind).

**REQ-DM-TTL-004** — Failover clock monotonicity:
- Upon leader election (or local state-machine reopen), a leader's monotonic stamper MUST initialize from `max(state_machine.logical_clock_ms(), local_wall_clock_ms())`. If the newly elected leader's wall clock lags the prior leader's replicated `logical_clock_ms`, stamped timestamps stay `>= logical_clock_ms` and TTLs never move backward.

**REQ-DM-TTL-005** — Bounded active background expiry sweep:
- The shard leader MAY periodically enqueue bounded `RaftCommand::ExpireBatch { keys, as_of_ts_ms }` batches for expired candidates. Inside `apply()`, each candidate key MUST re-verify `entry.is_expired(logical_clock_ms)` before deletion so an interleaved `SET`/`EXPIRE` that refreshed a key is never falsely evicted.

**REQ-DM-TTL-006** — Replay and snapshot equivalence:
- Replaying a Raft WAL from clean state and restoring a Snapshot v2 + trailing committed WAL MUST produce bit-for-bit identical `logical_clock_ms`, key set, `DataValue`, `version`, and `expires_at_ms` across all replicas (`REQ-DUR-003`).

## 5. Conditional mutations (CAS)

**REQ-DM-CAS-001** — `SetCondition` MUST support: `Always`, `IfAbsent` (`NX`), `IfPresent` (`XX`), `IfVersion(u64)`, and `IfValueEq(Vec<u8>)` (`Bytes` exact match).

**REQ-DM-CAS-002** — `DeleteCondition` MUST support: `Always`, `IfVersion(u64)`, and `IfValueEq(Vec<u8>)`.

**REQ-DM-CAS-003** — Precondition evaluation order:
- All preconditions evaluate deterministically inside `apply()` **after** checking expiration at `command_ts_ms` (an expired key is treated as absent for `IfAbsent`, `IfPresent`, `IfVersion`, and `IfValueEq`).

**REQ-DM-CAS-004** — CAS response and failure isolation:
- Conditional mutations return `MutationResult { applied: bool, version: u64, prev_value: Option<DataValue> }` (returning `prev_value` only when requested by the command flag so common mutations avoid cloning old values).
- When a precondition fails (`applied == false`), the entry's value, `version`, and `expires_at_ms` MUST remain completely untouched, and `version` reports the current live key's version (`0` if absent).

## 6. Replicated bounded idempotency deduplication (`REQ-RETRY-003`)

This section fulfills `specs/0001-homekv-v1/requirements.md` §7 (`REQ-RETRY-003`) prior to exposing non-idempotent mutations over external protocols.

**REQ-DM-DEDUP-001** — Command token attachment:
- Write/mutation commands MAY carry an optional `IdempotencyToken { client_id: u64, seq_no: u64 }`. Downstream **Spec 0009** (`HomeKvClient`) MUST attach `(client_id, seq_no)` by default on non-idempotent mutations (`CAS`, `INCR*`, `DECR*`, `HINCRBY`, `ZINCRBY`, `LPOP`, `RPOP`, `GETSET`, `APPEND`), and MAY attach it on idempotent commands.

**REQ-DM-DEDUP-002** — Deterministic per-shard `DedupTable`:
- Each shard's replicated `ShardData` embeds a deterministic bounded `DedupTable` configured by default for at most `4,096` cached `(client_id, seq_no)` records and at most `2 MiB` cached response bytes per shard (and at most `8,192` tracked per-client eviction watermarks).

**REQ-DM-DEDUP-003** — Deduplication state transitions:
- Prior to executing a tokenized command inside `apply()`, compute a deterministic command fingerprint `command_hash: u64` (`XXH3_64` over canonical command payload, excluding `command_ts_ms` / `logical_clock_ms` noise so leader retries match; `command_ts_ms` does not affect duplicate match):
  1. If `(client_id, seq_no)` is present in the active `DedupTable`:
     - If `entry.command_hash == command_hash`, return the exact previously committed `DataResponse` **without** re-executing the mutation, re-advancing `version`, or consuming another `LPOP`/`INCR`.
     - If `entry.command_hash != command_hash`, return `DataError::IdempotencyConflict` without mutating state.
  2. Else if `seq_no <= client_evicted_watermark(client_id)`: return `DataError::IdempotencyWindowExpired` fail-closed rather than silently double-executing an evicted sequence number.
  3. Else execute the mutation atomically, advance `logical_clock_ms`, record `(client_id, seq_no, command_hash, cached_response)` in `DedupTable` (evicting oldest entries deterministically by insertion ordinal when over count/byte caps and advancing `client_evicted_watermark`), and return the response.

**REQ-DM-DEDUP-004** — Failover & persistence continuity:
- Because `DedupTable` mutations occur purely inside deterministic `apply()` and serialize inside Snapshot v2, cached outcomes and eviction watermarks MUST survive leader step-down/failover, WAL replay, and snapshot installation identically across all voters.

**REQ-DM-DEDUP-005** — Bounded memory guarantee:
- Both the cached entry FIFO and the per-client watermark map MUST remain strictly bounded (`O(max_entries + max_clients)`), never growing unboundedly under churn of ephemeral clients.

## 7. Snapshot v2 and persistence integrity

**REQ-DM-SNAP-001** — `HomeKvStateMachine` snapshots MUST advance `SNAPSHOT_VERSION` from `1` to `2`, persisting the complete `ShardData` (entries, versions, `expires_at_ms`, `logical_clock_ms`, and `DedupTable`) inside the existing `HKVSNAP1` CRC envelope (`REQ-M5-SNAP-001/002`).

**REQ-DM-SNAP-002** — Backward v1 read-upgrade & fail-closed validation:
- Opening or installing a `format_version == 1` snapshot (`BTreeMap<Vec<u8>, Vec<u8>>`) MUST cleanly upgrade each entry to `EntryRecord { value: DataValue::Bytes(..), version: 1, expires_at_ms: None }` with `logical_clock_ms = 0` and an empty `DedupTable`.
- Decoding `format_version == 2` MUST fail closed on CRC mismatch, trailing/missing bytes, unsupported format versions, or structural invariant violations (`version == 0`, empty collection container, non-finite/unnormalized `TotalF64`, inconsistent `SortedSet` dual index, or `DedupTable` exceeding hard structural sanity caps) (`REQ-M5-COR-001/002`).

**REQ-DM-SNAP-003** — `HomeKvStateMachine::install_snapshot` MUST preserve the Verified M5 staged validation structure and Axiom/Nomos extracted guard equivalence proof (`REQ-M5-SNAP-003/004`, `REQ-M5-SNAP-006`). Same-position conflict rejection MUST compare full `ShardData` equality across replicas.

## 8. Observability

**REQ-DM-OPS-001** — Each shard / state machine MUST expose bounded observability metrics covering:
- per-type live key counts (`bytes`, `int64`, `hash`, `list`, `set`, `zset`),
- total live `logical_bytes` and current `logical_clock_ms`,
- lazy read/write expirations and active sweep expirations,
- CAS attempted / succeeded / condition-rejected counts,
- `WrongType` and `IntegerOverflow` error counts,
- `DedupTable` active entries, cached bytes, replay hits, conflicts, window-expired rejections, and evictions.

**REQ-DM-OPS-002** — Metric cardinality MUST remain strictly fixed per group/shard (no per-key, per-collection-member, or per-client labels/series), matching `REQ-M4-OPS-003` and `REQ-M5-OPS-003`.

## 9. Non-goals, downstream alignment, and acceptance decisions

### Acceptance decisions recorded for Specs 0008–0011
1. **TTL clock semantics**: Authoritative TTL uses leader-stamped monotonic `command_ts_ms` (`REQ-DM-TTL-001`) plus the synchronous read-time expiration barrier (`REQ-DM-TTL-002`) for 100% deterministic WAL/snapshot replay and zero zombie resurrection. `EXAT`/`PXAT`/`EXPIREAT`/`PEXPIREAT` are evaluated deterministically against `command_ts_ms` inside `apply()`, never follower wall clocks.
2. **Non-idempotent retry safety (`REQ-RETRY-003`)**: Bounded replicated per-shard `(client_id, seq_no)` deduplication (`REQ-DM-DEDUP-001..005`) is built into Spec 0008 and enabled by default in `HomeKvClient` (`Spec 0009`) for non-idempotent operations.
3. **RESP3 routing mode (downstream Spec 0010)**: Spec 0010's RESP2/RESP3 server will default to server-side proxy forwarding (`--resp-mode=proxy`) and also support Redis Cluster redirects (`--resp-mode=cluster` returning `-MOVED`).
4. **Deterministic simulation readiness (TigerBeetle Simulator / DST, `REQ-DM-BASE-006`)**: All new state-machine, clock, PRNG, and sweep code introduced in Spec 0008 (and downstream Specs `0009`–`0011`) MUST remain cleanly virtualizable under injected virtual clocks (`Clock`), explicit seeded PRNGs (`SeededRng`), pure step-able side-effect selection, and canonical state digests (`ShardData::state_digest()`) so a future TigerBeetle-style (`https://sim.tigerbeetle.com/`) discrete-event distributed HomeKV cluster simulator can drive virtual time, fault injection, and deterministic replay across nodes and shards.

### Explicit non-goals
Spec 0008 explicitly does **not** include:
1. Compact Data Plane v2 opcodes or Rust client SDK (`HomeKvClient`) — delivered in **Spec 0009**.
2. RESP2/RESP3 server, expanded Tonic gRPC / Axum HTTP-JSON endpoints, or `hkvctl` collection/REPL UX — delivered in **Spec 0010**.
3. Multi-key/cross-shard transactions (`MULTI`/`EXEC` across shards), Lua/WASM server scripting, pub/sub streams, secondary indexes, or keyspace notifications.
4. Altering Raft protocol behavior, OpenRaft traits, segmented WAL framing (`HKVWAL01`/`HKVMTA01`), or group-commit acknowledgement semantics (`Spec 0007`).
