# ADR 0004 — Crossbeam for HomeKV storage concurrency

- Status: Accepted (with Spec 0019 Addendum below)
- Scope: M1 shard-owned in-memory engine
- Tracking issue: #9

## Context

HomeKV v1 needs a storage engine that removes the prototype's whole-store copy-on-write cost while preserving predictable tail latency, single-shard atomic batches, and a clean path to replicated linearizable reads.

Prior Softwheel LSM work explored `crossbeam-skiplist::SkipMap`, atomics, and message passing for a lock-free MemTable. The key HomeKV question is not simply whether a lock-free skip list is faster than a hash map; it is whether Crossbeam lets the read path scale across many request-processing cores without forcing all GETs through the single shard mutation owner.

Crossbeam currently provides useful primitives for this design:

- `crossbeam-queue::ArrayQueue` — bounded MPMC queue
- `crossbeam-skiplist::SkipMap` — concurrent lock-free ordered map
- `crossbeam-epoch` — epoch-based reclamation for lock-free structures
- `crossbeam-utils::CachePadded` — cache-line padding for hot per-core/per-shard metadata
- `crossbeam-utils::Backoff` — bounded spin/backoff utility

## Decision

Crossbeam becomes a **mandatory M1 benchmark/design candidate**, not an assumed winner.

M1 will compare two storage/concurrency architectures under identical semantics.

### Candidate A — owner-only hash table

```text
request reactor(s)
      |
      v
bounded dispatch queue
      |
      v
single shard owner
      |
      v
HashMap<Key, Value>
```

All GET/PUT/DELETE/batch operations execute on the shard owner. This provides excellent locality, simple atomic batches, and no internal data-structure synchronization.

This is the correctness/performance baseline for M1.

### Candidate B — single-writer + Crossbeam lock-free direct reads

```text
                      +---------------------------+
GET reactor ----------> lock-free SkipMap read    |
                      |        ^                  |
                      |        |                  |
mutation reactor(s) --+--> bounded queue          |
                               |                  |
                               v                  |
                         single shard writer ------+
```

Mutations remain serialized by one shard owner, preserving deterministic apply order and compatibility with the future Raft state-machine apply path.

GETs may bypass the mutation queue and read a shared `crossbeam_skiplist::SkipMap` directly when the shard's read/version guards establish a valid observation point.

This is the main Crossbeam hypothesis: remove queueing/scheduling from the dominant read path while keeping writes single-writer.

## Atomic batch visibility

A naive lock-free map is insufficient because a reader could observe a partially applied multi-key batch.

Each shard therefore has a sequence counter:

```rust
struct ShardVersion {
    seq: AtomicU64,
}
```

Writer protocol:

1. transition `seq` from even to odd;
2. apply every command in the atomic batch;
3. publish `seq` as the next even value with release semantics;
4. only then publish the new applied state/index.

Reader protocol:

1. load `seq` with acquire semantics;
2. retry if it is odd;
3. read the requested key from the lock-free map;
4. load `seq` again with acquire semantics;
5. accept the result only when both sequence values are equal and even; otherwise retry.

The exact memory orderings and overflow policy must be verified with model/concurrency tests before acceptance.

This is conceptually similar to a sequence-lock validation layer while Crossbeam handles concurrent map traversal and reclamation.

## Future linearizable replicated reads

M3/OpenRaft can layer its read barrier on top of the same structure:

1. establish a linearizable read barrier / ReadIndex-equivalent;
2. wait until the local state machine's `applied_index` reaches the barrier;
3. acquire the published applied state;
4. perform the sequence-validated lock-free lookup.

The shard owner publishes `applied_index` only after the corresponding map mutation/batch is fully visible.

This keeps the Crossbeam optimization below the consensus contract rather than weakening it.

## Queues and backpressure

`ArrayQueue` is the preferred Crossbeam candidate for bounded cross-thread mutation dispatch because HomeKV explicitly forbids unbounded foreground request queues.

`SegQueue` is not the default foreground dispatch primitive because it is unbounded.

M1 must benchmark `ArrayQueue` against any alternative Tokio/channel or custom SPSC/MPSC queue using identical workloads.

## Why SkipMap is not automatically the primary storage structure

`SkipMap` provides safe concurrent access, but HomeKV is primarily a point-KV database:

- skip-list lookup is expected O(log n), whereas a well-designed hash table is expected O(1);
- skip lists involve pointer traversal and reclamation metadata;
- Crossbeam epoch pinning/reclamation has a non-zero per-operation cost;
- ordered/range behavior is not a v1 requirement;
- the single-owner architecture already eliminates the need for a lock inside the mutation path.

Therefore the expected win, if any, comes from **read parallelism and queue bypass**, not from the skip-list asymptotic lookup itself.

## Memory accounting

HomeKV needs exact-enough memory accounting for admission/backpressure. A simple `fetch_add(key.len() + value.len())` on every insert is insufficient because replacements and deletes must account for previous values.

M1 must define accounting for:

- new inserts
- replacements
- deletes
- deferred reclamation
- map/index/node overhead where measurable

Epoch-deferred objects count toward resident memory until they are actually reclaimable.

## Custom crossbeam-epoch hash table

A custom lock-free hash table using `crossbeam-epoch` may offer better point-lookup locality than a SkipMap, but it introduces unsafe memory-reclamation and concurrent-algorithm proof burden.

It is **not** a first M1 implementation target. It requires a separate accepted optimization spec after the safe M1 candidates are benchmarked.

## Verification

The Crossbeam direct-read candidate must prove:

- no partial visibility of atomic batches;
- correct GET/PUT/DELETE semantics under concurrency;
- no use-after-free or stale-reference behavior;
- bounded retry behavior under sustained writes;
- safe interaction between mutation publication and future applied-index publication;
- no unbounded request queue growth.

The sequence/version layer should receive Loom-style concurrency/model tests where practical.

## Benchmark matrix

Compare Candidate A and Candidate B with the same keys, values, dataset, operation generator, CPU affinity, and result schema.

Required workload dimensions:

- read/write mixes: 100/0, 95/5, 80/20, 50/50
- uniform and skewed/hot-key distributions
- multiple dataset cardinalities from the verified M0 baseline
- multiple reader/request threads per shard
- single-key operations and atomic write batches
- saturated and non-saturated load points

Report at least:

- throughput/core
- p50/p95/p99/p99.9
- CPU/op or cycles/op where practical
- allocations/op
- resident memory/key
- dispatch queue depth/wait time
- read retry count due to sequence changes
- epoch/deferred-reclamation behavior where observable

## Promotion rule

M1 must not choose the Crossbeam direct-read design merely because it wins a microbenchmark.

It should become the primary HomeKV read architecture only if it shows a material repeatable end-to-end advantage in the target read-heavy workloads while preserving batch atomicity, memory bounds, mixed-workload performance, and tail latency.

The exact numeric promotion threshold is frozen in Spec 0003 after the M0 baseline is Verified.

## Consequences

This design preserves the simple single-writer state-machine model while giving HomeKV a credible path to horizontally scale reads across request-processing cores.

It also cleanly separates three optimizations:

1. Crossbeam bounded queues for mutation dispatch;
2. Crossbeam SkipMap for safe concurrent/direct read experiments;
3. lower-level `crossbeam-epoch` custom structures only after profiling proves they are justified.

## Addendum (Spec 0019 — Measured `--release` Ordered Shard Index Microbenchmark)

- Date: 2026-12-26
- Branch: `feat/spec-0019-range-scan-and-ordered-index`
- Command: `hkvv1bench --suite ordered-index` (`--release --offline --locked`, `lto = "thin"`, `codegen-units = 1`, `rustc 1.100.0 (0ef1bc386 2026-11-09)`)
- Parameters: `num_keys = 10_000`, `value_size = 64` (12-byte keys `k:{idx:010}`, `76.0` logical bytes/entry), `ops_per_thread = 50_000`, `seed = 1369948382` (`0x51a7_c0de`)
- Environment (**non-authoritative shared VM**): Linux x86_64, `4` vCPUs (`INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.10GHz`, 1 thread/core). Run standalone with zero competing background builds/tests. No new `.json` artifact was added under `benchmarks/results/` to preserve the 14 existing digested result files.

### Why In-Tree SWMR Skip-List Instead of `crossbeam-skiplist` / `crossbeam-epoch`

Spec 0019 operates under an offline, zero-new-crate constraint (`Cargo.lock == 330` `[[package]]`, `0` `parking_lot`). Rather than adding external `crossbeam-skiplist` / `crossbeam-epoch` crates, Candidate B (`ConcurrentSkipListSeqlockIndex`, [`src/storage/ordered_index.rs`](../../src/storage/ordered_index.rs)) implements an in-tree `std`-only single-writer / multi-reader skip-list (`MAX_HEIGHT = 20`) with:

- cache-line-aligned `#[repr(align(64))]` odd/even `ShardVersion` seqlock + fail-closed `poisoned: AtomicBool` on writer panic unwind;
- lock-free `AtomicPtr` bottom-up insert / top-down unlink preserving `node.next[l]` for concurrent traversers;
- collision-free per-thread registered `ReaderSlot`s (`thread_local!` + re-entrancy `depth` + exit recycling) with a Dekker-fenced retry `loop` in `enter_reader()` (`global_epoch >= 1`);
- `VecDeque<(u64, RetiredItem)>` post-unlink epoch reclamation (minimal documented `unsafe impl Send for RetiredItem {}`), value-only replace retiring `old_value.len()` only, and leak-free `Drop` walking `head.next[0]`.

Candidate A (`CompactBTreeSeqlockIndex`) pairs the same `ShardVersion` seqlock with `std::sync::RwLock<BTreeMap<Box<[u8]>, OrderedValueEntry>>` (zero `unsafe`).

### Measured `--release` Results

| Candidate | Workload | Threads | Total Ops | Elapsed (ms) | Ops/sec | p50 (ns) | p95 (ns) | p99 (ns) | p99.9 (ns) | Logical B/entry | Retired (B) | Seqlock Retries* |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `compact_btree_seqlock` | `point_get` | 1 | 50,000 | 14.61 | 3,423,089 | 279 | 608 | 986 | 5,854 | 76.0 | 0 | 0 |
| `compact_btree_seqlock` | `point_get` | 8 | 400,000 | 80.24 | 4,985,175 | 635 | 1,418 | 2,023 | 12,596 | 76.0 | 0 | 0 |
| `compact_btree_seqlock` | `point_get` | 32 | 1,600,000 | 318.05 | 5,030,630 | 689 | 1,575 | 2,267 | 22,173 | 76.0 | 0 | 0 |
| `compact_btree_seqlock` | `mixed_80_20` | 8 | 400,000 | 321.30 | 1,244,933 | 715 | 34,732 | 140,084 | 312,367 | 76.0 | 0 | 260,307 |
| `compact_btree_seqlock` | `atomic_batch_4`† | 1 | 12,500 | 13.09 | 955,000 | 776 | 1,389 | 1,884 | 23,788 | 76.0 | 0 | 260,307 |
| `compact_btree_seqlock` | `range_scan_100` | 8 | 40,000 | 107.87 | 370,823 | 8,888 | 10,563 | 33,360 | 4,044,530 | 76.0 | 0 | 260,307 |
| `concurrent_skiplist_seqlock` | `point_get` | 1 | 50,000 | 29.98 | 1,667,885 | 558 | 1,017 | 1,475 | 29,176 | 76.0 | 0 | 0 |
| `concurrent_skiplist_seqlock` | `point_get` | 8 | 400,000 | 69.72 | 5,736,863 | 555 | 1,003 | 1,320 | 11,402 | 76.0 | 0 | 0 |
| `concurrent_skiplist_seqlock` | `point_get` | 32 | 1,600,000 | 244.57 | 6,542,179 | 550 | 977 | 1,250 | 12,141 | 76.0 | 0 | 0 |
| `concurrent_skiplist_seqlock` | `mixed_80_20` | 8 | 400,000 | 268.40 | 1,490,321 | 1,106 | 5,405 | 89,771 | 498,092 | 76.0 | 1,664 | 1,127,677 |
| `concurrent_skiplist_seqlock` | `atomic_batch_4`† | 1 | 12,500 | 27.99 | 446,549 | 1,636 | 4,309 | 8,867 | 30,453 | 76.0 | 2,560 | 1,127,677 |
| `concurrent_skiplist_seqlock` | `range_scan_100` | 8 | 40,000 | 135.67 | 294,824 | 11,831 | 16,111 | 42,769 | 4,053,886 | 76.0 | 2,560 | 1,127,677 |
| `fxhashmap_rwlock_baseline` | `point_get` | 1 | 50,000 | 7.70 | 6,494,434 | 160 | 459 | 704 | 1,661 | 76.0 | 0 | 0 |
| `fxhashmap_rwlock_baseline` | `point_get` | 8 | 400,000 | 101.18 | 3,953,298 | 841 | 2,129 | 3,102 | 15,137 | 76.0 | 0 | 0 |
| `fxhashmap_rwlock_baseline` | `point_get` | 32 | 1,600,000 | 431.99 | 3,703,800 | 857 | 2,168 | 3,137 | 15,569 | 76.0 | 0 | 0 |

\*`seqlock_retries` is cumulative on each index instance across workloads (all retries occurred during `mixed_80_20`; `atomic_batch_4` and `range_scan_100` report the unchanged cumulative counter).
†`run_trait_bench` executes `atomic_batch_4` with `threads: 1` (single-writer 4-key batch latency without concurrent reader threads; an inline comment in `ordered_index.rs` mentions `1 writer + 7 readers`).

### Decision & Takeaways

1. **Multi-reader scaling confirmed**: Under 8 and 32 concurrent reader threads, `ConcurrentSkipListSeqlockIndex` outperforms both `CompactBTreeSeqlockIndex` (`+15%` at 8t, `+30%` at 32t) and `FxHashMap+RwLock` (`+45%` at 8t, `+77%` at 32t), while cutting p99 from `3,137 ns` to `1,250 ns` at 32t by eliminating `RwLock` reader-refcount cache-line bouncing. Under `mixed_80_20` (8t), it achieves `+20%` throughput and `36%` lower p99 (`89.8 µs` vs `140.1 µs`) than `CompactBTreeSeqlockIndex` at the cost of higher seqlock retries (`1.13M` vs `260K`) and small bounded deferred retirement (`1,664`–`2,560` B).
2. **Range scans, single-threaded GET, and batches**: `CompactBTreeSeqlockIndex` wins `point_get` 1t (`2.05×`), `atomic_batch_4` (`2.14×`), and `range_scan_100` 8t (`1.26×`, cache-local B-tree leaves) with `0` retired bytes and `0` `unsafe`.
3. **Production path selection**: Do **not** replace `ShardData`'s existing single-owner `FxHashMap` point-KV path (`6.49M ops/s`, `160 ns` p50 single-threaded) on the strength of a microbenchmark alone. Production range scans in Spec 0019 reuse `scan_shard_data_at` across `single`, `cluster-actor` (0-RTT Bodega lease / `LocalOne` / `EventualMemoryShard` / fenced primary), and `cluster-raft` (`ensure_linearizable().await`), while `CompactBTreeSeqlockIndex` and `ConcurrentSkipListSeqlockIndex` remain available in-tree as verified ADR 0004 ordered index implementations for future dedicated multi-reader shard workloads.

