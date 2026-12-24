# Replicated actors for HomeKV

Use this experimental build for in-memory byte keys when every replica should remain writable during a network partition. A successful write means one replica applied it in memory. A read can be stale. A crash before replication can lose an acknowledged write. Choose the Raft path for quorum-backed consistency and persistence.

## Run a three-node cluster

Use the repository's Rust 1.101.0 toolchain and install `protoc`. Build the server with [Tellus 0.6](https://docs.rs/tellus/0.6.0/tellus/) and the client independently.

```sh
cargo build --locked --no-default-features --features actor --bin homekv-actor
cargo build --locked --no-default-features --example actor_client
```

Run one command in each of three terminals from the repository root.

```sh
target/debug/homekv-actor --config examples/actor-local.json --id 1
target/debug/homekv-actor --config examples/actor-local.json --id 2
target/debug/homekv-actor --config examples/actor-local.json --id 3
```

Run `target/debug/examples/actor_client` in a fourth terminal. The [SDK example](../examples/actor_client.rs) creates a fresh key, checks the value on each node, deletes it through a second node and waits for all three reads to return absence. Stop the servers with Ctrl-C.

**Use isolated, trusted networks only.** The [sample roster](../examples/actor-local.json) binds loopback. Data and replication are separate plaintext TCP endpoints without authentication. The peer handshake checks protocol version, intended destination, sender ID and a fingerprint of the normalized roster including the cluster ID. It catches configuration errors. Anyone with access to the peer port could forge updates.

## Boundaries

- The SDK, compact codecs, shard mapping and `ShardData` work without a cluster. The local adapter accepts an optional route resolver. The `raft` feature supplies OpenRaft, catalog routing, placement, movement, WAL and supporting tools. Gossip is independent.
- The `actor` feature provides a separate server. A node starts one bounded Tellus mailbox on first access to each local shard. That mailbox serializes commands, peer merges and repair reads. HomeKV handles peer I/O outside the mailbox. No Tellus cluster transport, Raft group or gossip election runs on this path.
- `--all-features` builds both server paths. Starting `homekv-actor` always selects actor semantics. Switching binaries does not transfer data or convert a Raft log.
- Use one identical static roster with a 16-byte cluster ID and 3 to 1,024 unique positive member IDs. Supply distinct reachable data and peer socket addresses. Each address must also be bindable by its member. Changing membership or the cluster ID in place is unsupported. The system has no online rebalancing.

## Routing and operations

HomeKV hashes keys to the existing 1,024 logical shards. Sort members by ID. Shard `s` uses the member at index `s % n` and its two successors, wrapping around. Every node independently recomputes the shard and rejects mismatches before dispatch. A non-owner sends a v2 redirect. The three v2 voter slots carry replica IDs. Leader fields are routing hints, and a seed prefers itself when it owns the shard. There is no elected leader.

The v2 subset is `get`, `exists`, `strlen`, unconditional byte `set` without expiry and unconditional `del`. Keys are limited to 8 KiB and values to 4 MiB. An empty value differs from a delete. Use the default SDK token policy. Conditional operations, return-previous requests, explicit tokens, TTLs, counters and collections are rejected with `MalformedRequest`. The actor server rejects v1 requests. Retries of client writes can create new versions. A timeout leaves the outcome uncertain.

## Conflict resolution and repair

Each key is a last-writer-wins register ordered by logical time. A local mutation advances the greatest tick seen for the key by one and records the writer's member ID. A delete of an absent key still creates a tombstone. Its returned boolean describes only the local observation.

A merge keeps the maximum by tick, then writer ID. If a volatile restart reuses the exact stamp, a tombstone wins over bytes and otherwise the lexicographically larger byte string wins. This total order makes merges associative, commutative and idempotent. For example, concurrent writes at tick 1 on nodes 1 and 2 select node 2. After observing that write, node 1 can issue a delete at tick 2 which beats either earlier value. Wall clocks play no role.

Each member pushes changes to peers sharing its shards. A per-shard change index retains one latest revision per key. A peer advances its cursor after the receiver's actor merges the complete page. The sender cycles through shards, sending up to 128 records and 256 KiB per page, or one larger legal record. It checks for updates every 100 ms after a pass. A reconnect resends the retained state, including deletes. With a fixed roster, surviving winning state, quiescent writes and eventual successful delivery, replicas converge.

All state is volatile. A restarted node may serve stale reads and issue losing writes until repair catches up. Losing every copy loses the data. Tombstones have no safe collection frontier and remain in memory. The mailbox bounds pending messages, while memory for distinct keys and retained deletes grows with the workload. Reconnection cost scales with retained data. There is no measured throughput or latency advantage established for this prototype.

## Verification

```sh
cargo test --locked --no-default-features
cargo test --locked --no-default-features --features actor
cargo check --locked --no-default-features --features raft --all-targets
cargo check --locked --all-features --all-targets
cargo test --locked
bash symbolics/run test
bash symbolics/run gate HEAD
```

Follow the [Axiom setup](../symbolics/README.md) for the final two commands. The [AXL register](../symbolics/models/actor.axl) generates expected observations independently of the [Rust TCP probe](../symbolics/probes/actor.rs). The [build relation](../symbolics/models/builds.edn) checks dependency isolation across five configurations. These finite checks cover concrete histories and build modes. They do not prove unbounded network liveness. The existing OpenRaft admission proof remains specific to Raft.
