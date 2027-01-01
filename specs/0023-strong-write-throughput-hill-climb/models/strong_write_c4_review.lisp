;;; HomeKV Spec 0023 — Strong-Consistency Write Hill-Climbing C4 Architecture,
;;; Failure-Injection & Formal Proof Contract (Axiom Specs 0018-0022).
;;;
;;; Models the optimized linearizable write pipeline across 5 C4 components
;;; connected by 7 directed `:depends-on` (`c4-dep`) edges, 5x7=35 total
;;; deterministic state transitions, 6 non-vacuous system invariants, 6
;;; declarative fault-injection scenarios (`4 :detect-fault` + `2 :tolerate-fault`)
;;; covering 5/5 components and 6/6 fault kinds, and Z3 `defproof-law` proofs
;;; for parallel-accept quorum durability and Bodega lease monotonicity.

(defparameter *strong-write-system*
  (defcompleteness
    :initial "serving-clean"
    :states #("serving-clean"
              "accept-persisting"
              "batch-quorum-pending"
              "same-key-queued"
              "fenced-stepdown")
    :inputs #("direct-write-dispatch"
              "parallel-local-accept"
              "batch-sibling-accept"
              "batch-commit-ready"
              "same-key-write"
              "stale-fence-reject"
              "shard-passivate"
              "fast-read-probe")
    :outputs #("dispatched-dirty"
               "local-persisted"
               "quorum-formed"
               "committed-ok"
               "queued-fifo"
               "stepped-down"
               "passivated-fallback"
               "read-ok"
               "rejected")
    :rejections #("rejected" "stepped-down")
    :effects #("dirty-hold"
               "wal-append"
               "fsync-durable"
               "clear-dirty"
               "reply")

    :behavior
    (vec (on-state "serving-clean"
           (performs "direct-write-dispatch" "dispatched-dirty"    "accept-persisting"    #("dirty-hold"))
           (performs "parallel-local-accept" "rejected"            nil                    #())
           (performs "batch-sibling-accept"  "rejected"            nil                    #())
           (performs "batch-commit-ready"    "rejected"            nil                    #())
           (performs "same-key-write"        "rejected"            nil                    #())
           (performs "stale-fence-reject"    "stepped-down"        "fenced-stepdown"      #())
           (performs "shard-passivate"       "passivated-fallback" "serving-clean"        #("clear-dirty"))
           (performs "fast-read-probe"       "read-ok"             "serving-clean"        #("reply")))

         (on-state "accept-persisting"
           (performs "direct-write-dispatch" "rejected"            nil                    #())
           (performs "parallel-local-accept" "local-persisted"     "batch-quorum-pending" #("wal-append" "fsync-durable"))
           (performs "batch-sibling-accept"  "rejected"            nil                    #())
           (performs "batch-commit-ready"    "rejected"            nil                    #())
           (performs "same-key-write"        "queued-fifo"         "same-key-queued"      #("dirty-hold"))
           (performs "stale-fence-reject"    "stepped-down"        "fenced-stepdown"      #())
           (performs "shard-passivate"       "rejected"            nil                    #())
           (performs "fast-read-probe"       "rejected"            nil                    #()))

         (on-state "batch-quorum-pending"
           (performs "direct-write-dispatch" "rejected"            nil                    #())
           (performs "parallel-local-accept" "rejected"            nil                    #())
           (performs "batch-sibling-accept"  "quorum-formed"       "batch-quorum-pending" #())
           (performs "batch-commit-ready"    "committed-ok"        "serving-clean"        #("wal-append" "fsync-durable" "clear-dirty" "reply"))
           (performs "same-key-write"        "queued-fifo"         "same-key-queued"      #("dirty-hold"))
           (performs "stale-fence-reject"    "stepped-down"        "fenced-stepdown"      #())
           (performs "shard-passivate"       "rejected"            nil                    #())
           (performs "fast-read-probe"       "rejected"            nil                    #()))

         (on-state "same-key-queued"
           (performs "direct-write-dispatch" "rejected"            nil                    #())
           (performs "parallel-local-accept" "local-persisted"     "same-key-queued"      #("wal-append" "fsync-durable"))
           (performs "batch-sibling-accept"  "quorum-formed"       "same-key-queued"      #())
           (performs "batch-commit-ready"    "committed-ok"        "accept-persisting"    #("wal-append" "fsync-durable" "dirty-hold" "reply"))
           (performs "same-key-write"        "queued-fifo"         "same-key-queued"      #("dirty-hold"))
           (performs "stale-fence-reject"    "stepped-down"        "fenced-stepdown"      #())
           (performs "shard-passivate"       "rejected"            nil                    #())
           (performs "fast-read-probe"       "rejected"            nil                    #()))

         (on-state "fenced-stepdown"
           (performs "direct-write-dispatch" "rejected"            nil                    #())
           (performs "parallel-local-accept" "rejected"            nil                    #())
           (performs "batch-sibling-accept"  "rejected"            nil                    #())
           (performs "batch-commit-ready"    "rejected"            nil                    #())
           (performs "same-key-write"        "rejected"            nil                    #())
           (performs "stale-fence-reject"    "stepped-down"        "fenced-stepdown"      #())
           (performs "shard-passivate"       "passivated-fallback" "serving-clean"        #("clear-dirty"))
           (performs "fast-read-probe"       "rejected"            nil                    #())))

    :requirements
    (vec (must-run "parallel-accept-batch-commit-lifecycle"
           #(#("direct-write-dispatch" "dispatched-dirty")
             #("parallel-local-accept" "local-persisted")
             #("batch-sibling-accept" "quorum-formed")
             #("batch-commit-ready" "committed-ok")
             #("fast-read-probe" "read-ok"))
           :end "serving-clean")
         (must-run "same-key-fifo-serialization"
           #(#("direct-write-dispatch" "dispatched-dirty")
             #("parallel-local-accept" "local-persisted")
             #("same-key-write" "queued-fifo")
             #("batch-commit-ready" "committed-ok")
             #("parallel-local-accept" "local-persisted")
             #("batch-commit-ready" "committed-ok"))
           :end "serving-clean")
         (must-run "stale-fence-stepdown-and-passivate-recover"
           #(#("direct-write-dispatch" "dispatched-dirty")
             #("stale-fence-reject" "stepped-down")
             #("shard-passivate" "passivated-fallback"))
           :end "serving-clean")
         (must-not-run "commit-before-local-accept-durable"
           #(#("direct-write-dispatch" "dispatched-dirty")
             #("batch-commit-ready" "committed-ok")))
         (must-not-run "fast-read-while-accept-persisting"
           #(#("direct-write-dispatch" "dispatched-dirty")
             #("fast-read-probe" "read-ok")))
         (must-not-run "stepped-down-primary-commits-write"
           #(#("stale-fence-reject" "stepped-down")
             #("batch-commit-ready" "committed-ok"))))

    :invariants
    (vec (defsystem-invariant "rejected-preserves-state"
           :when #(:= :output "rejected")
           :assert #(:= :next :state)
           :assumptions #("Invalid transitions in batched write pipeline never mutate shard state"))
         (defsystem-invariant "stepdown-enters-fenced-state"
           :when #(:= :output "stepped-down")
           :assert #(:= :next "fenced-stepdown")
           :assumptions #("Any higher promised_fence forces immediate primary step-down"))
         (rejections-have-no-effects
           :assumptions #("Rejected or stepped-down actions produce zero WAL writes, fsyncs, or client success replies"))
         (defsystem-invariant "local-accept-is-durable"
           :when #(:= :output "local-persisted")
           :assert #(:and #(:has-effect "wal-append")
                          #(:has-effect "fsync-durable"))
           :assumptions #("Primary only adds self_node_id to acked_nodes after local LinearizableSlotAccepted is durable"))
         (defsystem-invariant "commit-persists-before-reply"
           :when #(:= :output "committed-ok")
           :assert #(:and #(:has-effect "wal-append")
                          #(:has-effect "fsync-durable")
                          #(:has-effect "reply"))
           :assumptions #("Batched commits persist LinearizableSlotCommitted and clear dirty holds before replying"))
         (defsystem-invariant "dispatch-and-queue-hold-dirty"
           :when #(:or #(:= :output "dispatched-dirty")
                       #(:= :output "queued-fifo"))
           :assert #(:has-effect "dirty-hold")
           :assumptions #("Every in-flight or queued linearizable write marks primary_dirty_keys before sibling dispatch")))

    :exclusions
    (vec (defexclusion "swp-clock-skew" :timing
           "Monotonic +/-5% clock-rate skew bounds (L=120ms, DELTA=15ms) remain proved in symbolics/formal/actor_leases.edn"
           :scope "behavior")
         (defexclusion "swp-interleavings" :concurrency
           "Multi-node network drops, reordering, and crash schedules are covered separately by VOPR hkvsim"
           :scope "behavior"))))

(defparameter *strong-write-architecture*
  (defarchitecture
    :system (dict :name "HomeKV Strong-Write Pipeline (Spec 0023)"
                  :purpose "High-throughput 1-RTT linearizable write pipeline with parallel local/sibling accept, cross-shard peer batching, and direct shard dispatch")
    :container (dict :name "ShardReplicaActor & Cluster Transport"
                     :technology "Rust (tellus-rs + ActorWalStore SharedLog)"
                     :purpose "Coalesces cross-shard quorum RPCs and per-shard WAL commits while preserving strict linearizability and 0-RTT Bodega lease safety")
    :model "behavior"
    :components
    (vec (defcomponent "direct-shard-router"
           :name "Direct Shard Dispatch Router"
           :purpose "Routes local writes and inbound replication batches directly to cached ShardReplicaActor refs with EntityHost fallback on passivation"
           :caller "Compact v2 / RESP3 Client Ingress"
           :relationship "Submits linearizable mutations directly to active shard actors"
           :inputs #("direct-write-dispatch" "shard-passivate")
           :obligations #("behavior" "faults")
           :depends-on (vec (c4-dep "primary-write-batcher" "Dispatches linearizable client writes directly to active shard actors")
                            (c4-dep "peer-repl-batcher" "Provides direct shard refs for inbound accept and commit batches"))
           :code (dict :file "src/cluster/actor/node.rs"
                       :symbol "ActorDataPlaneHandler::dispatch_command"
                       :lines "L358-L470"))
         (defcomponent "primary-write-batcher"
           :name "Primary Write & Commit Batcher"
           :purpose "Coalesces distinct-key primary writes into Effect::persist_all batches, overlaps local persist with sibling accept, and serializes same-key writes FIFO"
           :caller "Direct Shard Dispatch Router"
           :relationship "Evaluates and coordinates batched 1-RTT linearizable slots"
           :inputs #("batch-commit-ready" "same-key-write")
           :obligations #("behavior" "faults" "proofs")
           :depends-on (vec (c4-dep "peer-repl-batcher" "Enqueues outbound slot accepts and commits into per-peer cross-shard batches")
                            (c4-dep "shared-wal-committer" "Persists batched LinearizableSlotAccepted and LinearizableSlotCommitted events")
                            (c4-dep "fast-read-view" "Holds dirty keys and persist fences across in-flight slot batches"))
           :code (dict :file "src/cluster/actor/shard_actor.rs"
                       :symbol "ShardReplicaActor::execute_primary_write_batch"
                       :lines "L4314-L4680"))
         (defcomponent "peer-repl-batcher"
           :name "Cross-Shard Peer Replication Batcher"
           :purpose "Coalesces BatchLinearizableSlotAccept/Reply and BatchLinearizableSlotCommit per peer with per-entry fence isolation"
           :caller "Primary Write & Commit Batcher"
           :relationship "Transports cross-shard quorum accept and commit batches over QUIC or InsecureDev StrongReplHub TCP"
           :inputs #("batch-sibling-accept" "stale-fence-reject")
           :obligations #("behavior" "faults" "proofs")
           :depends-on (vec (c4-dep "direct-shard-router" "Delivers grouped per-shard accept and commit batches to backup shards")
                            (c4-dep "shared-wal-committer" "Triggers batched backup Effect::persist_all durability before acknowledging"))
           :code (dict :file "src/cluster/actor/coordinator_actor.rs"
                       :symbol "LinearizableReplBatcher::enqueue_accept"
                       :lines "L1956-L2275"))
         (defcomponent "shared-wal-committer"
           :name "SharedLog Group-Commit WAL Store"
           :purpose "Flushes cross-shard WAL batches on dedicated OS writer thread with zero-clone active-segment registration and fail-closed R3 integrity"
           :caller "Primary & Backup Shard Actors"
           :relationship "Appends and fsyncs durable shard WAL batches"
           :inputs #("parallel-local-accept")
           :obligations #("behavior" "faults" "proofs")
           :code (dict :file "src/cluster/actor/persistence.rs"
                       :symbol "ActorWalStore::flush_shared_batch"
                       :lines "L1361-L1540"))
         (defcomponent "fast-read-view"
           :name "Unified Bodega Fast-Read View"
           :purpose "Serves 0-RTT linearizable reads strictly when clean, non-persisting, epoch-matched, and inside the monotonic lease window"
           :caller "Client Read Ingress"
           :relationship "Checks dirty_count, inflight_persist_ops, and seqlock before serving 0-RTT reads"
           :inputs #("fast-read-probe")
           :obligations #("behavior" "faults")
           :depends-on (vec (c4-dep "primary-write-batcher" "Receives dirty-hold and post-commit clean-slot synchronization"))
           :code (dict :file "src/cluster/actor/shard_actor.rs"
                       :symbol "ShardReadFastView::try_read"
                       :lines "L861-L922")))))

(defparameter *strong-write-faults*
  (deffault-campaign
    :require-component-coverage? +ax-true+
    :required-fault-kinds #(:stale-state
                            :wrong-reply
                            :effect-leak
                            :state-corruption
                            :crash-recovery
                            :partition)
    :scenarios
    (vec (deffault-scenario "detect-premature-self-ack-before-persist"
           :fault-kind :effect-leak
           :mode :detect-fault
           :component "shared-wal-committer"
           :inputs #("direct-write-dispatch" "parallel-local-accept")
           :inject-at 2
           :expect-fault #("local-persisted" "batch-quorum-pending" #())
           :description "Reporting local-persisted without wal-append and fsync-durable counts self_node_id in quorum before local WAL durability")
         (deffault-scenario "detect-stale-fence-batch-commit"
           :fault-kind :wrong-reply
           :mode :detect-fault
           :component "peer-repl-batcher"
           :inputs #("direct-write-dispatch" "stale-fence-reject")
           :inject-at 2
           :expect-fault #("quorum-formed" "batch-quorum-pending" #())
           :description "Ignoring a higher promised_fence inside a BatchSlotAcceptReplyWire continues toward quorum instead of stepping down")
         (deffault-scenario "detect-same-key-concurrent-reorder"
           :fault-kind :state-corruption
           :mode :detect-fault
           :component "primary-write-batcher"
           :inputs #("direct-write-dispatch" "same-key-write" "batch-commit-ready")
           :inject-at 3
           :expect-fault #("committed-ok" "serving-clean" #("clear-dirty" "reply"))
           :description "Skipping per_key_write_queue clears dirty hold while a queued same-key write is still pending")
         (deffault-scenario "detect-dirty-read-during-batched-persist"
           :fault-kind :stale-state
           :mode :detect-fault
           :component "fast-read-view"
           :inputs #("direct-write-dispatch" "fast-read-probe")
           :inject-at 2
           :expect-fault #("read-ok" "accept-persisting" #("reply"))
           :description "Releasing dirty hold or fast_view persist fence before local accept persists leaks unpersisted state to 0-RTT reads")
         (deffault-scenario "tolerate-passivation-direct-cache-fallback"
           :fault-kind :crash-recovery
           :mode :tolerate-fault
           :component "direct-shard-router"
           :inputs #("direct-write-dispatch" "parallel-local-accept" "batch-commit-ready" "shard-passivate")
           :inject-at 4
           :expect-recovery #(#("passivated-fallback" "serving-clean" #("clear-dirty")))
           :description "Shard passivation clears direct_shards cache cleanly and subsequent writes re-activate via EntityHost")
         (deffault-scenario "tolerate-partition-stepdown-and-recovery"
           :fault-kind :partition
           :mode :tolerate-fault
           :component "peer-repl-batcher"
           :inputs #("direct-write-dispatch" "stale-fence-reject" "shard-passivate")
           :inject-at 2
           :expect-recovery #(#("stepped-down" "fenced-stepdown" #())
                              #("passivated-fallback" "serving-clean" #("clear-dirty")))
           :description "Partition-induced higher fence forces step-down without effects and recovers cleanly after passivation"))))

(defparameter *swp-proof-sorts*
  (dict :rf :int
        :local-persisted :int
        :remote-acked :int
        :quorum-durable :int
        :t-p-send :int
        :t-a-recv :int
        :lease-l :int
        :delta :int
        :guard-until :int
        :grantee-valid :int))

(defparameter *swp-parallel-premise*
  #(:and
    #(:= :rf 3)
    #(:>= :local-persisted 0)
    #(:<= :local-persisted 1)
    #(:>= :remote-acked 0)
    #(:<= :remote-acked 2)
    #(:= :quorum-durable #(:+ :local-persisted :remote-acked))
    #(:>= :quorum-durable 2)
    #(:>= :t-p-send 0)
    #(:>= :t-a-recv :t-p-send)
    #(:= :lease-l 120)
    #(:= :delta 15)
    #(:= :guard-until #(:+ :t-a-recv #(:+ :lease-l :delta)))
    #(:= :grantee-valid #(:+ :t-p-send :lease-l))))

(defparameter *strong-write-proofs*
  (defformal-suite "spec0023-strong-write-laws"
    :timeout-ms 10000
    :declarations
    (vec (defproof-law "parallel-accept-quorum-and-guard-sound"
           :sorts *swp-proof-sorts*
           :premise *swp-parallel-premise*
           :conclusion #(:and
                         #(:>= :quorum-durable 2)
                         #(:> :guard-until :grantee-valid))
           :premise-witness? +ax-true+
           :assumptions #("self_node_id is added to acked_nodes only after local LinearizableSlotAccepted is durable"
                          "t_send is captured strictly before outbound sibling dispatch (t_p_send <= t_a_recv)"
                          "Grantor guard deadline is t_a_recv + L + DELTA while grantee lease ends at t_p_send + L"))
         (defproof-law "batched-distinct-keys-monotonic-seq"
           :sorts (dict :base-seq :int :batch-len :int :first-seq :int :last-seq :int)
           :premise #(:and
                      #(:>= :base-seq 0)
                      #(:>= :batch-len 1)
                      #(:<= :batch-len 64)
                      #(:= :first-seq #(:+ :base-seq 1))
                      #(:= :last-seq #(:+ :base-seq :batch-len)))
           :conclusion #(:and
                         #(:> :first-seq :base-seq)
                         #(:>= :last-seq :first-seq))
           :premise-witness? +ax-true+
           :assumptions #("CoordinateLinearizableBatch assigns consecutive monotonic slot sequences to distinct keys in arrival order"))
         (defwitness "parallel-accept-remote-majority-without-local-reachable"
           :sorts *swp-proof-sorts*
           :premise (vec :and *swp-parallel-premise*
                         #(:= :local-persisted 0)
                         #(:= :remote-acked 2))
           :conclusion #(:>= :quorum-durable 2)
           :assumptions #("Even if primary crashes before local persist, 2/3 remote durable accepts form a recoverable Paxos majority")))))

(visual-fault-gate "homekv-spec0023-strong-write-c4"
  *strong-write-system*
  *strong-write-architecture*
  *strong-write-faults*
  :formal-suite *strong-write-proofs*
  :exclusions (vec (defexclusion "swp-bounded-fault-depth" :bounded-depth
                     "Declarative fault scenarios cover bounded 2-to-4-step sequences; multi-node interleavings are verified by VOPR hkvsim"
                     :scope "faults")))
