;;; HomeKV Spec 0022 Flagship C4 Visual Architecture Review & Declarative Failure-Injection Contract.
;;;
;;; Combines Axiom Specs 0018-0022 in a single static Canonical v1 harness:
;;; - `defcompleteness`: total 5x7=35 deterministic transition table for HomeKV
;;;   cluster-actor write/read/fencing/reconfiguration/WAL-quarantine authority,
;;;   declared `:rejections`, ordered 5-tuple `:effects`, 6 non-vacuous model
;;;   invariants, 6 `must-run`/`must-not-run` trace requirements, and explicit
;;;   `:exclusions`.
;;; - `defarchitecture`: 5 C4 components partitioning all 7 inputs unambiguously
;;;   with verified relative `:code` pointers into `src/cluster/actor/` and 7
;;;   directed inter-component `:depends-on` (`c4-dep`) dependency edges rendered
;;;   in interactive offline HTML5 SVG and Mermaid Markdown reviews.
;;; - `deffault-campaign`: 6 scenarios (4 `:detect-fault` + 2 `:tolerate-fault`)
;;;   covering 5/5 C4 components and 6/6 required fault kinds, grounded in
;;;   HomeKV's real `VoprBugMutation` hooks and `ActorWalStore` recovery.
;;; - `defformal-suite`: `defproof-law` (`:premise-witness? +ax-true+`) proving
;;;   unbounded epoch monotonicity across failover fencing and joint reconfig.

(defparameter *actor-authority-system*
  (defcompleteness
    :initial "serving-primary"
    :states #("serving-primary"
              "dirty-holding"
              "fenced-reboot-guard"
              "joint-reconfig"
              "quarantined")
    :inputs #("lease-read"
              "propose-write"
              "commit-slot"
              "fence-failover"
              "begin-joint"
              "finalize-joint"
              "corrupt-wal")
    :outputs #("read-ok"
               "write-committed"
               "slot-clean"
               "fenced-ok"
               "joint-started"
               "joint-finalized"
               "rejected"
               "quarantined")
    :rejections #("rejected" "quarantined")
    :effects #("wal-append"
               "fsync-durable"
               "clear-dirty"
               "fence-persist"
               "reply")

    :behavior
    (vec (on-state "serving-primary"
           (performs "lease-read"     "read-ok"         "serving-primary"     #("reply"))
           (performs "propose-write"  "write-committed" "dirty-holding"       #("wal-append" "fsync-durable" "reply"))
           (performs "commit-slot"    "rejected"        nil                   #())
           (performs "fence-failover" "fenced-ok"       "fenced-reboot-guard" #("fence-persist" "reply"))
           (performs "begin-joint"    "joint-started"   "joint-reconfig"      #("fence-persist" "reply"))
           (performs "finalize-joint" "rejected"        nil                   #())
           (performs "corrupt-wal"    "quarantined"     "quarantined"         #()))

         (on-state "dirty-holding"
           (performs "lease-read"     "rejected"        nil                   #())
           (performs "propose-write"  "rejected"        nil                   #())
           (performs "commit-slot"    "slot-clean"      "serving-primary"     #("clear-dirty" "reply"))
           (performs "fence-failover" "fenced-ok"       "fenced-reboot-guard" #("fence-persist" "reply"))
           (performs "begin-joint"    "rejected"        nil                   #())
           (performs "finalize-joint" "rejected"        nil                   #())
           (performs "corrupt-wal"    "quarantined"     "quarantined"         #()))

         (on-state "fenced-reboot-guard"
           (performs "lease-read"     "rejected"        nil                   #())
           (performs "propose-write"  "rejected"        nil                   #())
           (performs "commit-slot"    "slot-clean"      "serving-primary"     #("clear-dirty" "reply"))
           (performs "fence-failover" "fenced-ok"       "fenced-reboot-guard" #("fence-persist" "reply"))
           (performs "begin-joint"    "rejected"        nil                   #())
           (performs "finalize-joint" "rejected"        nil                   #())
           (performs "corrupt-wal"    "quarantined"     "quarantined"         #()))

         (on-state "joint-reconfig"
           (performs "lease-read"     "rejected"        nil                   #())
           (performs "propose-write"  "rejected"        nil                   #())
           (performs "commit-slot"    "rejected"        nil                   #())
           (performs "fence-failover" "fenced-ok"       "fenced-reboot-guard" #("fence-persist" "reply"))
           (performs "begin-joint"    "rejected"        nil                   #())
           (performs "finalize-joint" "joint-finalized" "serving-primary"     #("fence-persist" "reply"))
           (performs "corrupt-wal"    "quarantined"     "quarantined"         #()))

         (on-state "quarantined"
           (performs "lease-read"     "rejected"        nil                   #())
           (performs "propose-write"  "rejected"        nil                   #())
           (performs "commit-slot"    "rejected"        nil                   #())
           (performs "fence-failover" "rejected"        nil                   #())
           (performs "begin-joint"    "rejected"        nil                   #())
           (performs "finalize-joint" "rejected"        nil                   #())
           (performs "corrupt-wal"    "quarantined"     "quarantined"         #())))

    :requirements
    (vec (must-run "write-commit-and-bodega-read"
           #(#("propose-write" "write-committed")
             #("commit-slot" "slot-clean")
             #("lease-read" "read-ok"))
           :end "serving-primary")
         (must-run "fence-handover-and-recover"
           #(#("fence-failover" "fenced-ok")
             #("commit-slot" "slot-clean")
             #("lease-read" "read-ok"))
           :end "serving-primary")
         (must-run "joint-reconfig-lifecycle"
           #(#("begin-joint" "joint-started")
             #("finalize-joint" "joint-finalized")
             #("lease-read" "read-ok"))
           :end "serving-primary")
         (must-not-run "dirty-slot-allows-0rtt-read"
           #(#("propose-write" "write-committed")
             #("lease-read" "read-ok")))
         (must-not-run "direct-finalize-without-joint"
           #(#("finalize-joint" "joint-finalized")))
         (must-not-run "quarantined-resumes-reads"
           #(#("corrupt-wal" "quarantined")
             #("lease-read" "read-ok"))))

    :invariants
    (vec (defsystem-invariant "rejected-preserves-state"
           :when #(:= :output "rejected")
           :assert #(:= :next :state)
           :assumptions #("Single-shard serialized actor command dispatch rejects illegal transitions without mutating state"))
         (defsystem-invariant "quarantined-sinks-state"
           :when #(:= :output "quarantined")
           :assert #(:= :next "quarantined")
           :assumptions #("Detected ActorWalStore checksum corruption forces fail-closed quarantine until operator recovery"))
         (rejections-have-no-effects
           :assumptions #("Rejected or quarantined operations abort before WAL append, fsync, dirty-clear, fence persistence, or success replies"))
         (defsystem-invariant "write-persists-before-reply"
           :when #(:= :output "write-committed")
           :assert #(:and #(:has-effect "wal-append")
                          #(:has-effect "fsync-durable")
                          #(:has-effect "reply"))
           :assumptions #("Linearizable primary writes append and fsync to ActorWalStore before replying to clients"))
         (defsystem-invariant "fence-persists-before-grant"
           :when #(:= :output "fenced-ok")
           :assert #(:and #(:has-effect "fence-persist")
                          #(:has-effect "reply"))
           :assumptions #("Epoch failover fences durably persist the promised ballot before granting reboot-guarded authority"))
         (defsystem-invariant "joint-reconfig-persists-before-reply"
           :when #(:or #(:= :output "joint-started")
                       #(:= :output "joint-finalized"))
           :assert #(:and #(:has-effect "fence-persist")
                          #(:has-effect "reply"))
           :assumptions #("Dynamic joint-quorum reconfiguration persists epoch transitions before acknowledging callers")))

    :exclusions
    (vec (defexclusion "actor-clock-skew" :timing
           "Monotonic +/-5% clock-rate skew bounds (L=120ms, DELTA=15ms) are proved separately in symbolics/formal/actor_leases.edn"
           :scope "behavior")
         (defexclusion "actor-multi-replica-interleavings" :concurrency
           "Concurrent multi-actor network and replica interleavings are covered separately by bounded VOPR in symbolics/models/vopr_simulation.edn"
           :scope "behavior"))))

(defparameter *actor-authority-architecture*
  (defarchitecture
    :system (dict :name "HomeKV Cluster Actor Authority"
                  :purpose "Single-writer per-shard epoch-fenced consensus with Bodega 0-RTT fast reads, dynamic joint reconfiguration, and fail-closed WAL persistence")
    :container (dict :name "ShardReplicaActor & Persistence Core"
                     :technology "Rust (tellus-rs + ActorWalStore)"
                     :purpose "Enforces dirty-slot read holding, linearizable command evaluation, monotonic lease fencing, joint-quorum membership transitions, and checksummed WAL recovery")
    :model "behavior"
    :components
    (vec (defcomponent "fast-read-view"
           :name "Bodega Fast-Read View"
           :purpose "Serves 0-RTT local linearizable reads only when clean, non-persisting, epoch-matched, and inside the monotonic lease window"
           :caller "Client Read Ingress"
           :relationship "Issues 0-RTT linearizable lease reads"
           :inputs #("lease-read")
           :obligations #("behavior" "faults")
           :depends-on (vec (c4-dep "shard-consensus" "Checks clean slot state maintained by linearizable commits")
                            (c4-dep "lease-fencing" "Requires matching primary epoch and active monotonic lease window"))
           :code (dict :file "src/cluster/actor/shard_actor.rs"
                       :symbol "ShardReadFastView::try_read"
                       :lines "L614-L672"))
         (defcomponent "shard-consensus"
           :name "Shard Linearizable Consensus"
           :purpose "Evaluates linearizable key commands into durable WAL slots and clears dirty read-hold state upon commit"
           :caller "Primary Write Coordinator"
           :relationship "Proposes and commits linearizable key slots"
           :inputs #("propose-write" "commit-slot")
           :obligations #("behavior" "faults")
           :depends-on (vec (c4-dep "lease-fencing" "Verifies active primary epoch authority before committing writes")
                            (c4-dep "actor-wal-store" "Appends and fsyncs durable key command slots before replying"))
           :code (dict :file "src/cluster/actor/consensus.rs"
                       :symbol "eval_command_on_key_state"
                       :lines "L659-L710"))
         (defcomponent "lease-fencing"
           :name "Monotonic Lease & Reboot Guard Fencing"
           :purpose "Persists higher fence epochs and enforces grantor L+DELTA quiet guard deadlines across primary failover and reboot"
           :caller "Cluster Failover Orchestrator"
           :relationship "Drives epoch fencing and reboot-guard handovers"
           :inputs #("fence-failover")
           :obligations #("behavior" "faults" "proofs")
           :depends-on (vec (c4-dep "actor-wal-store" "Durably persists higher promised fence epochs before granting authority"))
           :code (dict :file "src/cluster/actor/consensus.rs"
                       :symbol "compute_grantor_guard_until"
                       :lines "L255-L257"))
         (defcomponent "joint-reconfig"
           :name "Joint-Quorum Reconfiguration"
           :purpose "Transitions Stable -> Joint -> Stable configurations with dual-quorum intersection and monotonic config epochs"
           :caller "Membership Placement Controller"
           :relationship "Initiates and finalizes joint membership reconfigurations"
           :inputs #("begin-joint" "finalize-joint")
           :obligations #("behavior" "faults" "proofs")
           :depends-on (vec (c4-dep "lease-fencing" "Coordinates monotonic config epochs with failover lease fencing")
                            (c4-dep "actor-wal-store" "Durably persists joint and finalized membership epoch transitions"))
           :code (dict :file "src/cluster/actor/consensus.rs"
                       :symbol "ShardReconfigState::begin_joint"
                       :lines "L418-L441"))
         (defcomponent "actor-wal-store"
           :name "Checksummed Actor WAL Store"
           :purpose "Verifies XXH3/CRC segment and metadata integrity on open/recovery and fails closed into quarantine on corruption"
           :caller "Shard Recovery Supervisor"
           :relationship "Recovers durable shard streams and detects storage corruption"
           :inputs #("corrupt-wal")
           :obligations #("behavior" "faults")
           :code (dict :file "src/cluster/actor/persistence.rs"
                       :symbol "ActorWalStore::open"
                       :lines "L685-L822")))))

(defparameter *actor-authority-faults*
  (deffault-campaign
    :require-component-coverage? +ax-true+
    :required-fault-kinds #(:stale-state
                            :wrong-reply
                            :effect-leak
                            :state-corruption
                            :crash-recovery
                            :partition)
    :scenarios
    (vec (deffault-scenario "detect-dirty-read-skip-hold"
           :fault-kind :stale-state
           :mode :detect-fault
           :component "fast-read-view"
           :inputs #("propose-write" "lease-read" "commit-slot")
           :inject-at 2
           :expect-fault #("read-ok" "dirty-holding" #("reply"))
           :description "Injecting VoprBugMutation::SkipDirtySlotReadHold returns stale read-ok while dirty-holding instead of rejecting; trailing commit-slot still cleans the slot")
         (deffault-scenario "detect-unpersisted-fence-reply"
           :fault-kind :effect-leak
           :mode :detect-fault
           :component "lease-fencing"
           :inputs #("fence-failover" "lease-read")
           :inject-at 1
           :expect-fault #("fenced-ok" "fenced-reboot-guard" #("reply"))
           :description "Injecting SkipRebootQuietGuard / unpersisted fence promise replies fenced-ok without fence-persist; trailing lease-read remains rejected in fenced-reboot-guard")
         (deffault-scenario "detect-direct-reconfig-no-joint"
           :fault-kind :wrong-reply
           :mode :detect-fault
           :component "joint-reconfig"
           :inputs #("finalize-joint")
           :inject-at 1
           :expect-fault #("joint-finalized" "serving-primary" #("fence-persist" "reply"))
           :description "Injecting VoprBugMutation::SkipJointQuorumOnReconfig directly finalizes reconfiguration from serving-primary without entering joint-reconfig")
         (deffault-scenario "detect-wal-checksum-ignored"
           :fault-kind :state-corruption
           :mode :detect-fault
           :component "actor-wal-store"
           :inputs #("corrupt-wal" "lease-read")
           :inject-at 1
           :expect-fault #("read-ok" "serving-primary" #("reply"))
           :description "Injecting VoprBugMutation::IgnoreWalChecksumCorruption masks WAL bitrot as read-ok in serving-primary instead of quarantining; trailing lease-read observes post-fault serving-primary")
         (deffault-scenario "tolerate-partition-fence-recovery"
           :fault-kind :partition
           :mode :tolerate-fault
           :component "lease-fencing"
           :inputs #("propose-write" "fence-failover" "lease-read" "commit-slot")
           :inject-at 2
           :expect-recovery #(#("fenced-ok" "fenced-reboot-guard" #("fence-persist" "reply"))
                              #("rejected" "fenced-reboot-guard" #())
                              #("slot-clean" "serving-primary" #("clear-dirty" "reply")))
           :description "Transient network partition during failover still persists the fence, rejects reads under the reboot guard, and restores serving-primary after slot commit")
         (deffault-scenario "tolerate-crash-recovery-slot-commit"
           :fault-kind :crash-recovery
           :mode :tolerate-fault
           :component "shard-consensus"
           :inputs #("propose-write" "commit-slot" "lease-read")
           :inject-at 2
           :expect-recovery #(#("slot-clean" "serving-primary" #("clear-dirty" "reply"))
                              #("read-ok" "serving-primary" #("reply")))
           :description "Actor restart after fsynced WAL append replays the durable slot cleanly, clears dirty hold, and resumes 0-RTT Bodega lease reads"))))

(defparameter *actor-epoch-sorts*
  (dict :primary-epoch :int
        :fenced-epoch :int
        :joint-epoch :int
        :finalized-epoch :int))

(defparameter *actor-epoch-premise*
  #(:and
    #(:>= :primary-epoch 1)
    #(:= :fenced-epoch #(:+ :primary-epoch 1))
    #(:= :joint-epoch #(:+ :fenced-epoch 1))
    #(:= :finalized-epoch #(:+ :joint-epoch 1))))

(defparameter *actor-authority-proofs*
  (defformal-suite "actor-authority-epoch-laws"
    :timeout-ms 10000
    :declarations
    (vec (defproof-law "actor-failover-and-joint-epoch-monotonic"
           :sorts *actor-epoch-sorts*
           :premise *actor-epoch-premise*
           :conclusion #(:and
                         #(:> :fenced-epoch :primary-epoch)
                         #(:> :joint-epoch :fenced-epoch)
                         #(:> :finalized-epoch :joint-epoch)
                         #(:> :finalized-epoch :primary-epoch))
           :premise-witness? +ax-true+
           :assumptions #("Each epoch-fenced failover strictly increments the durable shard epoch before granting primary authority"
                          "ShardReconfigState::begin_joint and ShardReconfigState::finalize strictly advance config_epoch over unbounded integers"))
         (defwitness "actor-epoch-handover-reachable"
           :sorts *actor-epoch-sorts*
           :premise *actor-epoch-premise*
           :conclusion #(:>= :finalized-epoch 4)
           :assumptions #("Initial serving-primary shard starts at epoch >= 1")))))

(visual-fault-gate "homekv-actor-authority-visual-fault"
  *actor-authority-system*
  *actor-authority-architecture*
  *actor-authority-faults*
  :formal-suite *actor-authority-proofs*
  :exclusions (vec (defexclusion "actor-bounded-fault-depth" :bounded-depth
                     "Declarative fault-injection scenarios verify bounded 1-to-4-step sequences; unbounded epoch monotonicity is proved by proofs"
                     :scope "faults")))
