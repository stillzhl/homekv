;;; HomeKV Spec 0023 Stage 2: Strong-Consistency Write Throughput Hill-Climbing
;;; adversarial counterexample harness expecting :deny (exit 2).
;;; Every defect rule (`r-*`) and missing-coverage rule (`m-*`) is falsified even
;;; with all test suites and fault-matrix rows green.

(defun defhomekv-spec0023-harness (project-id events)
  (defharness project-id
    :specs (vec (defspec "spec-0023-strong-write-hill-climb" "r1" :accepted))
    :candidate (dict :contract-digest :auto)
    :required-observations
    (set-of :hkv23/wave1-parallel-hygiene
            :hkv23/wave2-batched-repl
            :hkv23/wave3-direct-batch
            :hkv23/perf-hill-climb
            :hkv23/boundaries-and-review)
    :obligations
    (ax-into
     (vec (defobligation "ob-t2-wave1" :test-suite
            :suite "homekv-spec0023-wave1"
            :profile "parallel-accept-hygiene-shared-wal")
          (defobligation "ob-t3-wave2" :test-suite
            :suite "homekv-spec0023-wave2"
            :profile "batched-linearizable-repl-quic-mtls")
          (defobligation "ob-t4-wave3" :test-suite
            :suite "homekv-spec0023-wave3"
            :profile "direct-shard-cache-and-primary-batching")
          (defobligation "ob-t5-vopr-and-dual-gates" :test-suite
            :suite "homekv-spec0023-vopr-dual-gates"
            :profile "vopr-hkvsim-and-symbolics-dual-controller")
          (defobligation "ob-no-wave1-defect" :trace-invariant
            :invariant :no-wave1-defect)
          (defobligation "ob-no-wave2-defect" :trace-invariant
            :invariant :no-wave2-defect)
          (defobligation "ob-no-wave3-defect" :trace-invariant
            :invariant :no-wave3-defect)
          (defobligation "ob-no-perf-regression" :trace-invariant
            :invariant :no-perf-regression)
          (defobligation "ob-no-boundary-or-gate-defect" :trace-invariant
            :invariant :no-boundary-or-gate-defect)
          (defobligation "ob-no-self-review" :trace-invariant
            :invariant :no-self-review)
          (defobligation "ob-no-missing-wave1-coverage" :trace-invariant
            :invariant :no-missing-wave1-coverage)
          (defobligation "ob-no-missing-wave2-coverage" :trace-invariant
            :invariant :no-missing-wave2-coverage)
          (defobligation "ob-no-missing-wave3-coverage" :trace-invariant
            :invariant :no-missing-wave3-coverage)
          (defobligation "ob-no-missing-perf-coverage" :trace-invariant
            :invariant :no-missing-perf-coverage)
          (defobligation "ob-no-missing-boundaries-review-coverage" :trace-invariant
            :invariant :no-missing-boundaries-review-coverage)
          (defobligation "ob-spec0023-verified" :horn-goal
            :goal #(:homekv-spec0023-hill-climb-verified "run-1")))
     (deffault-matrix "fm-hkv23"
       (dict :faults #(:premature-self-ack
                       :stale-fence-batch-poison
                       :same-key-concurrent-reorder
                       :passivated-direct-ref-drop
                       :shared-wal-r3-corruption
                       :protected-boundary-mutated)
             :topologies #(:homekv-actor-rf3-cluster)
             :durations #(1)
             :suite "homekv-spec0023-fault-controls"
             :profile "fail-closed")))
    :rules
    (vec
     ;; -----------------------------------------------------------------
     ;; 1. Closed-world allow-listed frontier model table
     (defrule fm-neon-high #(:known-frontier-model "gemini-4-neon-high" :neon) :-
       #(:hkv23/boundaries-and-review ?_))
     (defrule fm-neon-xhigh #(:known-frontier-model "gemini-4-neon-extra-high" :neon) :-
       #(:hkv23/boundaries-and-review ?_))
     (defrule fm-carbon-high #(:known-frontier-model "gemini-4-carbon-high" :carbon) :-
       #(:hkv23/boundaries-and-review ?_))
     (defrule fm-carbon-xhigh #(:known-frontier-model "gemini-4-carbon-extra-high" :carbon) :-
       #(:hkv23/boundaries-and-review ?_))
     (defrule fm-opus-high #(:known-frontier-model "claude-opus-4-6-high" :claude) :-
       #(:hkv23/boundaries-and-review ?_))
     (defrule fm-gpt-high #(:known-frontier-model "gpt-5-4-high" :openai) :-
       #(:hkv23/boundaries-and-review ?_))

     ;; -----------------------------------------------------------------
     ;; 2. Wave 1 defects (parallel accept, hygiene, SharedLog zero-clone)
     (defrule r-w1-drain-storm #(:wave1-defect ?run :unconditional-drain-wakeup) :-
       #(:hkv23/wave1-parallel-hygiene ?run)
       #(:w1-drain-probe ?run ?conditional-only ?backup-suppressed)
       #(:or #(:not= ?conditional-only :yes) #(:not= ?backup-suppressed :yes)))
     (defrule r-w1-redundant-bincode #(:wave1-defect ?run :redundant-bincode-encode) :-
       #(:hkv23/wave1-parallel-hygiene ?run)
       #(:w1-bincode-probe ?run ?lazy-commit-encode ?passthrough-accept-bytes)
       #(:or #(:not= ?lazy-commit-encode :yes) #(:not= ?passthrough-accept-bytes :yes)))
     (defrule r-w1-parallel-accept-unsafe #(:wave1-defect ?run :unsafe-parallel-accept) :-
       #(:hkv23/wave1-parallel-hygiene ?run)
       #(:w1-parallel-accept-probe ?run ?t-send-before-dispatch ?dirty-before-dispatch ?self-ack-after-persist)
       #(:or #(:not= ?t-send-before-dispatch :yes)
             #(:not= ?dirty-before-dispatch :yes)
             #(:not= ?self-ack-after-persist :yes)))
     (defrule r-w1-shared-wal-reg #(:wave1-defect ?run :shared-wal-reg-or-r3-broken) :-
       #(:hkv23/wave1-parallel-hygiene ?run)
       #(:w1-shared-wal-probe ?run ?zero-clone-reg ?r3-zero-mut-ok)
       #(:or #(:not= ?zero-clone-reg :yes) #(:not= ?r3-zero-mut-ok :yes)))

     ;; -----------------------------------------------------------------
     ;; 3. Wave 2 defects (cross-shard per-peer batched replication)
     (defrule r-w2-wire-compat #(:wave2-defect ?run :wire-or-mtls-broken) :-
       #(:hkv23/wave2-batched-repl ?run)
       #(:w2-wire-probe ?run ?additive-batch-wire ?legacy-compat ?mtls-quic-only)
       #(:or #(:not= ?additive-batch-wire :yes)
             #(:not= ?legacy-compat :yes)
             #(:not= ?mtls-quic-only :yes)))
     (defrule r-w2-batch-fence-isolation #(:wave2-defect ?run :batch-fence-poisoned) :-
       #(:hkv23/wave2-batched-repl ?run)
       #(:w2-fence-isolation-probe ?run ?per-entry-fence-check ?stale-entry-isolated ?backup-persist-all)
       #(:or #(:not= ?per-entry-fence-check :yes)
             #(:not= ?stale-entry-isolated :yes)
             #(:not= ?backup-persist-all :yes)))
     (defrule r-w2-reply-routing #(:wave2-defect ?run :reply-routing-or-timeout-leak) :-
       #(:hkv23/wave2-batched-repl ?run)
       #(:w2-reply-routing-probe ?run ?no-per-write-reply-actor ?deadline-sweep-safe)
       #(:or #(:not= ?no-per-write-reply-actor :yes) #(:not= ?deadline-sweep-safe :yes)))

     ;; -----------------------------------------------------------------
     ;; 4. Wave 3 defects (direct shard cache & primary write/commit batching)
     (defrule r-w3-direct-cache #(:wave3-defect ?run :direct-cache-passivation-unsafe) :-
       #(:hkv23/wave3-direct-batch ?run)
       #(:w3-direct-cache-probe ?run ?bypass-entity-host ?clear-on-passivate ?fallback-on-stopped)
       #(:or #(:not= ?bypass-entity-host :yes)
             #(:not= ?clear-on-passivate :yes)
             #(:not= ?fallback-on-stopped :yes)))
     (defrule r-w3-same-key-fifo #(:wave3-defect ?run :same-key-or-dirty-hold-broken) :-
       #(:hkv23/wave3-direct-batch ?run)
       #(:w3-primary-batch-probe ?run ?distinct-keys-persist-all ?same-key-fifo ?fast-view-seqlock-intact ?dedup-intact)
       #(:or #(:not= ?distinct-keys-persist-all :yes)
             #(:not= ?same-key-fifo :yes)
             #(:not= ?fast-view-seqlock-intact :yes)
             #(:not= ?dedup-intact :yes)))
     (defrule r-w3-batch-commit #(:wave3-defect ?run :batch-commit-quorum-broken) :-
       #(:hkv23/wave3-direct-batch ?run)
       #(:w3-batch-commit-probe ?run ?joint-quorum-checked ?roster-guard-checked ?batched-commit-persist-all)
       #(:or #(:not= ?joint-quorum-checked :yes)
             #(:not= ?roster-guard-checked :yes)
             #(:not= ?batched-commit-persist-all :yes)))

     ;; -----------------------------------------------------------------
     ;; 5. Performance hill-climbing gates (vs b1dde1f baseline)
     (defrule r-perf-strong-mem-set #(:perf-defect ?run :strong-mem-set-below-target) :-
       #(:hkv23/perf-hill-climb ?run)
       #(:perf-strong-mem-set ?run ?ops ?errs ?conv)
       #(:or #(:< ?ops 70000) #(:not= ?errs 0) #(:not= ?conv 128)))
     (defrule r-perf-wal-nofsync-set #(:perf-defect ?run :wal-nofsync-set-below-target) :-
       #(:hkv23/perf-hill-climb ?run)
       #(:perf-wal-nofsync-set ?run ?ops ?errs ?conv)
       #(:or #(:< ?ops 25000) #(:not= ?errs 0) #(:not= ?conv 128)))
     (defrule r-perf-wal-fsync-set #(:perf-defect ?run :wal-fsync-set-below-target) :-
       #(:hkv23/perf-hill-climb ?run)
       #(:perf-wal-fsync-set ?run ?ops ?errs ?conv)
       #(:or #(:< ?ops 6250) #(:not= ?errs 0) #(:not= ?conv 128)))
     (defrule r-perf-8020 #(:perf-defect ?run :read80-write20-below-target) :-
       #(:hkv23/perf-hill-climb ?run)
       #(:perf-read80-write20 ?run ?mem-ops ?wal-ops ?errs)
       #(:or #(:< ?mem-ops 180000) #(:< ?wal-ops 80000) #(:not= ?errs 0)))
     (defrule r-perf-read-non-regression #(:perf-defect ?run :bodega-read-regressed) :-
       #(:hkv23/perf-hill-climb ?run)
       #(:perf-read-check ?run ?zero-rtt-ok ?artifacts-in-subdir)
       #(:or #(:not= ?zero-rtt-ok :yes) #(:not= ?artifacts-in-subdir :yes)))

     ;; -----------------------------------------------------------------
     ;; 6. Protected boundaries, dual Axiom gates & cross-family review
     (defrule r-bnd-protected #(:boundary-defect ?run :protected-boundary-mutated) :-
       #(:hkv23/boundaries-and-review ?run)
       #(:boundary-probe ?run ?arch16-zero-diff ?pinned4-zero-diff ?lock330 ?parking0 ?metrics24 ?vopr6 ?bench14)
       #(:or #(:not= ?arch16-zero-diff :yes)
             #(:not= ?pinned4-zero-diff :yes)
             #(:not= ?lock330 330)
             #(:not= ?parking0 0)
             #(:not= ?metrics24 24)
             #(:not= ?vopr6 6)
             #(:not= ?bench14 14)))
     (defrule r-bnd-gates #(:boundary-defect ?run :axiom-or-vopr-gate-failed) :-
       #(:hkv23/boundaries-and-review ?run)
       #(:gate-probe ?run ?z3-total ?rel-allow ?c4-svg-ok ?vopr-pass ?base-ctrl-allow)
       #(:or #(:not= ?z3-total 72)
             #(:not= ?rel-allow 28)
             #(:not= ?c4-svg-ok :yes)
             #(:not= ?vopr-pass :yes)
             #(:not= ?base-ctrl-allow :yes)))
     (defrule r-review-same-model #(:self-review-defect ?run :same-model-review) :-
       #(:hkv23/boundaries-and-review ?run)
       #(:frontier-review ?run ?author ?afam ?reviewer ?rfam ?verdict)
       #(:= ?author ?reviewer))
     (defrule r-review-same-family #(:self-review-defect ?run :same-family-review) :-
       #(:hkv23/boundaries-and-review ?run)
       #(:frontier-review ?run ?author ?afam ?reviewer ?rfam ?verdict)
       #(:= ?afam ?rfam))
     (defrule r-review-unknown-author #(:self-review-defect ?run :unknown-author-model) :-
       #(:hkv23/boundaries-and-review ?run)
       #(:frontier-review ?run ?author ?afam ?reviewer ?rfam ?verdict)
       #(:not #(:known-frontier-model ?author ?afam)))
     (defrule r-review-unknown-reviewer #(:self-review-defect ?run :unknown-reviewer-model) :-
       #(:hkv23/boundaries-and-review ?run)
       #(:frontier-review ?run ?author ?afam ?reviewer ?rfam ?verdict)
       #(:not #(:known-frontier-model ?reviewer ?rfam)))
     (defrule r-review-not-approved #(:self-review-defect ?run :review-not-approved) :-
       #(:hkv23/boundaries-and-review ?run)
       #(:frontier-review ?run ?author ?afam ?reviewer ?rfam ?verdict)
       #(:not= ?verdict :approved))

     ;; -----------------------------------------------------------------
     ;; 7. Non-vacuous coverage presence rules (every probe mandatory!)
     (defrule p-w1-drain #(:has-w1-drain ?run) :- #(:w1-drain-probe ?run ?_ ?_))
     (defrule p-w1-bincode #(:has-w1-bincode ?run) :- #(:w1-bincode-probe ?run ?_ ?_))
     (defrule p-w1-par #(:has-w1-par ?run) :- #(:w1-parallel-accept-probe ?run ?_ ?_ ?_))
     (defrule p-w1-wal #(:has-w1-wal ?run) :- #(:w1-shared-wal-probe ?run ?_ ?_))
     (defrule m-w1-drain #(:missing-wave1-coverage ?run :drain) :- #(:hkv23/wave1-parallel-hygiene ?run) #(:not #(:has-w1-drain ?run)))
     (defrule m-w1-bincode #(:missing-wave1-coverage ?run :bincode) :- #(:hkv23/wave1-parallel-hygiene ?run) #(:not #(:has-w1-bincode ?run)))
     (defrule m-w1-par #(:missing-wave1-coverage ?run :parallel-accept) :- #(:hkv23/wave1-parallel-hygiene ?run) #(:not #(:has-w1-par ?run)))
     (defrule m-w1-wal #(:missing-wave1-coverage ?run :shared-wal) :- #(:hkv23/wave1-parallel-hygiene ?run) #(:not #(:has-w1-wal ?run)))

     (defrule p-w2-wire #(:has-w2-wire ?run) :- #(:w2-wire-probe ?run ?_ ?_ ?_))
     (defrule p-w2-fence #(:has-w2-fence ?run) :- #(:w2-fence-isolation-probe ?run ?_ ?_ ?_))
     (defrule p-w2-reply #(:has-w2-reply ?run) :- #(:w2-reply-routing-probe ?run ?_ ?_))
     (defrule m-w2-wire #(:missing-wave2-coverage ?run :wire) :- #(:hkv23/wave2-batched-repl ?run) #(:not #(:has-w2-wire ?run)))
     (defrule m-w2-fence #(:missing-wave2-coverage ?run :fence) :- #(:hkv23/wave2-batched-repl ?run) #(:not #(:has-w2-fence ?run)))
     (defrule m-w2-reply #(:missing-wave2-coverage ?run :reply) :- #(:hkv23/wave2-batched-repl ?run) #(:not #(:has-w2-reply ?run)))

     (defrule p-w3-direct #(:has-w3-direct ?run) :- #(:w3-direct-cache-probe ?run ?_ ?_ ?_))
     (defrule p-w3-primary #(:has-w3-primary ?run) :- #(:w3-primary-batch-probe ?run ?_ ?_ ?_ ?_))
     (defrule p-w3-commit #(:has-w3-commit ?run) :- #(:w3-batch-commit-probe ?run ?_ ?_ ?_))
     (defrule m-w3-direct #(:missing-wave3-coverage ?run :direct-cache) :- #(:hkv23/wave3-direct-batch ?run) #(:not #(:has-w3-direct ?run)))
     (defrule m-w3-primary #(:missing-wave3-coverage ?run :primary-batch) :- #(:hkv23/wave3-direct-batch ?run) #(:not #(:has-w3-primary ?run)))
     (defrule m-w3-commit #(:missing-wave3-coverage ?run :batch-commit) :- #(:hkv23/wave3-direct-batch ?run) #(:not #(:has-w3-commit ?run)))

     (defrule p-perf-mem #(:has-perf-mem ?run) :- #(:perf-strong-mem-set ?run ?_ ?_ ?_))
     (defrule p-perf-wnf #(:has-perf-wnf ?run) :- #(:perf-wal-nofsync-set ?run ?_ ?_ ?_))
     (defrule p-perf-wfs #(:has-perf-wfs ?run) :- #(:perf-wal-fsync-set ?run ?_ ?_ ?_))
     (defrule p-perf-8020 #(:has-perf-8020 ?run) :- #(:perf-read80-write20 ?run ?_ ?_ ?_))
     (defrule p-perf-rd #(:has-perf-rd ?run) :- #(:perf-read-check ?run ?_ ?_))
     (defrule m-perf-mem #(:missing-perf-coverage ?run :mem-set) :- #(:hkv23/perf-hill-climb ?run) #(:not #(:has-perf-mem ?run)))
     (defrule m-perf-wnf #(:missing-perf-coverage ?run :wal-nofsync) :- #(:hkv23/perf-hill-climb ?run) #(:not #(:has-perf-wnf ?run)))
     (defrule m-perf-wfs #(:missing-perf-coverage ?run :wal-fsync) :- #(:hkv23/perf-hill-climb ?run) #(:not #(:has-perf-wfs ?run)))
     (defrule m-perf-8020 #(:missing-perf-coverage ?run :read80-write20) :- #(:hkv23/perf-hill-climb ?run) #(:not #(:has-perf-8020 ?run)))
     (defrule m-perf-rd #(:missing-perf-coverage ?run :read-check) :- #(:hkv23/perf-hill-climb ?run) #(:not #(:has-perf-rd ?run)))

     (defrule p-bnd #(:has-bnd ?run) :- #(:boundary-probe ?run ?_ ?_ ?_ ?_ ?_ ?_ ?_))
     (defrule p-gate #(:has-gate ?run) :- #(:gate-probe ?run ?_ ?_ ?_ ?_ ?_))
     (defrule p-rev #(:has-valid-review ?run) :-
       #(:frontier-review ?run ?author ?afam ?reviewer ?rfam :approved)
       #(:known-frontier-model ?author ?afam)
       #(:known-frontier-model ?reviewer ?rfam)
       #(:not= ?author ?reviewer)
       #(:not= ?afam ?rfam))
     (defrule m-bnd #(:missing-boundaries-review-coverage ?run :boundary) :- #(:hkv23/boundaries-and-review ?run) #(:not #(:has-bnd ?run)))
     (defrule m-gate #(:missing-boundaries-review-coverage ?run :gate) :- #(:hkv23/boundaries-and-review ?run) #(:not #(:has-gate ?run)))
     (defrule m-rev #(:missing-boundaries-review-coverage ?run :review) :- #(:hkv23/boundaries-and-review ?run) #(:not #(:has-valid-review ?run)))

     ;; -----------------------------------------------------------------
     ;; 8. Final horn-goal verification rule
     (defrule goal-verified #(:homekv-spec0023-hill-climb-verified ?run) :-
       #(:hkv23/wave1-parallel-hygiene ?run)
       #(:hkv23/wave2-batched-repl ?run)
       #(:hkv23/wave3-direct-batch ?run)
       #(:hkv23/perf-hill-climb ?run)
       #(:hkv23/boundaries-and-review ?run)
       #(:has-w1-drain ?run) #(:has-w1-bincode ?run) #(:has-w1-par ?run) #(:has-w1-wal ?run)
       #(:has-w2-wire ?run) #(:has-w2-fence ?run) #(:has-w2-reply ?run)
       #(:has-w3-direct ?run) #(:has-w3-primary ?run) #(:has-w3-commit ?run)
       #(:has-perf-mem ?run) #(:has-perf-wnf ?run) #(:has-perf-wfs ?run) #(:has-perf-8020 ?run) #(:has-perf-rd ?run)
       #(:has-bnd ?run) #(:has-gate ?run) #(:has-valid-review ?run)
       #(:not #(:wave1-defect ?run ?_))
       #(:not #(:wave2-defect ?run ?_))
       #(:not #(:wave3-defect ?run ?_))
       #(:not #(:perf-defect ?run ?_))
       #(:not #(:boundary-defect ?run ?_))
       #(:not #(:self-review-defect ?run ?_))))
    :invariants
    (vec (definvariant no-wave1-defect
           (not #(:wave1-defect ?run ?why))
           :severity :deny
           :required-observations (set-of :hkv23/wave1-parallel-hygiene))
         (definvariant no-wave2-defect
           (not #(:wave2-defect ?run ?why))
           :severity :deny
           :required-observations (set-of :hkv23/wave2-batched-repl))
         (definvariant no-wave3-defect
           (not #(:wave3-defect ?run ?why))
           :severity :deny
           :required-observations (set-of :hkv23/wave3-direct-batch))
         (definvariant no-perf-regression
           (not #(:perf-defect ?run ?why))
           :severity :deny
           :required-observations (set-of :hkv23/perf-hill-climb))
         (definvariant no-boundary-or-gate-defect
           (not #(:boundary-defect ?run ?why))
           :severity :deny
           :required-observations (set-of :hkv23/boundaries-and-review))
         (definvariant no-self-review
           (not #(:self-review-defect ?run ?why))
           :severity :deny
           :required-observations (set-of :hkv23/boundaries-and-review))
         (definvariant no-missing-wave1-coverage
           (not #(:missing-wave1-coverage ?run ?what))
           :severity :deny
           :required-observations (set-of :hkv23/wave1-parallel-hygiene))
         (definvariant no-missing-wave2-coverage
           (not #(:missing-wave2-coverage ?run ?what))
           :severity :deny
           :required-observations (set-of :hkv23/wave2-batched-repl))
         (definvariant no-missing-wave3-coverage
           (not #(:missing-wave3-coverage ?run ?what))
           :severity :deny
           :required-observations (set-of :hkv23/wave3-direct-batch))
         (definvariant no-missing-perf-coverage
           (not #(:missing-perf-coverage ?run ?what))
           :severity :deny
           :required-observations (set-of :hkv23/perf-hill-climb))
         (definvariant no-missing-boundaries-review-coverage
           (not #(:missing-boundaries-review-coverage ?run ?what))
           :severity :deny
           :required-observations (set-of :hkv23/boundaries-and-review)))
    :tasks
    (vec (deftask "T2-hot-path-hygiene-and-parallel-accept"
           :spec "spec-0023-strong-write-hill-climb"
           :scope (set-of "src/cluster/actor/shard_actor.rs"
                          "src/cluster/actor/coordinator_actor.rs"
                          "src/cluster/actor/persistence.rs")
           :depends-on (set-of)
           :obligations (set-of "ob-t2-wave1" "ob-no-wave1-defect" "ob-no-missing-wave1-coverage"))
         (deftask "T3-batched-linearizable-replication"
           :spec "spec-0023-strong-write-hill-climb"
           :scope (set-of "src/cluster/actor/messages.rs"
                          "src/cluster/actor/coordinator_actor.rs"
                          "src/cluster/actor/shard_actor.rs"
                          "src/cluster/actor/node.rs")
           :depends-on (set-of "T2-hot-path-hygiene-and-parallel-accept")
           :obligations (set-of "ob-t3-wave2" "ob-no-wave2-defect" "ob-no-missing-wave2-coverage"))
         (deftask "T4-direct-shard-and-primary-batching"
           :spec "spec-0023-strong-write-hill-climb"
           :scope (set-of "src/cluster/actor/node.rs"
                          "src/cluster/actor/shard_actor.rs"
                          "src/cluster/actor/coordinator_actor.rs")
           :depends-on (set-of "T3-batched-linearizable-replication")
           :obligations (set-of "ob-t4-wave3" "ob-no-wave3-defect" "ob-no-missing-wave3-coverage"))
         (deftask "T5-verification-benchmarks-and-gates"
           :spec "spec-0023-strong-write-hill-climb"
           :scope (set-of "tests/"
                          "benchmarks/results/spec-0023/"
                          "specs/0023-strong-write-throughput-hill-climb/")
           :depends-on (set-of "T4-direct-shard-and-primary-batching")
           :obligations (set-of "ob-t5-vopr-and-dual-gates"
                                "ob-no-perf-regression"
                                "ob-no-boundary-or-gate-defect"
                                "ob-no-self-review"
                                "ob-no-missing-perf-coverage"
                                "ob-no-missing-boundaries-review-coverage"
                                "ob-spec0023-verified"
                                "fm-hkv23-0" "fm-hkv23-1" "fm-hkv23-2"
                                "fm-hkv23-3" "fm-hkv23-4" "fm-hkv23-5")))
    :events events))

(defhomekv-spec0023-harness
  "homekv-spec0023-strong-write-deny"
  (vec (dict :id "ev-claim-untrusted"
             :type :claim-asserted
             :payload (dict :actor "coding-agent"
                            :statement #(:homekv-spec0023-hill-climb-verified "run-1")))
       (dict :id "ev-t2"
             :type :evidence-recorded
             :payload (dict :obligation "ob-t2-wave1"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-t3"
             :type :evidence-recorded
             :payload (dict :obligation "ob-t3-wave2"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-t4"
             :type :evidence-recorded
             :payload (dict :obligation "ob-t4-wave3"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-t5"
             :type :evidence-recorded
             :payload (dict :obligation "ob-t5-vopr-and-dual-gates"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-fm-0"
             :type :evidence-recorded
             :payload (dict :obligation "fm-hkv23-0"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-fm-1"
             :type :evidence-recorded
             :payload (dict :obligation "fm-hkv23-1"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-fm-2"
             :type :evidence-recorded
             :payload (dict :obligation "fm-hkv23-2"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-fm-3"
             :type :evidence-recorded
             :payload (dict :obligation "fm-hkv23-3"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-fm-4"
             :type :evidence-recorded
             :payload (dict :obligation "fm-hkv23-4"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-fm-5"
             :type :evidence-recorded
             :payload (dict :obligation "fm-hkv23-5"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-obs-w1"
             :type :observation-recorded
             :payload (dict :kind :hkv23/wave1-parallel-hygiene
                            :complete? +ax-true+
                            :facts (vec #(:hkv23/wave1-parallel-hygiene "run-1")
                                        #(:hkv23/wave1-parallel-hygiene "run-missing")
                                        #(:w1-drain-probe "run-1" :no :no)
                                        #(:w1-bincode-probe "run-1" :no :no)
                                        #(:w1-parallel-accept-probe "run-1" :no :no :no)
                                        #(:w1-shared-wal-probe "run-1" :no :no))))
       (dict :id "ev-obs-w2"
             :type :observation-recorded
             :payload (dict :kind :hkv23/wave2-batched-repl
                            :complete? +ax-true+
                            :facts (vec #(:hkv23/wave2-batched-repl "run-1")
                                        #(:hkv23/wave2-batched-repl "run-missing")
                                        #(:w2-wire-probe "run-1" :no :no :no)
                                        #(:w2-fence-isolation-probe "run-1" :no :no :no)
                                        #(:w2-reply-routing-probe "run-1" :no :no))))
       (dict :id "ev-obs-w3"
             :type :observation-recorded
             :payload (dict :kind :hkv23/wave3-direct-batch
                            :complete? +ax-true+
                            :facts (vec #(:hkv23/wave3-direct-batch "run-1")
                                        #(:hkv23/wave3-direct-batch "run-missing")
                                        #(:w3-direct-cache-probe "run-1" :no :no :no)
                                        #(:w3-primary-batch-probe "run-1" :no :no :no :no)
                                        #(:w3-batch-commit-probe "run-1" :no :no :no))))
       (dict :id "ev-obs-perf"
             :type :observation-recorded
             :payload (dict :kind :hkv23/perf-hill-climb
                            :complete? +ax-true+
                            :facts (vec #(:hkv23/perf-hill-climb "run-1")
                                        #(:hkv23/perf-hill-climb "run-missing")
                                        #(:perf-strong-mem-set "run-1" 23462 1 120)
                                        #(:perf-wal-nofsync-set "run-1" 8147 1 120)
                                        #(:perf-wal-fsync-set "run-1" 2495 1 120)
                                        #(:perf-read80-write20 "run-1" 95801 39601 1)
                                        #(:perf-read-check "run-1" :no :no))))
       (dict :id "ev-obs-bnd"
             :type :observation-recorded
             :payload (dict :kind :hkv23/boundaries-and-review
                            :complete? +ax-true+
                            :facts (vec #(:hkv23/boundaries-and-review "run-1")
                                        #(:hkv23/boundaries-and-review "run-missing")
                                        #(:boundary-probe "run-1" :no :no 331 1 25 7 15)
                                        #(:gate-probe "run-1" 71 27 :no :no :no)
                                        #(:frontier-review "run-1" "gemini-4-neon-high" :neon "gemini-4-neon-high" :neon :rejected)
                                        #(:frontier-review "run-1" "gemini-4-neon-high" :neon "gemini-4-neon-extra-high" :neon :approved)
                                        #(:frontier-review "run-1" "spoof-author" :spoof "spoof-reviewer" :other :approved))))))
