;;;; Spec 0011 — Bounded 2x3x2 backend x profile x topology VOPR failure-simulation contracts.
;;;; Emitted to static Canonical v1 `symbolics/models/vopr_simulation.edn` via `symbolics/emit`.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(let ((min-seeds-per-cell 12)
      (min-states-per-cell 2000)
      (expected-mutations 6)
      (backends #("cluster-actor" "cluster-raft"))
      (profiles #("city-breeze" "red-desert" "radioactive"))
      (topologies #("rf3-multi-az" "rf5-multi-region")))
  (defrelation "homekv/vopr-simulation-contracts"
    :domains (dict :backend backends
                   :profile profiles
                   :topology topologies)
    :observations (dict :seeds-run :nat
                        :states-explored :nat
                        :replay-digest-matched :bool
                        :linearizable-ok :bool
                        :stale-read-observed :bool
                        :split-brain-observed :bool
                        :double-applied :bool
                        :corrupt-vote-cast :bool
                        :silent-data-loss :bool
                        :packets-dropped :nat
                        :asymmetric-partitions :nat
                        :torn-tails-truncated :nat
                        :storage-corruptions-quarantined :nat
                        :reboots-completed :nat
                        :core-liveness-converged :bool
                        :post-heal-writes :nat
                        :post-heal-0rtt-reads :nat
                        :post-heal-read-index-reads :nat
                        :snapshot-catchups-verified :nat
                        :mutations-caught :nat
                        :mutations-total :nat
                        :send-now-regression-ok :bool)
    :invariants
    (vec
     (requirement "REQ-SIM-001/deterministic-replay"
       (vec :and
            (vec :<= min-seeds-per-cell :seeds-run)
            (vec :<= min-states-per-cell :states-explored)
            (vec := :replay-digest-matched +ax-true+)))

     (requirement "REQ-SIM-007/linearizability-and-dedup"
       (vec :and
            (vec := :linearizable-ok +ax-true+)
            (vec := :stale-read-observed +ax-false+)
            (vec := :split-brain-observed +ax-false+)
            (vec := :double-applied +ax-false+)))

     (requirement "REQ-SIM-004/storage-fail-closed"
       (vec :and
            (vec := :corrupt-vote-cast +ax-false+)
            (vec := :silent-data-loss +ax-false+)
            (given (vec := :profile "radioactive")
              (vec :<= 1 :torn-tails-truncated)
              (vec :<= 1 :storage-corruptions-quarantined))))

     (requirement "REQ-SIM-005/non-vacuous-fault-profiles"
       (vec :and
            (given (vec := :profile "red-desert")
              (vec :<= 1 :packets-dropped)
              (vec :<= 1 :asymmetric-partitions)
              (vec :<= 1 :reboots-completed))
            (given (vec := :profile "radioactive")
              (vec :<= 1 :packets-dropped)
              (vec :<= 1 :asymmetric-partitions)
              (vec :<= 1 :reboots-completed)
              (vec :<= 1 :torn-tails-truncated)
              (vec :<= 1 :storage-corruptions-quarantined))
            (given (vec :and
                        (vec := :backend "cluster-raft")
                        (vec :or (vec := :profile "red-desert") (vec := :profile "radioactive")))
              (vec :<= 1 :snapshot-catchups-verified))
            (given (vec := :backend "cluster-actor") (vec := :snapshot-catchups-verified 0))))

     (requirement "REQ-SIM-006/core-quorum-liveness"
       (vec :and
            (vec := :core-liveness-converged +ax-true+)
            (vec :<= 1 :post-heal-writes)
            (given (vec := :backend "cluster-actor")
              (vec :<= 1 :post-heal-0rtt-reads)
              (vec := :post-heal-read-index-reads 0))
            (given (vec := :backend "cluster-raft")
              (vec :<= 1 :post-heal-read-index-reads)
              (vec := :post-heal-0rtt-reads 0))))

     (requirement "REQ-SIM-007/mutation-and-regression-controls"
       (vec :and
            (vec := :mutations-total expected-mutations)
            (vec := :mutations-caught expected-mutations)
            (given (vec := :backend "cluster-actor") (vec := :send-now-regression-ok +ax-true+))
            (given (vec := :backend "cluster-raft") (vec := :send-now-regression-ok +ax-false+))))

     (requirement "control/vopr-matrix-completeness"
       (given (vec := :profile "city-breeze") (vec := :storage-corruptions-quarantined 0))))))
