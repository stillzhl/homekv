;;;; Rule IDs below retain the original probe labels. For the Bodega and
;;;; fenced failover protocols, see Spec 0010 REQ-ACT-008 and REQ-ACT-006.
;;;; Spec 0010 REQ-ACT-004/005/008/009. Bounded 2x5 backend x scenario matrix over
;;;; real ActorClusterNode, ShardReplicaActor (EventSourced), ActorWalStore,
;;;; InMemoryStore, and tellus::persistence_tests.
;;;; Verifies Bodega 0-RTT local backup reads & dirty-slot hold, epoch-fenced
;;;; failover & same-node_id quiet-guard enforcement, official tellus persistence
;;;; contracts + snapshot/WAL-tail/dedup recovery across full cluster reboot,
;;;; R3 newest-only torn-tail truncation vs fail-closed sealed/meta/snapshot/WAL/id
;;;; corruption, passivation guard safety, and fixed 24-series metrics cardinality.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(let* ((backends '("memory" "disk-fsync"))
       ;; Scenario and required status for each backend in order.
       (outcomes
         '(("bodega-0rtt-and-dirty-hold"
            "mem-bodega-0rtt-ok" "disk-bodega-0rtt-ok")
           ("fenced-failover-and-same-node-reboot"
            "mem-fenced-failover-ok" "disk-fenced-failover-guard-ok")
           ("snapshot-tail-and-dedup-recovery"
            "mem-snapshot-tail-ok" "disk-reboot-dedup-recovery-ok")
           ("corruption-and-torn-tail-matrix"
            "mem-inmemory-store-ok" "disk-corruption-fail-closed-ok")
           ("passivation-guard-and-fixed-metrics"
            "mem-passivation-metrics-24-ok" "disk-passivation-metrics-24-ok"))))
  (defrelation "homekv/actor-cluster-persistence"
    :domains (dict :backend (apply #'vec backends)
                   :scenario (apply #'vec (mapcar #'first outcomes)))
    :observations (dict :status :text
                        :zero-rtt-backup-reads :nat
                        :dirty-slot-held-cleanly :bool
                        :stale-read-observed :bool
                        :failover-fenced-ok :bool
                        :same-node-guard-enforced :bool
                        :split-brain-observed :bool
                        :tellus-contract-ok :bool
                        :reboot-recovered-ok :bool
                        :dedup-replayed-after-reboot :bool
                        :double-applied :bool
                        :snapshots-saved :nat
                        :recoveries-completed :nat
                        :newest-torn-tail-truncated :bool
                        :sealed-torn-tail-failed-closed :bool
                        :corrupt-disk-failed-closed :bool
                        :silent-data-loss :bool
                        :passivation-guard-held :bool
                        :passivated-and-recovered :bool
                        :metrics-series-count :nat
                        :metrics-json-key-count :nat
                        :metrics-keys-match :bool)
    :invariants
    (vec
     (requirement "REQ-ACT-004/bodega-0rtt-and-dirty-hold"
       (vec :and
            (vec := :stale-read-observed +ax-false+)
            (in-scenario "bodega-0rtt-and-dirty-hold"
              (vec :<= 1 :zero-rtt-backup-reads)
              (vec := :dirty-slot-held-cleanly +ax-true+))))

     (requirement "REQ-ACT-005/fenced-failover-and-same-node-guard"
       (vec :and
            (vec := :split-brain-observed +ax-false+)
            (in-scenario "fenced-failover-and-same-node-reboot"
              (vec := :failover-fenced-ok +ax-true+)
              (given (vec := :backend "disk-fsync") (vec := :same-node-guard-enforced +ax-true+))
              (given (vec := :backend "memory") (vec := :same-node-guard-enforced +ax-false+)))))

     (requirement "REQ-ACT-009/snapshot-tail-and-dedup-recovery"
       (vec :and
            (vec := :double-applied +ax-false+)
            (in-scenario "snapshot-tail-and-dedup-recovery"
              (vec := :tellus-contract-ok +ax-true+)
              (vec :<= 1 :snapshots-saved)
              (vec :<= 1 :recoveries-completed)
              (given (vec := :backend "disk-fsync")
                (vec := :reboot-recovered-ok +ax-true+)
                (vec := :dedup-replayed-after-reboot +ax-true+))
              (given (vec := :backend "memory")
                (vec := :reboot-recovered-ok +ax-false+)
                (vec := :dedup-replayed-after-reboot +ax-false+)))))

     (requirement "REQ-ACT-009/corruption-and-torn-tail-fail-closed"
       (vec :and
            (vec := :silent-data-loss +ax-false+)
            (in-scenario "corruption-and-torn-tail-matrix"
              (given (vec := :backend "disk-fsync")
                (vec := :newest-torn-tail-truncated +ax-true+)
                (vec := :sealed-torn-tail-failed-closed +ax-true+)
                (vec := :corrupt-disk-failed-closed +ax-true+))
              (given (vec := :backend "memory")
                (vec := :newest-torn-tail-truncated +ax-false+)
                (vec := :sealed-torn-tail-failed-closed +ax-false+)
                (vec := :corrupt-disk-failed-closed +ax-false+)))))

     (requirement "REQ-ACT-008/passivation-guard-and-fixed-metrics"
       (vec :and
            (vec := :metrics-series-count 24)
            (vec := :metrics-json-key-count 24)
            (vec := :metrics-keys-match +ax-true+)
            (in-scenario "passivation-guard-and-fixed-metrics"
              (vec := :passivation-guard-held +ax-true+)
              (vec := :passivated-and-recovered +ax-true+)
              (vec :<= 1 :recoveries-completed))))

     (requirement "control/actor-cluster-matrix-completeness"
       (together
        (ax-concat
         (vec (outside-scenario "bodega-0rtt-and-dirty-hold"
                (vec := :zero-rtt-backup-reads 0)
                (vec := :dirty-slot-held-cleanly +ax-false+))
              (outside-scenario "fenced-failover-and-same-node-reboot"
                (vec := :failover-fenced-ok +ax-false+)
                (vec := :same-node-guard-enforced +ax-false+))
              (outside-scenario "snapshot-tail-and-dedup-recovery"
                (vec := :tellus-contract-ok +ax-false+)
                (vec := :reboot-recovered-ok +ax-false+)
                (vec := :dedup-replayed-after-reboot +ax-false+)
                (vec := :snapshots-saved 0))
              (outside-scenario "corruption-and-torn-tail-matrix"
                (vec := :newest-torn-tail-truncated +ax-false+)
                (vec := :sealed-torn-tail-failed-closed +ax-false+)
                (vec := :corrupt-disk-failed-closed +ax-false+))
              (outside-scenario "passivation-guard-and-fixed-metrics"
                (vec := :passivation-guard-held +ax-false+)
                (vec := :passivated-and-recovered +ax-false+))
              (given (vec :and
                          (vec :not (vec := :scenario "snapshot-tail-and-dedup-recovery"))
                          (vec :not (vec := :scenario "passivation-guard-and-fixed-metrics")))
                (vec := :recoveries-completed 0)))
         (status-matrix :backend backends :scenario outcomes)))))))
