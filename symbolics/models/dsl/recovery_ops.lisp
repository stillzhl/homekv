;;;; Native Common Lisp relation model for HomeKV WAL inspection and recovery.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/wal-inspection-and-recovery"
  :domains (dict :purge #("none" "purged")
                 :scenario #("healthy" "orphan-staging" "torn-tail" "trunc-acked"
                             "bitflip-sealed" "missing-segment" "corrupt-meta"))
  :observations (dict :read-only :bool
                      :inspect-status :text
                      :has-torn-candidate :bool
                      :has-corrupt-finding :bool
                      :orphan-reported :bool
                      :opened :bool
                      :expected-records :nat
                      :recovered-records :nat
                      :exact-prefix :bool
                      :metrics-fixed :bool)
  :invariants
  (vec
   (requirement "control/nonempty-fixture"
     (vec :< 0 :expected-records))

   (requirement "REQ-M5-OPS-001/inspect-never-mutates-disk"
     (vec := :read-only +ax-true+))

   (requirement "REQ-M5-OPS-002/status-classification"
     (vec :and
          (given (vec :or (vec := :scenario "healthy") (vec := :scenario "orphan-staging"))
            (vec := :inspect-status "ok"))
          (in-scenario "torn-tail" (vec := :inspect-status "torn_tail"))
          (given (vec :or
                      (vec := :scenario "trunc-acked")
                      (vec := :scenario "bitflip-sealed")
                      (vec := :scenario "missing-segment")
                      (vec := :scenario "corrupt-meta"))
            (vec := :inspect-status "corrupt"))))

   (requirement "REQ-M5-OPS-002/torn-tail-distinct-from-corruption"
     (vec :and
          (vec := :has-torn-candidate (vec := :scenario "torn-tail"))
          (vec := :has-corrupt-finding (vec := :inspect-status "corrupt"))))

   (requirement "REQ-M5-OPS-001/orphan-and-staging-reported"
     (vec := :orphan-reported (vec := :scenario "orphan-staging")))

   (requirement "REQ-M5-OPS-002/verify-matches-open-admission"
     (vec := :opened (vec :not (vec := :inspect-status "corrupt"))))

   (requirement "REQ-M5-REC-001/bounded-post-purge-replay"
     (given :opened
       (vec := :recovered-records :expected-records)
       (vec := :exact-prefix +ax-true+)))

   (requirement "REQ-M5-OPS-003/bounded-metrics-cardinality"
     (vec := :metrics-fixed +ax-true+))))
