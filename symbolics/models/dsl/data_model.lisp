;;;; Spec 0008 §2–§6. Bounded 6x6 initial-state x operation matrix over ShardData.
;;;; Exercises typed entries, monotonic versions, WrongType isolation, CAS
;;;; preconditions, logical_bytes & structural invariants, deterministic replay,
;;;; and idempotency token deduplication.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/data-model-contracts"
  :domains (dict :initial #("absent" "bytes-text" "bytes-int" "int64" "hash" "zset")
                 :op #("set-nx" "cas-ver-mismatch" "incr" "hset" "zadd-gt-ch" "dedup-retry"))
  :observations (dict :before-live :bool
                      :before-version :nat
                      :before-digest :text
                      :status :text
                      :outcome :text
                      :after-live :bool
                      :after-version :nat
                      :after-digest :text
                      :retry-outcome :text
                      :retry-version :nat
                      :retry-digest :text
                      :final-digest :text
                      :replay-digest :text
                      :dedup-hits :nat
                      :logical-bytes :nat
                      :metrics-logical-bytes :nat
                      :expected-bytes :nat
                      :structural-ok :bool)
  :invariants
  (vec
   (requirement "control/initial-fixture"
     (vec :and
          (vec := :before-live (vec :not (vec := :initial "absent")))
          (given :before-live (vec := :before-version 1))
          (given (vec :not :before-live) (vec := :before-version 0))
          (nonempty :before-digest)
          (nonempty :outcome)))

   (requirement "REQ-DM-TYPE-001/live-version"
     (vec :and
          (given :after-live (vec :<= 1 :after-version))
          (given (vec :not :after-live) (vec := :after-version 0))
          (given (vec := :status "applied")
            (vec :not (vec := :after-digest :before-digest))
            (given :before-live (vec :< :before-version :after-version))
            (given (vec :not :before-live) (vec := :after-version 1)))))

   (requirement "REQ-DM-TYPE-001/failed-op-preservation"
     (given (vec :or (vec := :status "cas-rejected") (vec := :status "wrong-type"))
       (vec := :after-version :before-version)
       (vec := :after-digest :before-digest)))

   (requirement "REQ-DM-CAS-004/precondition-outcome"
     (vec :and
          (given (vec := :op "set-nx")
            (given (vec := :initial "absent") (vec := :status "applied"))
            (given (vec :not (vec := :initial "absent")) (vec := :status "cas-rejected")))
          (given (vec := :op "cas-ver-mismatch") (vec := :status "cas-rejected"))))

   (requirement "REQ-DM-TYPE-002/wrong-type-isolation"
     (vec :and
          (given (vec := :op "incr")
            (given (vec :member (set-of "bytes-text" "hash" "zset") :initial)
              (vec := :status "wrong-type"))
            (given (vec :member (set-of "absent" "bytes-int" "int64") :initial)
              (vec := :status "applied")))
          (given (vec := :op "hset")
            (given (vec :member (set-of "bytes-text" "bytes-int" "int64" "zset") :initial)
              (vec := :status "wrong-type"))
            (given (vec :member (set-of "absent" "hash") :initial)
              (vec := :status "applied")))
          (given (vec := :op "zadd-gt-ch")
            (given (vec :member (set-of "bytes-text" "bytes-int" "int64" "hash") :initial)
              (vec := :status "wrong-type"))
            (given (vec :member (set-of "absent" "zset") :initial)
              (vec := :status "applied")))
          (given (vec := :op "dedup-retry") (vec := :status "applied"))))

   (requirement "REQ-DM-BASE-005/logical-bytes-and-structural"
     (vec :and
          (vec := :structural-ok +ax-true+)
          (vec := :logical-bytes :expected-bytes)
          (vec := :metrics-logical-bytes :expected-bytes)))

   (requirement "REQ-DM-BASE-006/deterministic-replay"
     (vec :and (vec :not (vec := :final-digest "")) (vec := :replay-digest :final-digest)))

   (requirement "REQ-DM-DEDUP-003/duplicate-token-replay"
     (vec :and
          (given (vec := :op "dedup-retry")
            (vec := :retry-outcome :outcome)
            (vec := :retry-version :after-version)
            (vec := :retry-digest :after-digest)
            (vec := :dedup-hits 1))
          (given (vec :not (vec := :op "dedup-retry")) (vec := :dedup-hits 0))))))
