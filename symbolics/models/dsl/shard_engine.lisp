;;;; Spec 0008 M8-T2. Bounded 2x6 route x operation matrix over local ShardEngine.
;;;; Exercises owned vs wrong-shard admission isolation, inline logical_bytes and
;;;; per-type key accounting, empty-container cleanup, SimClock TTL determinism,
;;;; idempotency token deduplication, and fixed 22-field metrics cardinality.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/local-shard-contracts"
  :domains (dict :route #("owned" "wrong-shard")
                 :op #("put-get-legacy" "cas-if-absent" "incr" "hset-hdel-empty"
                       "ttl-expire-simclock" "dedup-retry"))
  :observations (dict :status :text
                      :secondary-status :text
                      :wrong-shard-rejected :bool
                      :before-mutations :nat
                      :after-mutations :nat
                      :before-digest :text
                      :after-digest :text
                      :replay-digest :text
                      :shard-key-count :nat
                      :v2-type-sum :nat
                      :shard-logical-bytes :nat
                      :v2-logical-bytes :nat
                      :expected-bytes :nat
                      :empty-metrics-keys :nat
                      :after-metrics-keys :nat
                      :metrics-keys-match :bool
                      :cas-succeeded :nat
                      :active-expirations :nat
                      :dedup-hits :nat)
  :invariants
  (vec
   (requirement "REQ-DM-BASE-002/wrong-shard-isolation"
     (given (vec :or (vec := :route "wrong-shard") :wrong-shard-rejected)
       :wrong-shard-rejected
       (vec := :status "wrong-shard")
       (vec := :after-mutations :before-mutations)
       (vec := :after-digest :before-digest)))

   (requirement "REQ-DM-TYPE-009/inline-logical-bytes"
     (vec :and
          (vec := :shard-logical-bytes :v2-logical-bytes)
          (vec := :shard-logical-bytes :expected-bytes)
          (vec := :shard-key-count :v2-type-sum)))

   (requirement "REQ-DM-BASE-006/dst-clock-determinism"
     (vec :and
          (nonempty :before-digest)
          (nonempty :after-digest)
          (vec := :replay-digest :after-digest)))

   (requirement "REQ-DM-OPS-001/fixed-metrics-keys"
     (fixed-metrics :empty-metrics-keys :after-metrics-keys :metrics-keys-match 22))

   (requirement "control/route-completeness"
     (vec :and
          (given (vec := :route "owned")
            (vec := :status "applied")
            (vec :not :wrong-shard-rejected)
            (vec := :before-mutations 0)
            (vec :< :before-mutations :after-mutations)
            (vec :not (vec := :after-digest :before-digest))
            (given (vec := :op "put-get-legacy") (vec := :secondary-status "found"))
            (given (vec := :op "cas-if-absent")
              (vec := :secondary-status "none")
              (vec := :cas-succeeded 1))
            (given (vec := :op "incr") (vec := :secondary-status "none"))
            (given (vec := :op "hset-hdel-empty") (vec := :secondary-status "emptied"))
            (given (vec := :op "ttl-expire-simclock")
              (vec := :secondary-status "expired")
              (vec := :active-expirations 1))
            (given (vec := :op "dedup-retry")
              (vec := :secondary-status "replayed")
              (vec := :dedup-hits 1)
              (vec := :after-mutations 1))
            (given (vec :member (set-of "put-get-legacy" "cas-if-absent" "incr" "dedup-retry") :op)
              (vec := :shard-key-count 1)
              (vec :< 0 :shard-logical-bytes))
            (given (vec :member (set-of "hset-hdel-empty" "ttl-expire-simclock") :op)
              (vec := :shard-key-count 0)
              (vec := :shard-logical-bytes 0)))
          (given (vec := :route "wrong-shard")
            (vec := :before-mutations 1)
            (vec := :shard-key-count 1)
            (vec :< 0 :shard-logical-bytes)
            (given (vec :member (set-of "put-get-legacy" "hset-hdel-empty" "ttl-expire-simclock" "dedup-retry") :op)
              (vec := :secondary-status "wrong-shard"))
            (given (vec :member (set-of "cas-if-absent" "incr") :op)
              (vec := :secondary-status "none")))))))
