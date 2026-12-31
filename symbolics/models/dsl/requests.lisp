;;;; Spec 0001 §3–4 and Spec 0005. One key, one request pair, stable RF=3.
;;;; Role and connectivity are chosen before invoking the request handler.
;;;; "logged" is the set of reopened WALs containing the same applied entry.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/replicated-request"
  :domains (dict :leader-target #(:ax/false :ax/true)
                 :reachable-count #(1 2 3)
                 :correct-shard #(:ax/false :ax/true))
  :observations (dict :target :nat
                      :leader :nat
                      :reachable :ids
                      :logged :ids
                      :ack :bool
                      :read-served :bool
                      :read-value :text
                      :applied-value :text
                      :write-wrong-shard :bool
                      :read-wrong-shard :bool)
  :invariants
  (vec
   (requirement "REQ-M3-MEM-001/fixture"
     (vec :and
          (vec :member (set-of 1 2 3) :leader)
          (vec :member (set-of 1 2 3) :target)
          (vec := :leader-target (vec := :target :leader))
          (vec :member :reachable :target)
          (vec := (vec :majority (set-of 1 2 3) :reachable) (vec :<= 2 :reachable-count))))

   (requirement "REQ-M3-WRITE-002/routing"
     (given (vec :not :correct-shard)
       :write-wrong-shard
       :read-wrong-shard))

   (requirement "REQ-CONS-002/leader-only"
     (given :ack
       :correct-shard
       (vec := :target :leader)))

   (requirement "REQ-CONS-005/minority"
     (given :ack (vec :majority (set-of 1 2 3) :reachable)))

   (requirement "REQ-DUR-005/reopened-wal-quorum"
     (given :ack (vec :majority (set-of 1 2 3) :logged)))

   (requirement "REQ-M3-WRITE-004/local-apply"
     (given :ack (vec := :applied-value "committed")))

   (requirement "REQ-M3-READ-003/authoritative"
     (given :read-served
       :correct-shard
       (vec := :target :leader)
       (vec :majority (set-of 1 2 3) :reachable)))

   (requirement "REQ-CONS-001/read-after-write"
     (given (vec :and :ack :read-served) (vec := :read-value "committed")))

   (requirement "control/healthy-progress"
     (given (vec :and :leader-target :correct-shard (vec :<= 2 :reachable-count))
       :ack
       :read-served))))
