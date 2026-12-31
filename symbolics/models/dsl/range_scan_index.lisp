;;;; Spec 0019. Exercise scan ordering and admission across both cluster
;;;; modes. The index lifetime checks include reclamation and drop cleanup.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/range-scan-index-contracts"
  :domains (dict :surface #("seqlock"
                            "scan-order-ttl"
                            "actor-raft-modes"
                            "wire-rbac"
                            "memory-accounting"
                            "repo-compat"))
  :observations (ax-merge
                 repository-observations
                 (dict :seqlock-atomic-batch-ok :bool
                       :seqlock-epoch-pin-reentrancy-ok :bool
                       :seqlock-poison-fail-closed-ok :bool
                       :seqlock-drop-cleanup-ok :bool
                       :scan-order-and-ttl-ok :bool
                       :scan-prefix-ff-and-empty-ok :bool
                       :scan-cursor-bounds-ok :bool
                       :scan-kway-merge-ok :bool
                       :actor-fast-view-lease-and-scope-ok :bool
                       :actor-local-one-and-eventual-ok :bool
                       :actor-quorum-primary-fallback-ok :bool
                       :actor-held-range-lifecycle-ok :bool
                       :raft-linearizable-barrier-ok :bool
                       :wire-tags-and-prealloc-ok :bool
                       :wire-frame-budget-ok :bool
                       :security-shard-scan-readonly-ok :bool
                       :http-grpc-resp-proto-ok :bool
                       :btree-accounting-exact-ok :bool
                       :skiplist-replace-retires-value-only-ok :bool
                       :skiplist-reclaim-drains-zero-ok :bool
                       :axl-macro-parity-ok :bool
                       :bench-jsons-count :nat
                       :docs-and-adr0004-ok :bool
                       :stdio-hygiene-ok :bool))
  :invariants
  (vec
   (on-surface "seqlock"
     "REQ-RS-001/seqlock-batch-epoch-poison-and-drop"
     :seqlock-atomic-batch-ok :seqlock-epoch-pin-reentrancy-ok
     :seqlock-poison-fail-closed-ok :seqlock-drop-cleanup-ok)

   (on-surface "scan-order-ttl"
     "REQ-RS-002/scan-order-ttl-prefix-cursor-and-kway"
     :scan-order-and-ttl-ok :scan-prefix-ff-and-empty-ok :scan-cursor-bounds-ok
     :scan-kway-merge-ok)

   (on-surface "actor-raft-modes"
     "REQ-RS-003/actor-and-raft-scan-modes"
     :actor-fast-view-lease-and-scope-ok :actor-local-one-and-eventual-ok
     :actor-quorum-primary-fallback-ok :actor-held-range-lifecycle-ok
     :raft-linearizable-barrier-ok)

   (on-surface "wire-rbac"
     "REQ-RS-004-005/wire-rbac-and-public-gateways"
     :wire-tags-and-prealloc-ok :wire-frame-budget-ok
     :security-shard-scan-readonly-ok :http-grpc-resp-proto-ok)

   (on-surface "memory-accounting"
     "REQ-RS-001/memory-accounting-exact"
     :btree-accounting-exact-ok :skiplist-replace-retires-value-only-ok
     :skiplist-reclaim-drains-zero-ok)

   (on-surface "repo-compat"
     "REQ-RS-006/repo-compat-and-axl-parity"
     :axl-macro-parity-ok
     (vec := :bench-jsons-count 14)
     :docs-and-adr0004-ok :stdio-hygiene-ok)

   (requirement "REQ-RS-006/boundaries-and-invariants"
     repository-checks)

   (on-surface "seqlock"
     "control/range-scan-index-surface-separation"
     (vec := :axl-macro-parity-ok +ax-false+))))
