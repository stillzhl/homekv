;;;; Spec 0018. Check slot references and shared read views on the memory
;;;; path. Check shared-log recovery and compatibility on the WAL path.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/actor-write-amp-contracts"
  :domains (dict :surface #("memory-and-consensus" "shared-wal-and-boundaries"))
  :observations (ax-merge
                 repository-observations
                 (dict :ephemeral-store-bounded-ok :bool
                       :slot-ref-commit-and-slim-state-ok :bool
                       :unified-fast-view-ok :bool
                       :actor-wal-mode-cli-ok :bool
                       :shared-wal-batch-and-gc-ok :bool
                       :shared-wal-r3-zero-mut-ok :bool
                       :default-per-stream-compat-ok :bool
                       :axl-macro-parity-ok :bool
                       :bench-jsons-count :nat
                       :docs-and-roadmap-ok :bool))
  :invariants
  (vec
   (on-surface "memory-and-consensus"
     "REQ-WA-001-004/memory-slot-ref-and-fast-view"
     :ephemeral-store-bounded-ok :slot-ref-commit-and-slim-state-ok
     :unified-fast-view-ok :actor-wal-mode-cli-ok)

   (on-surface "shared-wal-and-boundaries"
     "REQ-WA-005-006/shared-wal-r3-parity-and-docs"
     :shared-wal-batch-and-gc-ok :shared-wal-r3-zero-mut-ok
     :default-per-stream-compat-ok :axl-macro-parity-ok
     (vec := :bench-jsons-count 14)
     :docs-and-roadmap-ok)

   (requirement "REQ-WA-006/boundaries-and-invariants"
     repository-checks)

   (on-surface "memory-and-consensus"
     "control/actor-write-amp-surface-separation"
     (vec := :shared-wal-r3-zero-mut-ok +ax-false+))))
