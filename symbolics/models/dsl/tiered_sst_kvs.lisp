;;;; Spec 0020. Check separated values, compaction and integrity independently
;;;; of actor checkpoint selection and the three recorded benchmark files.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/tiered-sst-kvs-contracts"
  :domains (dict :surface #("engine-and-integrity" "actor-bench-and-boundaries"))
  :observations (ax-merge
                 repository-observations
                 (dict :kv-sep-and-compaction-ok :bool
                       :gc-drains-l0-no-resurrect-ok :bool
                       :r3-integrity-zero-mut-ok :bool
                       :cold-eviction-hydration-ok :bool
                       :footer-53b-and-overflow-guard-ok :bool
                       :actor-sst-kvs-contracts-ok :bool
                       :default-atomic-snapshot-compat-ok :bool
                       :checkpoint-cli-fail-closed-ok :bool
                       :axl-macro-parity-ok :bool
                       :prior-bench-jsons-count :nat
                       :spec0020-bench-jsons-ok :bool
                       :spec0020-bench-jsons-count :nat
                       :docs-and-adr0006-ok :bool))
  :invariants
  (vec
   (on-surface "engine-and-integrity"
     "REQ-TS-001-003/sst-kvs-engine-r3-and-eviction"
     :kv-sep-and-compaction-ok :gc-drains-l0-no-resurrect-ok
     :r3-integrity-zero-mut-ok :cold-eviction-hydration-ok
     :footer-53b-and-overflow-guard-ok)

   (on-surface "actor-bench-and-boundaries"
     "REQ-TS-004-006/actor-cli-bench-parity-and-docs"
     :actor-sst-kvs-contracts-ok :default-atomic-snapshot-compat-ok
     :checkpoint-cli-fail-closed-ok :axl-macro-parity-ok
     (vec := :prior-bench-jsons-count 14)
     :spec0020-bench-jsons-ok
     (vec := :spec0020-bench-jsons-count 3)
     :docs-and-adr0006-ok)

   (requirement "REQ-TS-006/boundaries-and-invariants"
     repository-checks)

   (on-surface "engine-and-integrity"
     "control/tiered-sst-kvs-surface-separation"
     (vec := :actor-sst-kvs-contracts-ok +ax-false+))))
