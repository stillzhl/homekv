;;;; Spec 0017. Eventual replication is opt-in. The default must stay strong
;;;; and the fast replication hub is limited to InsecureDev.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/tunable-consistency-contracts"
  :domains (dict :surface #("impl-and-security" "bench-and-boundaries"))
  :observations (ax-merge
                 repository-observations
                 (dict :cli-consistency-flag-ok :bool
                       :admin-proto-tag-10-ok :bool
                       :eventual-shard-align-std-lock-ok :bool
                       :fast-repl-insecure-dev-only :bool
                       :batcher-caps-and-shutdown-ok :bool
                       :local-lease-gated-on-linearizable :bool
                       :live-homekv-default-strong-ok :bool
                       :live-cli-fail-closed-ok :bool
                       :new-jsons-count :nat
                       :all-jsons-non-authoritative :bool
                       :report-digests-verified :bool
                       :eventual-cells-verified :nat
                       :eventual-n12-wins-ok :bool
                       :honest-disclosures-ok :bool
                       :axl-macro-parity-ok :bool
                       :docs-consistency-and-roadmap-ok :bool))
  :invariants
  (vec
   (on-surface "impl-and-security"
     "REQ-C5-001-002/cli-admin-fastpath-and-security"
     :cli-consistency-flag-ok :admin-proto-tag-10-ok
     :eventual-shard-align-std-lock-ok :fast-repl-insecure-dev-only
     :batcher-caps-and-shutdown-ok :local-lease-gated-on-linearizable
     :live-homekv-default-strong-ok :live-cli-fail-closed-ok)

   (on-surface "bench-and-boundaries"
     "REQ-C5-003/eventual-benchmarks-digests-and-disclosures"
     (vec := :new-jsons-count 3)
     :all-jsons-non-authoritative :report-digests-verified
     (vec := :eventual-cells-verified 60)
     :eventual-n12-wins-ok :honest-disclosures-ok :axl-macro-parity-ok
     :docs-consistency-and-roadmap-ok)

   (requirement "REQ-C5-004/boundaries-and-invariants"
     repository-checks)

   (on-surface "impl-and-security"
     "control/tunable-consistency-surface-separation"
     (vec := :report-digests-verified +ax-false+))))
