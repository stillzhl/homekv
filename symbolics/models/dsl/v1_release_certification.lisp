;;;; Spec 0016. Check disclosures and recorded benchmark results separately
;;;; from the live v1 API. The records are non-authoritative.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/v1-release-certification-contracts"
  :domains (dict :surface #("bench-and-docs" "release-and-boundaries"))
  :observations (dict :all-json-non-authoritative :bool
                      :single-p64-wins-all :bool
                      :resp3-p1-wins-all :bool
                      :compact-p1-disclosed-tail-win :bool
                      :single-telemetry-ok :bool
                      :actor-mem-scaling-n3-n6-n9-n12 :bool
                      :actor-wal-scaling-n3-n6-n9-n12 :bool
                      :actor-n12-wins-cluster :bool
                      :cluster-telemetry-ok :bool
                      :cluster-8020-and-raft-ok :bool
                      :tier4-reconfig-ms-pos :bool
                      :tier4-failover-ms-pos :bool
                      :tier4-lost-keys :nat
                      :tier4-split-brain :nat
                      :report-digests-verified :bool
                      :adr-0006-present :bool
                      :roadmap-six-tracks-verified :bool
                      :readme-and-changelog-v100 :bool
                      :release-profile-thin-lto :bool
                      :fast-release-profile-present :bool
                      :release-workflow-bins :nat
                      :cargo-version-100 :bool
                      :lock-version-100 :bool
                      :lock-package-count :nat
                      :specs-verified-count :nat
                      :live-healthz-v100 :bool
                      :live-single-series :nat
                      :live-v1-crud-ok :bool
                      :live-v2-status :nat
                      :hkvv1bench-help-ok :bool
                      :dp-series-count :nat
                      :actor-series-count :nat
                      :vopr-base-mutations-len :nat
                      :formal-proofs :nat
                      :formal-witnesses :nat
                      :formal-mutants :nat
                      :formal-total :nat
                      :protected-modules-present :nat
                      :client-rs-present :nat
                      :pinned-requirements-matched :nat)
  :invariants
  (vec
   (on-surface "bench-and-docs"
     "REQ-C4-001-003/benchmark-victories-telemetry-and-honesty"
     :all-json-non-authoritative :single-p64-wins-all :resp3-p1-wins-all
     :compact-p1-disclosed-tail-win :single-telemetry-ok
     :actor-mem-scaling-n3-n6-n9-n12 :actor-wal-scaling-n3-n6-n9-n12
     :actor-n12-wins-cluster :cluster-telemetry-ok :cluster-8020-and-raft-ok
     :tier4-reconfig-ms-pos :tier4-failover-ms-pos
     (vec := :tier4-lost-keys 0)
     (vec := :tier4-split-brain 0))

   (on-surface "bench-and-docs"
     "REQ-C4-005/docs-digests-and-release-workflow"
     :report-digests-verified :adr-0006-present :roadmap-six-tracks-verified
     :readme-and-changelog-v100 :release-profile-thin-lto
     :fast-release-profile-present
     (vec := :release-workflow-bins 5))

   (on-surface "release-and-boundaries"
     "REQ-C4-006/live-v100-api-and-specs-verified"
     :cargo-version-100 :lock-version-100
     (vec := :lock-package-count 330)
     (vec := :specs-verified-count 16)
     :live-healthz-v100
     (vec := :live-single-series 33)
     :live-v1-crud-ok
     (vec := :live-v2-status 404)
     :hkvv1bench-help-ok)

   (requirement "REQ-C4-007/series-formal-and-boundaries"
     v1-release-checks)

   (on-surface "bench-and-docs"
     "control/v1-release-surface-separation"
     (vec := :live-healthz-v100 +ax-false+))))
