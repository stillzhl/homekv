;;;; Spec 0012 — Bounded v0.4.0 release-readiness contracts across single, actor, and raft modes.
;;;; Emitted to static Canonical v1 `symbolics/models/release_readiness.edn` via `symbolics/emit`.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(let ((max-header-bytes 8192)
      (expected-single-series 33)
      (expected-actor-series 61)
      (expected-raft-series 31)
      (max-metrics-series 128)
      (expected-cargo-metadata-fields 8)
      (expected-spec0009-pass-rows 26)
      (expected-hkvctl-families 6)
      (expected-release-artifacts 8)
      (modes #("single" "actor" "raft")))
  (defrelation "homekv/release-readiness-contracts"
    :domains (dict :mode modes)
    :observations (dict :todo-count :nat
                        :homekv-println-count :nat
                        :cargo-version-ok :bool
                        :cargo-metadata-fields :nat
                        :actor-metrics-const-24 :bool
                        :dp-metrics-const-24 :bool
                        :stdout-payload-leaks :nat
                        :sigterm-exit-code :nat
                        :sigint-exit-code :nat
                        :actor-xor-missing-rejected :bool
                        :actor-xor-both-rejected :bool
                        :wal-durable-after-restart :bool
                        :healthz-status :nat
                        :readyz-status :nat
                        :metrics-status :nat
                        :metrics-content-type-ok :bool
                        :not-found-status :nat
                        :method-not-allowed-status :nat
                        :exact-header-status :nat
                        :oversize-header-bytes :nat
                        :oversize-header-status :nat
                        :series-base :nat
                        :series-after-churn :nat
                        :hkvctl-families-passed :nat
                        :spec0009-verified :bool
                        :spec0009-pass-rows :nat
                        :spec0009-pending-rows :nat
                        :release-artifacts-present :nat)
    :invariants
    (vec
     (requirement "REQ-REL-001/packaging-and-src-hygiene"
       (vec :and
            (vec := :todo-count 0)
            (vec := :homekv-println-count 0)
            (vec := :cargo-version-ok +ax-true+)
            (vec := :cargo-metadata-fields expected-cargo-metadata-fields)
            (vec := :actor-metrics-const-24 +ax-true+)
            (vec := :dp-metrics-const-24 +ax-true+)))

     (requirement "REQ-REL-002/shutdown-and-stdout-hygiene"
       (vec :and
            (vec := :stdout-payload-leaks 0)
            (vec := :sigterm-exit-code 0)
            (given (vec := :mode "single") (vec := :sigint-exit-code 0))))

     (requirement "REQ-REL-003/actor-fail-closed-and-durability"
       (vec :and
            (given (vec := :mode "actor")
              (vec := :actor-xor-missing-rejected +ax-true+)
              (vec := :actor-xor-both-rejected +ax-true+)
              (vec := :wal-durable-after-restart +ax-true+))
            (given (vec := :mode "raft") (vec := :wal-durable-after-restart +ax-true+))
            (given (vec :not (vec := :mode "actor"))
              (vec := :actor-xor-missing-rejected +ax-false+)
              (vec := :actor-xor-both-rejected +ax-false+))))

     (requirement "REQ-REL-004/http-bounds-and-fixed-cardinality"
       (vec :and
            (vec := :healthz-status 200)
            (vec := :readyz-status 200)
            (vec := :metrics-status 200)
            (vec := :metrics-content-type-ok +ax-true+)
            (vec := :not-found-status 404)
            (vec := :method-not-allowed-status 405)
            (vec := :exact-header-status 200)
            (vec :< max-header-bytes :oversize-header-bytes)
            (vec := :oversize-header-status 431)
            (vec := :series-base :series-after-churn)
            (vec :<= :series-base max-metrics-series)
            (given (vec := :mode "single") (vec := :series-base expected-single-series))
            (given (vec := :mode "actor") (vec := :series-base expected-actor-series))
            (given (vec := :mode "raft") (vec := :series-base expected-raft-series))))

     (requirement "REQ-REL-005/hkvctl-v2-families"
       (vec :and
            (given (vec := :mode "single")
              (vec := :hkvctl-families-passed expected-hkvctl-families))
            (given (vec :or (vec := :mode "actor") (vec := :mode "raft"))
              (vec :<= 1 :hkvctl-families-passed))))

     (requirement "REQ-REL-006/release-artifacts-and-spec0009"
       (vec :and
            (vec := :spec0009-verified +ax-true+)
            (vec := :spec0009-pass-rows expected-spec0009-pass-rows)
            (vec := :spec0009-pending-rows 0)
            (vec := :release-artifacts-present expected-release-artifacts)))

     (requirement "control/release-mode-matrix-completeness"
       (given (vec := :mode "single") (vec := :wal-durable-after-restart +ax-false+))))))
