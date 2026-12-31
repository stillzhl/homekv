;;;; Spec 0015. Check the public APIs and the RESP gateway separately from
;;;; actor handoff, local reads and read-only WAL inspection.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/gateway-and-admin-ops-contracts"
  :domains (dict :surface #("gateway-apis-and-resp" "actor-fastpath-and-wal"))
  :observations (dict :http-v1-crud-ok :bool
                      :http-v2-status :nat
                      :http-framing-guards-ok :bool
                      :http-rbac-ok :bool
                      :grpc-homekv-v1-ok :bool
                      :legacy-m0-shims :nat
                      :live-v1-rejected-fail-closed :bool
                      :live-v1-frames-rejected-pos :bool
                      :live-v2-pipelined-ok :bool
                      :zero-println-in-servers :bool
                      :single-series-count :nat
                      :actor-http-series-count :nat
                      :raft-series-count :nat
                      :release-v100-staged :bool
                      :shard-align-bytes :nat
                      :pipeline-buffer-bytes :nat
                      :sync-fast-path-ok :bool
                      :release-lto-thin :bool
                      :release-cgu-one :bool
                      :hkvwal-unrestricted-bin :bool
                      :resp-hello23-ok :bool
                      :resp-auth-enforced :bool
                      :resp-collections-ok :bool
                      :resp-cluster-and-role-ok :bool
                      :resp-moved-emitted :bool
                      :resp-crossslot-rejected :bool
                      :transfer-peer-ack-ok :bool
                      :split-brain-count :nat
                      :fast-view-0rtt-ok :bool
                      :fast-view-dirty-fallback-ok :bool
                      :wal-torn-tail-status-ok :bool
                      :wal-sealed-corrupt-detected :bool
                      :wal-mutations :nat
                      :wal-orphan-tmp-preserved :bool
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
   (on-surface "gateway-apis-and-resp"
     "REQ-C3-001-002/v1-http-grpc-and-live-v2-only"
     :http-v1-crud-ok
     (vec := :http-v2-status 404)
     :http-framing-guards-ok :http-rbac-ok :grpc-homekv-v1-ok
     (vec := :legacy-m0-shims 0)
     :live-v1-rejected-fail-closed :live-v1-frames-rejected-pos
     :live-v2-pipelined-ok :zero-println-in-servers
     (vec := :single-series-count 33)
     (vec := :actor-http-series-count 61)
     (vec := :raft-series-count 31)
     :release-v100-staged)

   (on-surface "gateway-apis-and-resp"
     "REQ-C3-003-004/engine-align-pipeline-and-release-lto"
     (vec := :shard-align-bytes 64)
     (vec := :pipeline-buffer-bytes 65536)
     :sync-fast-path-ok :release-lto-thin :release-cgu-one
     :hkvwal-unrestricted-bin)

   (on-surface "gateway-apis-and-resp"
     "REQ-C3-007/resp23-auth-moved-and-crossslot"
     :resp-hello23-ok :resp-auth-enforced :resp-collections-ok
     :resp-cluster-and-role-ok :resp-moved-emitted :resp-crossslot-rejected)

   (on-surface "actor-fastpath-and-wal"
     "REQ-C3-005-006/actor-peer-ack-fastview-and-hkvwal-readonly"
     :transfer-peer-ack-ok
     (vec := :split-brain-count 0)
     :fast-view-0rtt-ok :fast-view-dirty-fallback-ok :wal-torn-tail-status-ok
     :wal-sealed-corrupt-detected
     (vec := :wal-mutations 0)
     :wal-orphan-tmp-preserved)

   (requirement "REQ-C3-009/series-formal-and-boundaries"
     v1-release-checks)

   (on-surface "gateway-apis-and-resp"
     "control/gateway-admin-surface-separation"
     (vec := :wal-torn-tail-status-ok +ax-false+))))
