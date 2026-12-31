;;;; Spec 0014. Public endpoints test client authentication and credentials.
;;;; Raft peers must reject plaintext and optional or untrusted certificates.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/transport-security-contracts"
  :domains (dict :surface #("data-grpc-http" "raft-peer-mtls"))
  :observations (dict :tls13-ok :bool
                      :tls12-ok :bool
                      :downgrade-rejected :bool
                      :plaintext-rejected :bool
                      :mtls-require-accepted :bool
                      :mtls-missing-rejected :bool
                      :mtls-untrusted-rejected :bool
                      :handshake-timeout-rejected :bool
                      :handshake-timeout-ms :nat
                      :tcp-nodelay-enabled :bool
                      :buffer-bytes :nat
                      :rotation-zero-downtime :bool
                      :corrupt-reload-preserved :bool
                      :hsau-valid-accepted :bool
                      :hsau-bad-no-fallback :bool
                      :hk-replay-mtls-ok :bool
                      :constant-time-token-table :bool
                      :rbac-commands-checked :nat
                      :rbac-readonly-writes-denied :nat
                      :hot-path-crypto-ops :nat
                      :http-bearer-fail-closed :bool
                      :grpc-bearer-fail-closed :bool
                      :startup-matrix-ok :bool
                      :secret-leaks :nat
                      :raft-mtls-rpcs-ok :nat
                      :raft-optional-rejected :bool
                      :raft-plaintext-rejected :bool
                      :raft-missing-cert-rejected :bool
                      :raft-untrusted-cert-rejected :bool
                      :raft-header-len :nat
                      :cargo-offline-deps-ok :bool
                      :formal-proofs :nat
                      :formal-witnesses :nat
                      :formal-mutants :nat
                      :formal-total :nat
                      :actor-series-count :nat
                      :dp-series-count :nat
                      :vopr-base-mutations-len :nat
                      :protected-modules-present :nat
                      :client-rs-present :nat
                      :pinned-requirements-matched :nat)
  :invariants
  (vec
   (on-surface "data-grpc-http"
     "REQ-C2-002-003/tls-mtls-timeout-and-rotation"
     :tls13-ok :tls12-ok :downgrade-rejected :plaintext-rejected
     :mtls-require-accepted :mtls-missing-rejected :mtls-untrusted-rejected
     :handshake-timeout-rejected
     (vec :<= 1 :handshake-timeout-ms)
     (vec :<= :handshake-timeout-ms 60000)
     :tcp-nodelay-enabled
     (vec := :buffer-bytes 65536)
     :rotation-zero-downtime :corrupt-reload-preserved)

   (on-surface "data-grpc-http"
     "REQ-C2-004-006/session-auth-rbac-and-zero-leaks"
     :hsau-valid-accepted :hsau-bad-no-fallback :hk-replay-mtls-ok
     :constant-time-token-table
     (vec := :rbac-commands-checked 53)
     (vec := :rbac-readonly-writes-denied 25)
     (vec := :hot-path-crypto-ops 0)
     :http-bearer-fail-closed :grpc-bearer-fail-closed :startup-matrix-ok
     (vec := :secret-leaks 0))

   (on-surface "raft-peer-mtls"
     "REQ-C2-007/raft-peer-mtls-fail-closed"
     (vec := :raft-mtls-rpcs-ok 3)
     :tls13-ok :tcp-nodelay-enabled
     (vec := :buffer-bytes 65536)
     :handshake-timeout-rejected
     (vec :<= 1 :handshake-timeout-ms)
     (vec :<= :handshake-timeout-ms 60000)
     :raft-optional-rejected :raft-plaintext-rejected :raft-missing-cert-rejected
     :raft-untrusted-cert-rejected
     (vec := :raft-header-len 60)
     (vec := :secret-leaks 0))

   (requirement "REQ-C2-001-008/offline-deps-series-and-boundaries"
     (together
      (ax-concat (vec (vec := :cargo-offline-deps-ok +ax-true+))
                 formal-counts
                 (vec (vec := :actor-series-count 24)
                      (vec := :dp-series-count 24)
                      (vec := :vopr-base-mutations-len 6))
                 v1-boundaries)))

   (on-surface "data-grpc-http"
     "control/transport-security-surface-separation"
     (vec := :raft-mtls-rpcs-ok 0))))
