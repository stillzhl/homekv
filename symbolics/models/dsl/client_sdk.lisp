;;;; Spec 0009 M9-T3. Bounded 2x6 transport x scenario matrix over real HomeKvClient
;;;; + PlacementNode / PlacementNodeDataPlaneHandler (and ShardStore DST replay)
;;;; across SimClientTransport ("sim-transport") and TcpClientTransport ("tcp-loopback",
;;;; using a real 127.0.0.1 TCP drop-after-forward proxy for post-commit disconnects).
;;;; Exercises concurrent pipelining & mid-flight future cancellation without stream
;;;; corruption, coalesced cold-start TopologyQuery & monotonic RouteRedirect
;;;; convergence, default IdempotencySession token reuse & at-most-once retry under
;;;; post-commit disconnect, fail-closed AmbiguousOutcome under IdempotencyMode::Disabled,
;;;; fast-fail DataError::WrongType & Status::WrongShard, AST/source DST purity of
;;;; src/client.rs, same-seed DST ShardData::state_digest() & metrics parity, and
;;;; fixed 17-series HomeKvClientMetricsSnapshot cardinality.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(let* ((transports '("sim-transport" "tcp-loopback"))
       ;; Scenario and required status for each transport in order.
       (outcomes
         '(("pipelined-cancel-safety"
            "sim-pipelined-cancel-ok" "tcp-pipelined-cancel-ok")
           ("monotonic-route-convergence"
            "sim-monotonic-route-ok" "tcp-monotonic-route-ok")
           ("default-dedup-retry-once"
            "sim-dedup-retry-once-ok" "tcp-dedup-retry-once-ok")
           ("untokenized-ambiguous-fail-closed"
            "sim-ambiguous-fail-closed-ok" "tcp-ambiguous-fail-closed-ok")
           ("domain-error-fast-fail"
            "sim-domain-fast-fail-ok" "tcp-domain-fast-fail-ok")
           ("dst-purity-and-fixed-metrics"
            "sim-dst-purity-metrics-ok" "tcp-purity-metrics-ok"))))
  (defrelation "homekv/client-sdk-contracts"
    :domains (dict :transport (apply #'vec transports)
                   :scenario (apply #'vec (mapcar #'first outcomes)))
    :observations (dict :status :text
                        :in-flight-at-rest :nat
                        :pipelined-concurrent-ok :bool
                        :cancelled-mid-flight :bool
                        :sibling-after-cancel-ok :bool
                        :no-reconnect-on-cancel :bool
                        :coalesced-topology-ok :bool
                        :topology-refreshes :nat
                        :nonvoter-redirect-converged :bool
                        :follower-redirect-converged :bool
                        :redirects-received :nat
                        :epoch-regressed :bool
                        :stale-redirect-rejected :bool
                        :token-reused-identical :bool
                        :dedup-hits :nat
                        :double-applied :bool
                        :ambiguous-fail-closed :bool
                        :ambiguous-retries :nat
                        :safe-read-write-retried :bool
                        :wrong-type-fast-fail :bool
                        :wrong-shard-fast-fail :bool
                        :domain-errors-received :nat
                        :retries-transport :nat
                        :retries-total :nat
                        :tokens-minted :nat
                        :purity-audit-ok :bool
                        :dst-replay-parity :bool
                        :churn-verified :bool
                        :metrics-series-count :nat
                        :metrics-json-key-count :nat
                        :metrics-keys-match :bool)
    :invariants
    (vec
     (requirement "REQ-P2-SDK-003/pipelined-cancel-safety"
       (vec :and
            (vec := :in-flight-at-rest 0)
            (in-scenario "pipelined-cancel-safety"
              (vec := :pipelined-concurrent-ok +ax-true+)
              (vec := :cancelled-mid-flight +ax-true+)
              (vec := :sibling-after-cancel-ok +ax-true+)
              (vec := :no-reconnect-on-cancel +ax-true+)
              (vec := :retries-transport 0)
              (vec := :retries-total 0))))

     (requirement "REQ-P2-SDK-002/monotonic-route-convergence"
       (vec :and
            (vec := :epoch-regressed +ax-false+)
            (in-scenario "monotonic-route-convergence"
              (vec := :coalesced-topology-ok +ax-true+)
              (vec := :topology-refreshes 1)
              (vec := :nonvoter-redirect-converged +ax-true+)
              (vec := :follower-redirect-converged +ax-true+)
              (vec :<= 2 :redirects-received)
              (vec := :stale-redirect-rejected +ax-true+)
              (vec := :retries-transport 0))))

     (requirement "REQ-P2-SDK-001/default-dedup-retry-once"
       (vec :and
            (vec := :double-applied +ax-false+)
            (in-scenario "default-dedup-retry-once"
              (vec := :token-reused-identical +ax-true+)
              (vec :<= 2 :dedup-hits)
              (vec :<= 2 :retries-transport)
              (vec :<= 2 :retries-total)
              (vec :<= 2 :tokens-minted))))

     (requirement "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail"
       (vec :and
            (vec := :double-applied +ax-false+)
            (in-scenario "untokenized-ambiguous-fail-closed"
              (vec := :ambiguous-fail-closed +ax-true+)
              (vec := :ambiguous-retries 0)
              (vec := :safe-read-write-retried +ax-true+)
              (vec := :retries-transport 2)
              (vec :<= 2 :retries-total)
              (vec := :tokens-minted 0))
            (in-scenario "domain-error-fast-fail"
              (vec := :wrong-type-fast-fail +ax-true+)
              (vec := :wrong-shard-fast-fail +ax-true+)
              (vec :<= 1 :domain-errors-received)
              (vec := :retries-total 0)
              (vec := :retries-transport 0))))

     (requirement "REQ-P2-BASE-005/dst-purity-and-replay-parity"
       (in-scenario "dst-purity-and-fixed-metrics"
         (vec := :purity-audit-ok +ax-true+)
         (vec := :churn-verified +ax-true+)
         (given (vec := :transport "sim-transport")
           (vec := :dst-replay-parity +ax-true+)
           (vec :<= 1 :retries-transport)
           (vec :<= 1 :tokens-minted))
         (given (vec := :transport "tcp-loopback")
           (vec := :dst-replay-parity +ax-false+)
           (vec := :retries-transport 0)
           (vec :<= 1 :tokens-minted))))

     (requirement "REQ-P2-OPS-002/fixed-client-metrics-cardinality"
       (fixed-metrics :metrics-series-count :metrics-json-key-count :metrics-keys-match 17))

     (requirement "control/client-sdk-matrix-completeness"
       (together
        (ax-concat
         (vec (outside-scenario "pipelined-cancel-safety"
                (vec := :pipelined-concurrent-ok +ax-false+)
                (vec := :cancelled-mid-flight +ax-false+)
                (vec := :sibling-after-cancel-ok +ax-false+)
                (vec := :no-reconnect-on-cancel +ax-false+))
              (outside-scenario "monotonic-route-convergence"
                (vec := :coalesced-topology-ok +ax-false+)
                (vec := :topology-refreshes 0)
                (vec := :nonvoter-redirect-converged +ax-false+)
                (vec := :follower-redirect-converged +ax-false+)
                (vec := :redirects-received 0)
                (vec := :stale-redirect-rejected +ax-false+))
              (outside-scenario "default-dedup-retry-once"
                (vec := :token-reused-identical +ax-false+)
                (vec := :dedup-hits 0))
              (outside-scenario "untokenized-ambiguous-fail-closed"
                (vec := :ambiguous-fail-closed +ax-false+)
                (vec := :ambiguous-retries 0)
                (vec := :safe-read-write-retried +ax-false+))
              (outside-scenario "domain-error-fast-fail"
                (vec := :wrong-type-fast-fail +ax-false+)
                (vec := :wrong-shard-fast-fail +ax-false+)
                (vec := :domain-errors-received 0))
              (outside-scenario "dst-purity-and-fixed-metrics"
                (vec := :purity-audit-ok +ax-false+)
                (vec := :dst-replay-parity +ax-false+)
                (vec := :churn-verified +ax-false+)))
         (status-matrix :transport transports :scenario outcomes)))))))
