;;;; Spec 0009 M9-T2. Bounded 2x6 ingress x scenario matrix over real Data Plane v2
;;;; server ingress: local ShardRequestHandler vs multi-group PlacementNode::data_plane_handler
;;;; (wrapping ReplicatedShardRequestHandler) over serve_stream_v2 / serve_stream_v2_with_metrics.
;;;; Exercises dual-version v1/v2 stream multiplexing, pre-routing WrongShard isolation before
;;;; catalog/storage lookup, NotCommittedVoter & NotLeader RouteRedirect hints, replicated TTL
;;;; read-time ExpireBatch barriers (zero zombie resurrection) + IdempotencyToken deduplication,
;;;; TopologyQuery committed-only pending_movement isolation, and fixed-cardinality 24-series
;;;; DataPlaneV2MetricsSnapshot invariants under shard/key churn.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(let* ((ingresses '("local-adapter" "placement-multi-group"))
       ;; Scenario and required status for each ingress in order.
       (outcomes
         '(("v1-v2-mux"
            "local-v1-v2-mux-ok" "placement-v1-v2-mux-ok")
           ("wrong-shard-first"
            "local-wrong-shard-first-ok" "placement-wrong-shard-first-ok")
           ("not-owner-or-leader-redirect"
            "local-not-voter-redirect-ok" "placement-voter-and-leader-redirect-ok")
           ("ttl-barrier-and-dedup"
            "local-ttl-and-dedup-ok" "placement-ttl-barrier-and-dedup-ok")
           ("topology-pending-isolation"
            "local-topology-pending-isolated-ok" "placement-topology-pending-isolated-ok")
           ("fixed-metrics-series"
            "local-fixed-metrics-24-ok" "placement-fixed-metrics-24-ok"))))
  (defrelation "homekv/protocol-v2-ingress-contracts"
    :domains (dict :ingress (apply #'vec ingresses)
                   :scenario (apply #'vec (mapcar #'first outcomes)))
    :observations (dict :status :text
                        :v1-ok :bool
                        :v2-ok :bool
                        :v1-strict-rejected-v2 :bool
                        :wrong-shard-rejected :bool
                        :state-unmutated :bool
                        :catalog-counters-unmutated :bool
                        :redirect-status-ok :bool
                        :not-voter-redirected :bool
                        :not-leader-redirected :bool
                        :leader-hint :nat
                        :endpoint-hint :text
                        :route-epoch :nat
                        :follow-redirect-ok :bool
                        :ttl-expired-absent :bool
                        :zombie-resurrected :bool
                        :expire-batch-committed :bool
                        :dedup-hits :nat
                        :dedup-replay-exact :bool
                        :topo-query-ok :bool
                        :topo-bad-shard-rejected :bool
                        :pending-exposed :bool
                        :v2-series-count :nat
                        :v2-json-key-count :nat
                        :v2-metrics-keys-match :bool)
    :invariants
    (vec
     (requirement "REQ-P2-WIRE-001/v1-v2-stream-multiplexing"
       (in-scenario "v1-v2-mux"
         (vec := :v1-ok +ax-true+)
         (vec := :v2-ok +ax-true+)
         (vec := :v1-strict-rejected-v2 +ax-true+)))

     (requirement "REQ-P2-INGRESS-001/wrong-shard-before-routing"
       (in-scenario "wrong-shard-first"
         (vec := :wrong-shard-rejected +ax-true+)
         (vec := :state-unmutated +ax-true+)
         (vec := :catalog-counters-unmutated +ax-true+)
         (vec := :redirect-status-ok +ax-false+)))

     (requirement "REQ-P2-INGRESS-003/redirect-and-leader-hints"
       (in-scenario "not-owner-or-leader-redirect"
         (vec := :redirect-status-ok +ax-true+)
         (vec := :not-voter-redirected +ax-true+)
         (vec := :state-unmutated +ax-true+)
         (vec :< 0 :leader-hint)
         (nonempty :endpoint-hint)
         (vec :< 0 :route-epoch)
         (vec := :follow-redirect-ok +ax-true+)
         (given (vec := :ingress "placement-multi-group") (vec := :not-leader-redirected +ax-true+))
         (given (vec := :ingress "local-adapter") (vec := :not-leader-redirected +ax-false+))))

     (requirement "REQ-P2-BASE-001/ttl-barrier-and-dedup"
       (vec :and
            (vec := :zombie-resurrected +ax-false+)
            (in-scenario "ttl-barrier-and-dedup"
              (vec := :ttl-expired-absent +ax-true+)
              (vec :<= 1 :dedup-hits)
              (vec := :dedup-replay-exact +ax-true+)
              (given (vec := :ingress "placement-multi-group")
                (vec := :expire-batch-committed +ax-true+))
              (given (vec := :ingress "local-adapter") (vec := :expire-batch-committed +ax-false+)))))

     (requirement "REQ-P2-INGRESS-004/topology-pending-isolation"
       (vec :and
            (vec := :pending-exposed +ax-false+)
            (in-scenario "topology-pending-isolation"
              (vec := :topo-query-ok +ax-true+)
              (vec := :topo-bad-shard-rejected +ax-true+))))

     (requirement "REQ-P2-OPS-002/fixed-v2-metrics-cardinality"
       (fixed-metrics :v2-series-count :v2-json-key-count :v2-metrics-keys-match 24))

     (requirement "control/ingress-matrix-completeness"
       (together
        (ax-concat
         (vec (outside-scenario "v1-v2-mux"
                (vec := :v1-ok +ax-false+)
                (vec := :v2-ok +ax-false+)
                (vec := :v1-strict-rejected-v2 +ax-false+))
              (outside-scenario "wrong-shard-first"
                (vec := :wrong-shard-rejected +ax-false+)
                (vec := :catalog-counters-unmutated +ax-false+))
              (given (vec :not (vec :or (vec := :scenario "wrong-shard-first")
                                        (vec := :scenario "not-owner-or-leader-redirect")))
                (vec := :state-unmutated +ax-false+))
              (outside-scenario "not-owner-or-leader-redirect"
                (vec := :redirect-status-ok +ax-false+)
                (vec := :not-voter-redirected +ax-false+)
                (vec := :not-leader-redirected +ax-false+)
                (vec := :leader-hint 0)
                (vec := :endpoint-hint "")
                (vec := :route-epoch 0)
                (vec := :follow-redirect-ok +ax-false+))
              (outside-scenario "ttl-barrier-and-dedup"
                (vec := :ttl-expired-absent +ax-false+)
                (vec := :expire-batch-committed +ax-false+)
                (vec := :dedup-hits 0)
                (vec := :dedup-replay-exact +ax-false+))
              (outside-scenario "topology-pending-isolation"
                (vec := :topo-query-ok +ax-false+)
                (vec := :topo-bad-shard-rejected +ax-false+)))
         (status-matrix :ingress ingresses :scenario outcomes)))))))
