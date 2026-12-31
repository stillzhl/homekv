;;;; Spec 0009 M9-T1. Bounded 2x6 version x case matrix over real homekv::data_plane
;;;; v1/v2 codecs (decode_prefix, decode_prefix_versioned, encode/decode_request_v2,
;;;; encode/decode_response_v2, Status::try_from_v1, CodecLimitsV2).
;;;; Exercises dual-version prefix coexistence, v1-strict rejection of v2 & DomainError,
;;;; lossless rich DataCommand/IdempotencyToken/DataResponse/binary round-trips,
;;;; TopologyQuery & Status <-> payload framing, pre-allocation bounds (incl. u32::MAX
;;;; headers in short frames without OOM), and canonical/non-finite TotalF64 scores.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(flet ((rejected (status)
         (vec :and (vec := :status status) (vec := :roundtrip-exact +ax-false+))))
  (let* ((versions '("v2" "v1-strict"))
         ;; Case and required status for each version in order.
         (outcomes
           (list (list "rich-data-and-token"
                       "v2-rich-roundtrip-ok" "v1-binary-roundtrip-ok")
                 (list "topology-snapshot"
                       "v2-topology-ok" "v1-rejected-topology")
                 (list "redirect-and-domain-err"
                       "v2-redirect-domain-ok" "v1-redirect-ok-domain-rejected")
                 (list "prealloc-cap-reject"
                       (rejected "v2-prealloc-rejected-ok") (rejected "v1-prealloc-rejected-ok"))
                 (list "nonfinite-zset-reject"
                       (rejected "v2-nonfinite-canonical-ok") (rejected "v1-rejected-zset"))
                 (list "truncated-and-trailing"
                       (rejected "v2-trunc-trailing-ok") (rejected "v1-trunc-trailing-ok")))))
    (defrelation "homekv/protocol-v2-wire-contracts"
      :domains (dict :version (apply #'vec versions)
                     :case (apply #'vec (mapcar #'first outcomes)))
      :observations (dict :status :text
                          :wire-version :nat
                          :dual-version-ok :bool
                          :v1-rejected-v2 :bool
                          :roundtrip-exact :bool
                          :token-roundtrip-exact :bool
                          :topo-query-guarded :bool
                          :status-payload-checked :bool
                          :prealloc-rejected :bool
                          :u32-max-count-rejected :bool
                          :trunc-trailing-rejected :bool
                          :nonfinite-rejected :bool
                          :neg-zero-normalized :bool)
      :invariants
      (vec
       (requirement "REQ-P2-WIRE-001/dual-version-coexistence"
         (vec :and
              (vec := :dual-version-ok +ax-true+)
              (vec := :v1-rejected-v2 +ax-true+)
              (given (vec := :version "v2") (vec := :wire-version 2))
              (given (vec := :version "v1-strict") (vec := :wire-version 1))))

       (requirement "REQ-P2-WIRE-002/lossless-data-and-token-roundtrip"
         (given (vec := :case "rich-data-and-token")
           (vec := :roundtrip-exact +ax-true+)
           (given (vec := :version "v2") (vec := :token-roundtrip-exact +ax-true+))
           (given (vec := :version "v1-strict") (vec := :token-roundtrip-exact +ax-false+))))

       (requirement "REQ-P2-WIRE-003/topology-and-domain-error-framing"
         (vec :and
              (given (vec :and (vec := :version "v2") (vec := :case "topology-snapshot"))
                (vec := :roundtrip-exact +ax-true+)
                (vec := :topo-query-guarded +ax-true+)
                (vec := :status-payload-checked +ax-true+))
              (given (vec :and (vec := :version "v2") (vec := :case "redirect-and-domain-err"))
                (vec := :roundtrip-exact +ax-true+)
                (vec := :status-payload-checked +ax-true+))
              (given (vec :and (vec := :version "v1-strict") (vec := :case "topology-snapshot"))
                (vec := :roundtrip-exact +ax-false+)
                (vec := :topo-query-guarded +ax-false+)
                (vec := :status-payload-checked +ax-false+)
                (vec := :v1-rejected-v2 +ax-true+))
              (given (vec :and (vec := :version "v1-strict") (vec := :case "redirect-and-domain-err"))
                (vec := :roundtrip-exact +ax-true+)
                (vec := :status-payload-checked +ax-false+)
                (vec := :v1-rejected-v2 +ax-true+))))

       (requirement "REQ-P2-WIRE-004/prealloc-bounds-fail-closed"
         (vec :and
              (given (vec := :case "prealloc-cap-reject")
                (vec := :prealloc-rejected +ax-true+)
                (given (vec := :version "v2") (vec := :u32-max-count-rejected +ax-true+))
                (given (vec := :version "v1-strict") (vec := :u32-max-count-rejected +ax-false+)))
              (given (vec := :case "truncated-and-trailing") (vec := :trunc-trailing-rejected +ax-true+))))

       (requirement "REQ-P2-WIRE-005/nonfinite-float-canonical"
         (vec :and
              (given (vec :and (vec := :version "v2") (vec := :case "nonfinite-zset-reject"))
                (vec := :nonfinite-rejected +ax-true+)
                (vec := :neg-zero-normalized +ax-true+))
              (given (vec :and (vec := :version "v1-strict") (vec := :case "nonfinite-zset-reject"))
                (vec := :nonfinite-rejected +ax-false+)
                (vec := :neg-zero-normalized +ax-false+)
                (vec := :v1-rejected-v2 +ax-true+))))

       (requirement "control/wire-matrix-completeness"
         (together
          (ax-concat
           (vec (given (vec :not (vec := :case "rich-data-and-token"))
                  (vec := :token-roundtrip-exact +ax-false+))
                (given (vec :not (vec := :case "topology-snapshot"))
                  (vec := :topo-query-guarded +ax-false+))
                (given (vec :not (vec :or (vec := :case "topology-snapshot")
                                          (vec := :case "redirect-and-domain-err")))
                  (vec := :status-payload-checked +ax-false+))
                (given (vec :not (vec := :case "prealloc-cap-reject"))
                  (vec := :prealloc-rejected +ax-false+)
                  (vec := :u32-max-count-rejected +ax-false+))
                (given (vec :not (vec := :case "truncated-and-trailing"))
                  (vec := :trunc-trailing-rejected +ax-false+))
                (given (vec :not (vec := :case "nonfinite-zset-reject"))
                  (vec := :nonfinite-rejected +ax-false+)
                  (vec := :neg-zero-normalized +ax-false+)))
           (status-matrix :version versions :case outcomes))))))))
