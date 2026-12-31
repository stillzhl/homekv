;;;; Spec 0008 M8-T5. Bounded 2x6 path x scenario matrix over real RF=3
;;;; ReplicatedDataRuntime, HomeKvStateMachine::{with_data_limits, open_with_data_limits},
;;;; IdempotencySession, DataModelMetricsSnapshot::series(), and HomeKvSnapshotBuilder.
;;;; Exercises replicated idempotency deduplication across non-idempotent mutations,
;;;; cached deterministic rejections, payload-mismatch conflicts, bounded entry-count
;;;; eviction and watermark enforcement, response-byte and ephemeral-client caps,
;;;; WAL failover vs Snapshot v2 install parity, and fixed 22-series metrics cardinality.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/replicated-dedup-and-metrics"
  :domains (dict :path #("wal-failover" "snapshot-v2-install")
                 :scenario #("non-idempotent-retry" "cached-rejection-retry"
                             "payload-conflict" "entry-window-eviction"
                             "byte-and-client-cap" "fixed-metrics-series"))
  :observations (dict :status :text
                      :initial-digest :text
                      :before-retry-digest :text
                      :leader-digest :text
                      :follower-a-digest :text
                      :follower-b-digest :text
                      :recovery-digest :text
                      :snapshot-version :nat
                      :key-count :nat
                      :logical-bytes :nat
                      :expected-bytes :nat
                      :version-before :nat
                      :version-after :nat
                      :dedup-hits :nat
                      :dedup-conflicts :nat
                      :dedup-window-expired :nat
                      :dedup-evictions :nat
                      :dedup-entries :nat
                      :max-dedup-entries :nat
                      :dedup-bytes :nat
                      :max-dedup-bytes :nat
                      :watermark-clients :nat
                      :max-dedup-clients :nat
                      :recovery-active-entries :nat
                      :recovery-watermark-count :nat
                      :retry-response-matched :bool
                      :conflict-rejected :bool
                      :window-expired-rejected :bool
                      :rejection-no-double-count :bool
                      :session-seq-untokenized-ok :bool
                      :series-count :nat
                      :json-key-count :nat
                      :metrics-keys-match :bool)
  :invariants
  (vec
   (requirement "REQ-DM-DEDUP-003/at-most-once-and-conflict"
     (vec :and
          (vec :<= 1 :dedup-hits)
          (vec := :retry-response-matched +ax-true+)
          (nonempty :before-retry-digest)
          (nonempty :leader-digest)
          (vec := :leader-digest :before-retry-digest)
          (vec :<= 1 :version-before)
          (vec := :version-after :version-before)
          (given (vec :or
                      (vec := :scenario "payload-conflict")
                      (vec := :scenario "fixed-metrics-series"))
            (vec := :conflict-rejected +ax-true+)
            (vec :<= 1 :dedup-conflicts))
          (given (vec :not (vec :or (vec := :scenario "payload-conflict")
                                    (vec := :scenario "fixed-metrics-series")))
            (vec := :conflict-rejected +ax-false+)
            (vec := :dedup-conflicts 0))
          (in-scenario "cached-rejection-retry" (vec := :rejection-no-double-count +ax-true+))
          (in-scenario "non-idempotent-retry" (vec := :session-seq-untokenized-ok +ax-true+))))

   (requirement "REQ-DM-DEDUP-004/failover-and-snapshot-parity"
     (vec :and
          (nonempty :leader-digest)
          (nonempty :follower-a-digest)
          (nonempty :follower-b-digest)
          (nonempty :recovery-digest)
          (vec := :follower-a-digest :leader-digest)
          (vec := :follower-b-digest :leader-digest)
          (vec := :recovery-digest :leader-digest)
          (vec := :recovery-active-entries :dedup-entries)
          (vec := :recovery-watermark-count :watermark-clients)
          (given (vec := :path "snapshot-v2-install") (vec := :snapshot-version 2))))

   (requirement "REQ-DM-DEDUP-005/bounded-window-and-watermarks"
     (vec :and
          (vec :< 0 :max-dedup-entries)
          (vec :< 0 :max-dedup-bytes)
          (vec :< 0 :max-dedup-clients)
          (vec :<= :dedup-entries :max-dedup-entries)
          (vec :<= :dedup-bytes :max-dedup-bytes)
          (vec :<= :watermark-clients :max-dedup-clients)
          (given (vec :or
                      (vec := :scenario "entry-window-eviction")
                      (vec := :scenario "byte-and-client-cap")
                      (vec := :scenario "fixed-metrics-series"))
            (vec := :window-expired-rejected +ax-true+)
            (vec :<= 1 :dedup-window-expired)
            (vec :<= 1 :dedup-evictions)
            (vec :<= 1 :watermark-clients))
          (given (vec :not (vec :or (vec := :scenario "entry-window-eviction")
                                    (vec := :scenario "byte-and-client-cap")
                                    (vec := :scenario "fixed-metrics-series")))
            (vec := :window-expired-rejected +ax-false+)
            (vec := :dedup-window-expired 0)
            (vec := :dedup-evictions 0)
            (vec := :watermark-clients 0))))

   (requirement "REQ-DM-OPS-002/fixed-22-series-cardinality"
     (fixed-metrics :series-count :json-key-count :metrics-keys-match 22))

   (requirement "control/dedup-matrix-completeness"
     (vec :and
          (nonempty :initial-digest)
          (vec :not (vec := :leader-digest :initial-digest))
          (vec := :logical-bytes :expected-bytes)
          (vec :< 0 :key-count)
          (vec :< 0 :logical-bytes)
          (vec :< 0 :dedup-entries)
          (vec :< 0 :dedup-bytes)
          (given (vec := :path "wal-failover") (vec := :snapshot-version 0))
          (given (vec := :path "snapshot-v2-install") (vec := :snapshot-version 2))
          (in-scenario "non-idempotent-retry"
            (vec := :status "session-retry-ok")
            (vec := :key-count 11)
            (vec := :dedup-entries 12)
            (vec := :dedup-hits 12))
          (in-scenario "cached-rejection-retry"
            (vec := :status "rejection-cached-ok")
            (vec := :key-count 4)
            (vec := :dedup-entries 4)
            (vec := :dedup-hits 4))
          (in-scenario "payload-conflict"
            (vec := :status "conflict-rejected-ok")
            (vec := :key-count 2)
            (vec := :dedup-entries 1)
            (vec := :dedup-conflicts 2)
            (vec := :dedup-hits 1))
          (in-scenario "entry-window-eviction"
            (vec := :status "window-eviction-ok")
            (vec := :key-count 1)
            (vec := :dedup-entries 4)
            (vec := :max-dedup-entries 4)
            (vec := :watermark-clients 2)
            (vec := :dedup-evictions 4)
            (vec := :dedup-window-expired 4)
            (vec := :dedup-hits 2))
          (in-scenario "byte-and-client-cap"
            (vec := :status "caps-enforced-ok")
            (vec := :key-count 3)
            (vec := :dedup-entries 6)
            (vec := :max-dedup-entries 6)
            (vec := :max-dedup-bytes 256)
            (vec := :watermark-clients 8)
            (vec := :max-dedup-clients 8)
            (vec := :dedup-window-expired 3)
            (vec := :dedup-hits 1))
          (in-scenario "fixed-metrics-series"
            (vec := :status "metrics-cardinality-ok")
            (vec :< 200 :key-count)
            (vec := :dedup-entries 8)
            (vec := :max-dedup-entries 8)
            (vec := :watermark-clients 16)
            (vec := :max-dedup-clients 16)
            (vec :<= 1 :dedup-conflicts)
            (vec :<= 1 :dedup-window-expired)
            (vec :<= 1 :dedup-hits))))))
