;;;; Spec 0008 M8-T4. Bounded 2x6 mode x scenario matrix over real RF=3
;;;; ReplicatedDataRuntime, SimClock, ProposalClock, SeededRng,
;;;; HomeKvStateMachine, and HomeKvSnapshotBuilder.
;;;; Exercises monotonic ProposalClock under backward jumps & lagging failover,
;;;; linearizable read-time expiry barriers without zombie resurrection, full TTL
;;;; command matrix, CAS post-expiry precondition evaluation, active sweep vs
;;;; concurrent PExpire refresh race safety, and identical-seed DST + Snapshot v2
;;;; failover replay parity.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/deterministic-ttl-contracts"
  :domains (dict :mode #("direct-cluster" "snapshot-v2-failover")
                 :scenario #("clock-skew-monotonic" "read-barrier-no-zombie"
                             "ttl-command-matrix" "cas-post-expiry"
                             "sweep-refresh-race" "dst-seed-parity"))
  :observations (dict :status :text
                      :initial-digest :text
                      :leader-digest :text
                      :follower-a-digest :text
                      :follower-b-digest :text
                      :dst-replay-digest :text
                      :initial-clock-ms :nat
                      :command-ts-ms :nat
                      :logical-clock-ms :nat
                      :leader-clock-monotonic :bool
                      :snapshot-version :nat
                      :key-count :nat
                      :logical-bytes :nat
                      :expected-bytes :nat
                      :read-barrier-committed :bool
                      :key-live :bool
                      :zombie-resurrected :bool
                      :cas-stale-applied :bool
                      :cas-absent-applied :bool
                      :cas-final-version :nat
                      :lazy-expirations :nat
                      :active-expirations :nat
                      :kept-key-live :bool
                      :dst-seed-diverged :bool)
  :invariants
  (vec
   (requirement "REQ-DM-TTL-001/monotonic-proposal-clock"
     (vec :and
          (vec := :leader-clock-monotonic +ax-true+)
          (vec :<= :initial-clock-ms :command-ts-ms)
          (vec :<= :command-ts-ms :logical-clock-ms)
          (vec :< 0 :logical-clock-ms)
          (nonempty :leader-digest)
          (nonempty :follower-a-digest)
          (nonempty :follower-b-digest)
          (vec := :follower-a-digest :leader-digest)
          (vec := :follower-b-digest :leader-digest)))

   (requirement "REQ-DM-TTL-002/no-zombie-resurrection"
     (in-scenario "read-barrier-no-zombie"
       (vec := :read-barrier-committed +ax-true+)
       (vec := :key-live +ax-false+)
       (vec := :zombie-resurrected +ax-false+)
       (vec :<= 1 :active-expirations)))

   (requirement "REQ-DM-CAS-003/post-expiry-precondition"
     (vec :and
          (in-scenario "cas-post-expiry"
            (vec := :cas-stale-applied +ax-false+)
            (vec := :cas-absent-applied +ax-true+)
            (vec :<= 1 :cas-final-version)
            (vec :<= 4 :lazy-expirations)
            (vec := :logical-bytes :expected-bytes))
          (outside-scenario "cas-post-expiry"
            (vec := :cas-stale-applied +ax-false+)
            (vec := :cas-absent-applied +ax-false+)
            (vec := :cas-final-version 0))))

   (requirement "REQ-DM-TTL-005/sweep-refresh-safety"
     (vec :and
          (in-scenario "sweep-refresh-race"
            (vec := :kept-key-live +ax-true+)
            (vec :< 0 :active-expirations))
          (outside-scenario "sweep-refresh-race" (vec := :kept-key-live +ax-false+))))

   (requirement "REQ-DM-BASE-006/dst-replay-and-snapshot-parity"
     (vec :and
          (nonempty :initial-digest)
          (nonempty :dst-replay-digest)
          (vec := :dst-replay-digest :leader-digest)
          (vec := :logical-bytes :expected-bytes)
          (given (vec := :mode "snapshot-v2-failover") (vec := :snapshot-version 2))
          (in-scenario "dst-seed-parity" (vec := :dst-seed-diverged +ax-true+))))

   (requirement "control/ttl-matrix-completeness"
     (vec :and
          (vec :not (vec := :leader-digest :initial-digest))
          (vec :< 0 :key-count)
          (vec :< 0 :logical-bytes)
          (given (vec := :mode "direct-cluster") (vec := :snapshot-version 0))
          (given (vec := :mode "snapshot-v2-failover") (vec := :snapshot-version 2))
          (in-scenario "clock-skew-monotonic"
            (vec := :status "monotonic-converged")
            (vec := :key-count 5)
            (vec := :lazy-expirations 0)
            (vec := :active-expirations 0)
            (vec := :read-barrier-committed +ax-false+)
            (vec := :key-live +ax-false+)
            (vec := :zombie-resurrected +ax-false+)
            (vec := :dst-seed-diverged +ax-false+))
          (in-scenario "read-barrier-no-zombie"
            (vec := :status "barrier-committed")
            (vec := :key-count 1)
            (vec := :lazy-expirations 0)
            (vec := :active-expirations 1)
            (vec := :dst-seed-diverged +ax-false+))
          (in-scenario "ttl-command-matrix"
            (vec := :status "ttl-matrix-ok")
            (vec := :key-count 2)
            (vec := :lazy-expirations 0)
            (vec := :active-expirations 0)
            (vec := :read-barrier-committed +ax-false+)
            (vec := :key-live +ax-false+)
            (vec := :zombie-resurrected +ax-false+)
            (vec := :dst-seed-diverged +ax-false+))
          (in-scenario "cas-post-expiry"
            (vec := :status "cas-post-expiry-ok")
            (vec := :key-count 1)
            (vec := :cas-final-version 2)
            (vec := :lazy-expirations 4)
            (vec := :active-expirations 0)
            (vec := :read-barrier-committed +ax-false+)
            (vec := :key-live +ax-false+)
            (vec := :zombie-resurrected +ax-false+)
            (vec := :dst-seed-diverged +ax-false+))
          (in-scenario "sweep-refresh-race"
            (vec := :status "sweep-preserved-refresh")
            (vec := :key-count 1)
            (vec := :lazy-expirations 0)
            (vec := :active-expirations 6)
            (vec := :read-barrier-committed +ax-false+)
            (vec := :key-live +ax-false+)
            (vec := :zombie-resurrected +ax-false+)
            (vec := :dst-seed-diverged +ax-false+))
          (in-scenario "dst-seed-parity"
            (vec := :status "dst-parity-ok")
            (vec :< 0 :key-count)
            (vec :< 0 :active-expirations)
            (vec := :read-barrier-committed +ax-false+)
            (vec := :key-live +ax-false+)
            (vec := :zombie-resurrected +ax-false+))))))
