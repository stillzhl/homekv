;;;; Spec 0008 M8-T3. Bounded 2x6 path x scenario matrix over 3-replica
;;;; HomeKvStateMachine, HomeKvSnapshotBuilder, and HomeKvRaftLogStore.
;;;; Exercises replicated Data Model v2 across all 6 types, CAS version
;;;; preservation, WrongType isolation, Snapshot v1->v2 read-upgrade, fail-closed
;;;; Snapshot v2 structural rejection, ExpireBatch parity, and WAL vs Snapshot v2
;;;; + tail equivalence.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/replicated-data-contracts"
  :domains (dict :path #("wal-replay" "snapshot-v2-tail")
                 :scenario #("rich-types" "cas-version" "wrong-type-isolation"
                             "v1-snapshot-upgrade" "corrupt-v2-reject"
                             "expire-batch-parity"))
  :observations (dict :status :text
                      :initial-digest :text
                      :leader-digest :text
                      :follower-a-digest :text
                      :follower-b-digest :text
                      :recovery-digest :text
                      :wal-parity-digest :text
                      :leader-applied :nat
                      :follower-a-applied :nat
                      :follower-b-applied :nat
                      :recovery-applied :nat
                      :key-count :nat
                      :logical-bytes :nat
                      :expected-bytes :nat
                      :structural-ok :bool
                      :snapshot-version :nat
                      :cas-final-version :nat
                      :wrong-type-rejected :bool
                      :pre-wt-digest :text
                      :pre-wt-version :nat
                      :post-wt-version :nat
                      :pre-wt-bytes :nat
                      :v1-upgraded-version :nat
                      :v1-upgraded-expires-none :bool
                      :v1-upgraded-clock-ms :nat
                      :v1-upgraded-structural-ok :bool
                      :corrupt-rejected :bool
                      :prior-digest :text
                      :after-corrupt-digest :text
                      :prior-applied :nat
                      :after-corrupt-applied :nat
                      :expired-count :nat
                      :kept-key-live :bool
                      :logical-clock-ms :nat)
  :invariants
  (vec
   (requirement "REQ-DM-BASE-001/replica-digest-agreement"
     (vec :and
          (nonempty :leader-digest)
          (nonempty :follower-a-digest)
          (nonempty :follower-b-digest)
          (vec := :follower-a-digest :leader-digest)
          (vec := :follower-b-digest :leader-digest)
          (vec :< 0 :leader-applied)
          (vec := :follower-a-applied :leader-applied)
          (vec := :follower-b-applied :leader-applied)))

   (requirement "REQ-DM-SNAP-001/wal-vs-snapshot-v2-parity"
     (vec :and
          (vec := :structural-ok +ax-true+)
          (nonempty :recovery-digest)
          (vec := :recovery-digest :leader-digest)
          (vec := :recovery-digest :wal-parity-digest)
          (vec := :recovery-applied :leader-applied)
          (vec := :logical-bytes :expected-bytes)
          (given (vec := :path "snapshot-v2-tail") (vec := :snapshot-version 2))))

   (requirement "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard"
     (vec :and
          (in-scenario "v1-snapshot-upgrade"
            (vec := :v1-upgraded-version 1)
            (vec := :v1-upgraded-expires-none +ax-true+)
            (vec := :v1-upgraded-clock-ms 0)
            (vec := :v1-upgraded-structural-ok +ax-true+))
          (in-scenario "corrupt-v2-reject"
            (vec := :corrupt-rejected +ax-true+)
            (nonempty :prior-digest)
            (vec := :after-corrupt-digest :prior-digest)
            (vec := :after-corrupt-digest :leader-digest)
            (vec :< 0 :prior-applied)
            (vec := :after-corrupt-applied :prior-applied)
            (vec := :after-corrupt-applied :leader-applied))
          (outside-scenario "corrupt-v2-reject" (vec := :corrupt-rejected +ax-false+))))

   (requirement "REQ-DM-TYPE-002/replicated-wrong-type-isolation"
     (vec :and
          (in-scenario "wrong-type-isolation"
            (vec := :wrong-type-rejected +ax-true+)
            (nonempty :pre-wt-digest)
            (vec := :leader-digest :pre-wt-digest)
            (vec := :follower-a-digest :pre-wt-digest)
            (vec := :follower-b-digest :pre-wt-digest)
            (vec := :post-wt-version :pre-wt-version)
            (vec :<= 1 :pre-wt-version)
            (vec := :logical-bytes :pre-wt-bytes)
            (vec :< 0 :pre-wt-bytes))
          (outside-scenario "wrong-type-isolation" (vec := :wrong-type-rejected +ax-false+))))

   (requirement "control/scenario-completeness"
     (vec :and
          (nonempty :initial-digest)
          (vec :not (vec := :leader-digest :initial-digest))
          (vec :< 0 :logical-bytes)
          (given (vec := :path "wal-replay") (vec := :snapshot-version 0))
          (given (vec := :path "snapshot-v2-tail") (vec := :snapshot-version 2))
          (in-scenario "rich-types"
            (vec := :status "converged")
            (vec := :key-count 6)
            (vec := :leader-applied 9)
            (vec := :logical-clock-ms 108))
          (in-scenario "cas-version"
            (vec := :status "cas-converged")
            (vec := :key-count 1)
            (vec := :leader-applied 7)
            (vec := :cas-final-version 3)
            (vec := :logical-clock-ms 206))
          (in-scenario "wrong-type-isolation"
            (vec := :status "wrong-type")
            (vec := :key-count 3)
            (vec := :leader-applied 7)
            (vec := :logical-clock-ms 320))
          (in-scenario "v1-snapshot-upgrade"
            (vec := :status "upgraded")
            (vec := :key-count 3)
            (vec := :leader-applied 5)
            (vec := :logical-clock-ms 600))
          (in-scenario "corrupt-v2-reject"
            (vec := :status "rejected")
            (vec := :key-count 4)
            (vec := :leader-applied 5)
            (vec := :logical-clock-ms 130))
          (in-scenario "expire-batch-parity"
            (vec := :status "expired")
            (vec := :key-count 2)
            (vec := :leader-applied 7)
            (vec := :expired-count 2)
            (vec := :kept-key-live +ax-true+)
            (vec := :logical-clock-ms 1500))))))
