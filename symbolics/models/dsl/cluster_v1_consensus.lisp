;;;; Spec 0013. Raft wire framing, process failover and the actor joint-quorum
;;;; barrier use separate probe rows. Both report the manifest inventory.
;;;; This probe also counts movement_admission.rs, giving 17 protected modules.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/cluster-v1-consensus-contracts"
  :domains (dict :surface #("raft-wire" "actor-reconfig"))
  :observations (dict :wire-magic-ok :bool
                      :wire-version :nat
                      :header-bytes :nat
                      :max-rpc-frame-bytes :nat
                      :max-snapshot-frame-bytes :nat
                      :tcp-nodelay-enabled :bool
                      :connect-deadline-enforced :bool
                      :io-deadline-enforced :bool
                      :rpc-deadline-enforced :bool
                      :drop-cancel-permit-leaks :nat
                      :wrong-cluster-id-rejected :bool
                      :spoofed-source-node-rejected :bool
                      :spoofed-target-node-rejected :bool
                      :zero-request-id-rejected :bool
                      :oversize-prealloc-rejected :bool
                      :saturation-retryable-network :bool
                      :cli-raft-flags-ok :bool
                      :multiprocess-nodes :nat
                      :leader-sigkill-failover-ok :bool
                      :restarted-node-catchup-ok :bool
                      :clean-sigterm-all-zero :bool
                      :actor-nodes :nat
                      :actor-rf :nat
                      :joint-quorum-enforced :bool
                      :learner-barrier-rejected-premature :bool
                      :transfer-guard-wait-ok :bool
                      :drain-handoff-ok :bool
                      :split-brain-count :nat
                      :stale-read-count :nat
                      :lost-key-count :nat
                      :vopr-base-mutations-len :nat
                      :vopr-reconfig-scenarios-ok :nat
                      :vopr-reconfig-mutant-caught :bool
                      :vopr-reconfig-mutant-seeds :nat
                      :formal-proofs :nat
                      :formal-witnesses :nat
                      :formal-mutants :nat
                      :formal-total :nat
                      :actor-series-count :nat
                      :protected-modules-present :nat
                      :pinned-requirements-matched :nat)
  :invariants
  (vec
   (on-surface "raft-wire"
     "REQ-C1-001/wire-framing-and-spoofing-fail-closed"
     :wire-magic-ok
     (vec := :wire-version 1)
     (vec := :header-bytes 60)
     (vec := :max-rpc-frame-bytes 4194304)
     (vec := :max-snapshot-frame-bytes 16777216)
     :wrong-cluster-id-rejected :spoofed-source-node-rejected
     :spoofed-target-node-rejected :zero-request-id-rejected
     :oversize-prealloc-rejected)

   (on-surface "raft-wire"
     "REQ-C1-002/transport-nodelay-deadlines-cancel-and-backpressure"
     :tcp-nodelay-enabled :connect-deadline-enforced :io-deadline-enforced
     :rpc-deadline-enforced
     (vec := :drop-cancel-permit-leaks 0)
     :saturation-retryable-network)

   (on-surface "raft-wire"
     "REQ-C1-003/multiprocess-raft-cli-failover-and-catchup"
     :cli-raft-flags-ok
     (vec :<= 3 :multiprocess-nodes)
     :leader-sigkill-failover-ok :restarted-node-catchup-ok
     :clean-sigterm-all-zero)

   (on-surface "actor-reconfig"
     "REQ-C1-004/actor-joint-quorum-barrier-and-handoff"
     (vec := :actor-rf 3)
     (vec :<= 5 :actor-nodes)
     :joint-quorum-enforced :learner-barrier-rejected-premature
     :transfer-guard-wait-ok :drain-handoff-ok
     (vec := :split-brain-count 0)
     (vec := :stale-read-count 0)
     (vec := :lost-key-count 0))

   (on-surface "actor-reconfig"
     "REQ-C1-006/vopr-reconfig-scenarios-and-mutant-catch"
     (vec := :vopr-base-mutations-len 6)
     (vec := :vopr-reconfig-scenarios-ok 3)
     :vopr-reconfig-mutant-caught
     (vec :<= 1 :vopr-reconfig-mutant-seeds)
     (vec :<= :vopr-reconfig-mutant-seeds 32))

   (requirement "REQ-C1-005-007/formal-obligations-series-and-boundaries"
     (together
      (ax-concat formal-counts
                 (vec (vec := :actor-series-count 24)
                      (vec := :protected-modules-present 17)
                      (vec := :pinned-requirements-matched 4)))))

   (on-surface "raft-wire"
     "control/consensus-v1-surface-separation"
     (vec := :actor-nodes 0))))
