;;;; Rust syntax projection. Positive numbers are call-site ordinals, zero
;;;; means absent. These are structural constraints, not control-flow proofs.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/method-contracts"
  :domains (dict :method #("execute_get" "execute_write" "append" "build_snapshot"
                           "install_snapshot" "persist_snapshot"))
  :observations (dict :module :text
                      :owner :text
                      :is_current_leader :nat
                      :ensure_linearizable :nat
                      :get :nat
                      :client_write :nat
                      :apply :nat
                      :append_entries :nat
                      :decode_snapshot :nat
                      :cross_check_snapshot :nat
                      :persist_snapshot :nat
                      :write_all :nat
                      :sync_all :nat
                      :rename :nat
                      :last-sync_all :nat
                      :last-decode_snapshot :nat
                      :submit_append_async :nat
                      :last-success :nat
                      :deferred :nat
                      :enqueue :nat
                      :driver :nat
                      :run-loop :nat
                      :flush :nat
                      :wal-write :nat
                      :wal-sync :nat
                      :wal-sync-next :nat
                      :wal-meta :nat
                      :batch-callback :nat
                      :batch-reply :nat
                      :meta-write :nat
                      :meta-sync :nat
                      :meta-rename :nat
                      :meta-dir-sync :nat)
  :invariants
  (vec
   (requirement "REQ-M3-RAFT-003/no-direct-mutation"
     (given (vec :or (vec := :method "execute_get") (vec := :method "execute_write"))
       (vec := :module "raft_data_plane")
       (vec := :owner "ReplicatedShardRequestHandler")
       (vec :< 0 :is_current_leader)
       (vec := 0 :apply)
       (vec := 0 :append_entries)
       (vec := 0 :submit_append_async)))

   (requirement "REQ-M3-READ-001/quorum-before-get"
     (given (vec := :method "execute_get")
       (vec :< :is_current_leader :ensure_linearizable)
       (vec :< :ensure_linearizable :get)
       (vec := :client_write 0)))

   (requirement "REQ-M3-WRITE-001/consensus-entry"
     (given (vec := :method "execute_write")
       (vec :< :is_current_leader :client_write)))

   (requirement "REQ-M3-DUR-002/append-callback-sites"
     (given (vec := :method "append")
       (vec := :module "raft_storage")
       (vec := :owner "HomeKvRaftLogStore")
       (vec :or
            (vec :and
                 (vec := 0 :submit_append_async)
                 (vec :< 0 :append_entries)
                 (vec :< :append_entries :last-success))
            (vec :and
                 (vec := 0 :append_entries)
                 (vec :< 0 :submit_append_async)
                 (vec := :deferred :submit_append_async)
                 (vec := 0 :last-success)
                 (vec :< 0 :enqueue)
                 (vec :< :enqueue :driver)
                 (vec :< 0 :run-loop)
                 (vec :< 0 :flush)
                 (vec :< 0 :wal-meta)
                 (vec :< :wal-meta :batch-callback)
                 (vec :< :batch-callback :batch-reply)))))

   (requirement "REQ-M5-BASE-002/flush-before-publication"
     (given (vec := :method "append")
       (vec :< 0 :wal-write)
       (vec :< :wal-write :wal-sync)
       (vec :< :wal-sync :wal-sync-next)
       (vec :< :wal-sync-next :wal-meta)))

   (requirement "REQ-M5-WAL-002/atomic-metadata"
     (given (vec := :method "append")
       (vec :< 0 :meta-write)
       (vec :< :meta-write :meta-sync)
       (vec :< :meta-sync :meta-rename)
       (vec :< :meta-rename :meta-dir-sync)))

   (requirement "REQ-M5-SNAP-001/builder"
     (given (vec := :method "build_snapshot")
       (vec := :module "raft")
       (vec := :owner "HomeKvSnapshotBuilder")
       (vec :< 0 :cross_check_snapshot)
       (vec :< :cross_check_snapshot :persist_snapshot)))

   (requirement "REQ-M5-SNAP-003/staging"
     (given (vec := :method "install_snapshot")
       (vec := :module "raft")
       (vec := :owner "HomeKvStateMachine")
       (vec :< 0 :decode_snapshot)
       (vec :< :decode_snapshot :persist_snapshot)))

   (requirement "REQ-M5-SNAP-001/persistence-order"
     (given (vec := :method "persist_snapshot")
       (vec := :module "raft")
       (vec := :owner "HomeKvStateMachine")
       (vec :< 0 :write_all)
       (vec :< :write_all :sync_all)
       (vec :< :sync_all :last-decode_snapshot)
       (vec :< :last-decode_snapshot :rename)
       (vec :< :rename :last-sync_all)))))
