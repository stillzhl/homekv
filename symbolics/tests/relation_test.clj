(ns homekv.symbolics.tests
  (:require [axiom.contract :as contract]
            [homekv.symbolics.relation :as relation]
            [homekv.symbolics.models :as models]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]))

(def sample
  {:schema/version 1 :id "issuance"
   :domains {:ordinal [0 1] :enabled [false true]}
   :observations {:issued :bool :receipt :text :members :ids}
   :invariants [{:id "safe" :assert [:implies :issued
                                      [:and :enabled [:<= 1 :ordinal]
                                       [:member :members 1] [:majority #{1 2 3} :members]
                                       [:or [:= :receipt "ok"] [:not :enabled]]]]}]})
(def cases (vec (for [i [0 1] b [true false]]
                  {:ordinal i :enabled b :issued (and b (= i 1))
                   :receipt "ok" :members #{1 2}})))

(deftest outcomes
  (let [pass (relation/check sample cases)
        incomplete (relation/check sample (pop cases))
        row (assoc (nth cases 2) :members #{1 4 5})
        bad (relation/check sample [row])]
    (is (= :allow (:result pass)))
    (is (= 4 (:expected pass)))
    (is (= :defer (:result incomplete)))
    (is (= :defer (:result (relation/check sample []))))
    (is (= :deny (:result bad)))
    (is (= {:rule "safe" :witness row} (:counterexample bad)))
    (is (= pass (relation/check sample cases)))
    (is (not= (:rows-digest pass) (:rows-digest incomplete)))
    (is (not= (:model-digest pass) (:model-digest (relation/check (assoc sample :id "other") cases))))))

(defn invalid? [spec rows]
  (try (relation/check spec rows) false
       (catch clojure.lang.ExceptionInfo ex (= :invalid (:axiom/error (ex-data ex))))))

(deftest malformed-never-passes
  (doseq [expr [[:unknown true] [:and false [:not :missing]] [:not 0]
                [:implies true] [:= :enabled 1] [:= :enabled #{}]
                [:majority :ordinal :members] [:member #{} true]
                [:or true [:eval "anything"]] [:< true false]]]
    (is (invalid? (assoc-in sample [:invariants 0 :assert] expr) [])))
  (doseq [domains [{:ordinal []} {:ordinal [1 1]} {:ordinal [1 true]}
                   {:ordinal (vec (range 4097)) :enabled [false true]}
                   {:ordinal [1] :enabled [true] :receipt [1]}]]
    (is (invalid? (assoc sample :domains domains) [])))
  (doseq [rows [[(first cases) (first cases)]
                [(assoc (first cases) :ordinal 3)]
                [(assoc (first cases) :issued "true")]
                [(assoc (first cases) :enabled #{})]
                [(assoc (first cases) :extra 1)]
                [(dissoc (first cases) :members)]]]
    (is (invalid? sample rows)))
  (is (invalid? (assoc sample :invariants []) []))
  (is (invalid? (update sample :invariants into (:invariants sample)) [])))

(defn violated [file row]
  (let [rules (models/data (io/file models/here "models" (str file ".edn")))]
    (get-in (relation/check rules [row]) [:counterexample :rule])))

(deftest architectural-shortcuts
  (is (= "REQ-FAIL-001/no-gossip-authority"
         (violated "architecture" {:component "placement" :imports #{"raft" "honey_bees"}})))
  (is (= "REQ-M3-RAFT-003/no-wal-shortcut"
         (violated "architecture" {:component "raft_data_plane" :imports #{"raft_storage"}})))
  (is (= "REQ-DM-BASE-003/data-model-leaf"
         (violated "architecture" {:component "data_model" :imports #{"raft"}})))
  (is (= "design/deterministic-apply"
         (violated "architecture" {:component "raft" :imports #{"placement" "openraft" "storage"}})))
  (is (nil? (violated "architecture" {:component "data_model" :imports #{}})))
  (is (nil? (violated "architecture" {:component "raft" :imports #{"placement" "openraft"}})))
  (is (nil? (violated "architecture" {:component "raft" :imports #{"data_model" "placement" "openraft"}})))
  (is (nil? (violated "architecture" {:component "raft_data_plane"
                                      :imports #{"data_model" "data_plane" "data_plane_runtime"
                                                 "placement" "raft" "routing" "storage" "openraft"}})))
  (is (nil? (violated "architecture" {:component "raft_data_plane"
                                      :imports #{"data_model" "data_plane" "data_plane_runtime"
                                                 "placement" "placement_raft" "raft" "routing"
                                                 "storage" "openraft"}})))
  (is (= "design/replicated-ingress"
         (violated "architecture" {:component "raft_data_plane"
                                   :imports #{"data_model" "data_plane" "data_plane_runtime"
                                              "movement" "placement" "raft" "routing" "storage"
                                              "openraft"}})))
  (is (nil? (violated "architecture" {:component "placement_node"
                                      :imports #{"data_model" "data_plane" "data_plane_runtime"
                                                 "movement" "movement_admission" "placement"
                                                 "placement_raft" "raft" "raft_data_plane"
                                                 "raft_network" "raft_observability"
                                                 "raft_storage" "raft_transport" "routing"
                                                 "openraft"}})))
  (is (nil? (violated "architecture" {:component "placement_node"
                                      :imports #{"data_model" "data_plane" "data_plane_runtime"
                                                 "movement" "movement_admission" "placement"
                                                 "placement_raft" "raft" "raft_data_plane"
                                                 "raft_network" "raft_observability"
                                                 "raft_storage" "raft_transport" "routing"
                                                 "storage" "openraft"}})))
  (is (= "REQ-FAIL-001/no-gossip-authority"
         (violated "architecture" {:component "placement_node"
                                   :imports #{"data_model" "data_plane" "data_plane_runtime"
                                              "honey_bees" "movement" "movement_admission"
                                              "placement" "placement_raft" "raft" "raft_data_plane"
                                              "raft_network" "raft_observability" "raft_storage"
                                              "raft_transport" "routing" "openraft"}})))
  (is (= "design/composition-root"
         (violated "architecture" {:component "placement_node"
                                   :imports #{"client" "data_model" "data_plane"
                                              "data_plane_runtime" "movement"
                                              "movement_admission" "placement" "placement_raft"
                                              "raft" "raft_data_plane" "raft_network"
                                              "raft_observability" "raft_storage" "raft_transport"
                                              "routing" "openraft"}})))
  (let [model (models/data (io/file models/here "models/structure.edn"))
        row (merge (zipmap (keys (:observations model)) (repeat 0))
                   {:method "execute_get" :module "raft_data_plane"
                    :owner "ReplicatedShardRequestHandler" :is_current_leader 1 :get 2})]
    (is (= "REQ-M3-READ-001/quorum-before-get" (violated "structure" row)))
    (is (= "REQ-M3-READ-001/quorum-before-get" (violated "structure" (assoc row :ensure_linearizable 3))))))

(deftest invalid-replies
  (let [valid {:leader-target true :reachable-count 2 :correct-shard true
               :target 1 :leader 1 :reachable #{1 2} :logged #{1 2}
               :ack true :read-served true :read-value "committed" :applied-value "committed"
               :write-wrong-shard false :read-wrong-shard false}]
    (is (= "REQ-CONS-005/minority"
           (violated "requests" (assoc valid :reachable #{1} :reachable-count 1))))
    (is (= "REQ-DUR-005/reopened-wal-quorum"
           (violated "requests" (assoc valid :logged #{1 7 8}))))
    (is (= "REQ-M3-WRITE-004/local-apply"
           (violated "requests" (assoc valid :applied-value ""))))
    (is (= "REQ-CONS-001/read-after-write"
           (violated "requests" (assoc valid :read-value "old"))))
    (is (= "REQ-M3-READ-003/authoritative"
           (violated "requests" (assoc valid :ack false :leader-target false :leader 2))))))

(deftest snapshot-counterexamples
  (let [row {:index 5 :term 3 :matching-meta true :same-value false :fits true
             :live "current" :previous "prior" :proposed "old" :after "old"
             :reopened "old" :installed true :pointer-unchanged false}]
    (is (= "REQ-M5-SNAP-003/monotonic" (violated "snapshot" row)))
    (is (= "REQ-M5-SNAP-003/reject" (violated "snapshot" (assoc row :installed false))))
    (is (= "REQ-M5-SNAP-006/limit" (violated "snapshot" (assoc row :fits false))))
    (is (= "REQ-DUR-003/installed-reopen"
           (violated "snapshot" (assoc row :index 7 :reopened "different"))))))

(deftest append-paths
  (let [spec (models/data (io/file models/here "models/structure.edn"))
        shared (merge (zipmap (keys (:observations spec)) (repeat 0))
                      {:method "append" :module "raft_storage" :owner "HomeKvRaftLogStore"
                       :wal-write 1 :wal-sync 2 :wal-sync-next 3 :wal-meta 4
                       :meta-write 2 :meta-sync 3 :meta-rename 4 :meta-dir-sync 5})
        direct (assoc shared :append_entries 3 :last-success 5)
        batch (assoc shared :submit_append_async 3 :deferred 3 :enqueue 1 :driver 2
                     :run-loop 1 :flush 1 :batch-callback 5 :batch-reply 6)]
    (doseq [row [direct batch]]
      (is (= :defer (:result (relation/check spec [row])))) ; other methods missing
      (doseq [field [:wal-write :wal-sync :wal-sync-next]]
        (is (= "REQ-M5-BASE-002/flush-before-publication"
               (violated "structure" (assoc row field 0)))))
      (is (= "REQ-M5-WAL-002/atomic-metadata"
             (violated "structure" (assoc row :meta-dir-sync 2)))))
    (doseq [row [(assoc direct :last-success 2)
                 (assoc batch :batch-callback 3) (assoc batch :batch-reply 4)
                 (assoc batch :last-success 1) (assoc batch :driver 0)
                 (assoc batch :deferred 0) (assoc batch :flush 0)]]
      (is (= "REQ-M3-DUR-002/append-callback-sites" (violated "structure" row))))))

(deftest wal-failure-atomicity
  (let [spec (models/data (io/file models/here "models/wal.edn"))
        rows (vec (for [fault ["none" "write" "sync" "metadata"] width [1 3]
                        :let [ok (= "none" fault) after (if ok "ab" "a")]]
                    {:fault fault :width width :prior "a" :before "a" :proposed "ab"
                     :accepted ok :live after :reopened after}))]
    (is (= :allow (:result (relation/check spec rows))))
    (is (= "control/persisted-prefix" (violated "wal" (assoc (first rows) :before ""))))
    (is (= "REQ-M5-WAL-004/complete-append" (violated "wal" (assoc (first rows) :reopened "a"))))
    (doseq [row (remove :accepted rows)]
      (is (= "REQ-M3-DUR-002/append-outcome" (violated "wal" (assoc row :accepted true))))
      (doseq [field [:live :reopened]]
        (is (= "REQ-M5-WAL-005/no-unacknowledged-suffix"
               (violated "wal" (assoc row field "ab"))))))))

(deftest snapshot-structure-and-lifecycle
  (let [zero-structure {:method "build_snapshot" :module "raft" :owner "HomeKvSnapshotBuilder"
                        :is_current_leader 0 :ensure_linearizable 0 :get 0 :client_write 0
                        :apply 0 :append_entries 0 :submit_append_async 0
                        :decode_snapshot 0 :cross_check_snapshot 0 :persist_snapshot 0
                        :write_all 0 :sync_all 0 :rename 0 :last-sync_all 0
                        :last-decode_snapshot 0 :last-success 0 :deferred 0 :enqueue 0
                        :driver 0 :run-loop 0 :flush 0 :wal-write 0 :wal-sync 0
                        :wal-sync-next 0 :wal-meta 0 :batch-callback 0 :batch-reply 0
                        :meta-write 0 :meta-sync 0 :meta-rename 0 :meta-dir-sync 0}
        persist-ok (assoc zero-structure
                          :method "persist_snapshot"
                          :owner "HomeKvStateMachine"
                          :write_all 10 :sync_all 20 :last-decode_snapshot 30
                          :rename 40 :last-sync_all 50)
        spec (models/data (io/file models/here "models/snapshot_lifecycle.edn"))
        rows (vec (for [op ["build" "install"]
                        fault ["none" "stage-write" "before-rename" "staged-corrupt" "after-rename"]
                        :let [ok (= "none" fault)
                              before-live (if (= op "build") "2:v2" "1:v1")
                              live-snap (if ok "2:v2" "1:v1")
                              live-applied (if ok "2:v2" before-live)
                              reopened (if (or ok (= fault "after-rename")) "2:v2" "1:v1")]]
                    {:op op :fault fault :prior "1:v1" :before-live before-live :target "2:v2"
                     :accepted ok :live-snap live-snap :live-applied live-applied
                     :reopened-snap reopened :reopened-applied reopened}))
        build-err (nth rows 1)
        install-err (nth rows 6)
        build-after (nth rows 4)]
    (is (= "REQ-M5-SNAP-001/builder"
           (violated "structure" (assoc zero-structure :persist_snapshot 8))))
    (is (= "REQ-M5-SNAP-001/persistence-order"
           (violated "structure" (assoc persist-ok :last-decode_snapshot 0))))
    (is (= "REQ-M5-SNAP-001/persistence-order"
           (violated "structure" (assoc persist-ok :last-decode_snapshot 45))))
    (is (= :allow (:result (relation/check spec rows))))
    (is (= "control/distinct-states"
           (violated "snapshot_lifecycle" (assoc (first rows) :target "1:v1"))))
    (is (= "REQ-M5-SNAP-001/crash-outcome"
           (violated "snapshot_lifecycle" (assoc build-err :accepted true))))
    (is (= "REQ-M5-SNAP-001/complete-advance"
           (violated "snapshot_lifecycle" (assoc (first rows) :reopened-snap "1:v1"))))
    (is (= "REQ-M5-SNAP-001/no-pointer-advance-on-error"
           (violated "snapshot_lifecycle" (assoc build-after :live-snap "2:v2"))))
    (is (= "REQ-M5-SNAP-001/no-pointer-advance-on-error"
           (violated "snapshot_lifecycle" (assoc install-err :live-applied "2:v2"))))
    (is (= "REQ-M5-SNAP-001/pre-rename-preserves-prior"
           (violated "snapshot_lifecycle" (assoc build-err :reopened-snap "2:v2"))))
    (is (= "REQ-M5-SNAP-001/no-torn-state-after-rename"
           (violated "snapshot_lifecycle" (assoc build-after :reopened-applied "2:v1"))))))

(deftest corruption-discrimination-and-isolation
  (let [spec (models/data (io/file models/here "models/corruption.edn"))
        rows (vec (for [surface ["wal-sealed" "wal-newest" "meta" "snapshot"]
                        fault ["none" "bitflip" "trunc-acked" "structural" "torn-tail"]
                        :let [expected (if (= surface "snapshot") "2:v1,v2" "1..14")
                              torn? (and (= surface "wal-newest") (= fault "torn-tail"))
                              opened (or (= fault "none") torn?)
                              recovered (if opened expected "error")]]
                    {:surface surface :fault fault :expected expected
                     :opened opened :truncated torn? :recovered recovered :sibling-ok true}))
        healthy (first rows)
        sealed-torn (nth rows 4)
        newest-torn (nth rows 9)]
    (is (= :allow (:result (relation/check spec rows))))
    (is (= "control/nonempty-fixture"
           (violated "corruption" (assoc healthy :expected ""))))
    (is (= "REQ-M5-COR-003/truncatable-only-at-newest-wal-tail"
           (violated "corruption" (assoc sealed-torn :opened true :recovered "1..14"))))
    (is (= "REQ-M5-WAL-005/torn-tail-truncation-recorded"
           (violated "corruption" (assoc newest-torn :truncated false))))
    (is (= "REQ-M5-COR-002/fail-closed-no-partial-state"
           (violated "corruption" (assoc sealed-torn :recovered "12..14"))))
    (is (= "REQ-M5-REC-003/exact-prefix-recovery"
           (violated "corruption" (assoc newest-torn :recovered "1..13"))))
    (is (= "REQ-M5-COR-002/sibling-isolation"
           (violated "corruption" (assoc healthy :sibling-ok false))))))

(deftest recovery-ops-read-only-and-classification
  (let [spec (models/data (io/file models/here "models/recovery_ops.edn"))
        scenarios ["healthy" "orphan-staging" "torn-tail" "trunc-acked"
                   "bitflip-sealed" "missing-segment" "corrupt-meta"]
        rows (vec (for [purge ["none" "purged"]
                        scenario scenarios
                        :let [expected (if (= purge "purged") 18 24)
                              status (case scenario
                                       ("healthy" "orphan-staging") "ok"
                                       "torn-tail" "torn_tail"
                                       "corrupt")
                              opened (not= status "corrupt")
                              recovered (if opened expected 0)]]
                    {:purge purge
                     :scenario scenario
                     :read-only true
                     :inspect-status status
                     :has-torn-candidate (= scenario "torn-tail")
                     :has-corrupt-finding (= status "corrupt")
                     :orphan-reported (= scenario "orphan-staging")
                     :opened opened
                     :expected-records expected
                     :recovered-records recovered
                     :exact-prefix opened
                     :metrics-fixed true}))
        healthy (first rows)
        orphan (nth rows 1)
        torn (nth rows 2)
        bitflip-sealed (nth rows 4)
        missing (nth rows 5)
        corrupt-meta (nth rows 6)]
    (is (= :allow (:result (relation/check spec rows))))
    (is (= "control/nonempty-fixture"
           (violated "recovery_ops" (assoc healthy :expected-records 0))))
    (is (= "REQ-M5-OPS-001/inspect-never-mutates-disk"
           (violated "recovery_ops" (assoc healthy :read-only false))))
    (is (= "REQ-M5-OPS-002/status-classification"
           (violated "recovery_ops" (assoc healthy :inspect-status "corrupt"))))
    (is (= "REQ-M5-OPS-002/status-classification"
           (violated "recovery_ops" (assoc torn :inspect-status "ok"))))
    (is (= "REQ-M5-OPS-002/status-classification"
           (violated "recovery_ops" (assoc bitflip-sealed :inspect-status "torn_tail"))))
    (is (= "REQ-M5-OPS-002/torn-tail-distinct-from-corruption"
           (violated "recovery_ops" (assoc torn :has-torn-candidate false))))
    (is (= "REQ-M5-OPS-002/torn-tail-distinct-from-corruption"
           (violated "recovery_ops" (assoc corrupt-meta :has-corrupt-finding false))))
    (is (= "REQ-M5-OPS-001/orphan-and-staging-reported"
           (violated "recovery_ops" (assoc orphan :orphan-reported false))))
    (is (= "REQ-M5-OPS-002/verify-matches-open-admission"
           (violated "recovery_ops" (assoc missing :opened true))))
    (is (= "REQ-M5-REC-001/bounded-post-purge-replay"
           (violated "recovery_ops" (assoc healthy :recovered-records 19))))
    (is (= "REQ-M5-REC-001/bounded-post-purge-replay"
           (violated "recovery_ops" (assoc healthy :exact-prefix false))))
    (is (= "REQ-M5-OPS-003/bounded-metrics-cardinality"
           (violated "recovery_ops" (assoc healthy :metrics-fixed false))))))

(deftest data-model-contracts
  (let [spec (models/data (io/file models/here "models/data_model.edn"))
        initials ["absent" "bytes-text" "bytes-int" "int64" "hash" "zset"]
        ops ["set-nx" "cas-ver-mismatch" "incr" "hset" "zadd-gt-ch" "dedup-retry"]
        rows (vec (for [initial initials
                        op ops
                        :let [before-live (not= initial "absent")
                              before-version (if before-live 1 0)
                              before-digest (str "init-" initial)
                              status (case op
                                       "set-nx" (if (= initial "absent") "applied" "cas-rejected")
                                       "cas-ver-mismatch" "cas-rejected"
                                       "incr" (if (#{"absent" "bytes-int" "int64"} initial) "applied" "wrong-type")
                                       "hset" (if (#{"absent" "hash"} initial) "applied" "wrong-type")
                                       "zadd-gt-ch" (if (#{"absent" "zset"} initial) "applied" "wrong-type")
                                       "dedup-retry" "applied")
                              applied? (= status "applied")
                              after-live (or before-live applied?)
                              after-version (if applied? (inc before-version) before-version)
                              after-digest (if applied? (str "after-" initial "-" op) before-digest)
                              retry? (= op "dedup-retry")
                              outcome (str "res-" initial "-" op)
                              bytes (case initial
                                      "absent" 0
                                      "bytes-text" 6
                                      "bytes-int" 3
                                      "int64" 9
                                      "hash" 5
                                      "zset" 21)]]
                    {:initial initial
                     :op op
                     :before-live before-live
                     :before-version before-version
                     :before-digest before-digest
                     :status status
                     :outcome outcome
                     :after-live after-live
                     :after-version after-version
                     :after-digest after-digest
                     :retry-outcome (if retry? outcome "none")
                     :retry-version after-version
                     :retry-digest (if retry? after-digest "none")
                     :final-digest after-digest
                     :replay-digest after-digest
                     :dedup-hits (if retry? 1 0)
                     :logical-bytes bytes
                     :metrics-logical-bytes bytes
                     :expected-bytes bytes
                     :structural-ok true}))
        find-row (fn [initial op]
                   (first (filter #(and (= (:initial %) initial) (= (:op %) op)) rows)))
        absent-set-nx (find-row "absent" "set-nx")
        int64-set-nx (find-row "int64" "set-nx")
        int64-cas-mismatch (find-row "int64" "cas-ver-mismatch")
        bytes-int-incr (find-row "bytes-int" "incr")
        int64-incr (find-row "int64" "incr")
        hash-incr (find-row "hash" "incr")
        dedup-hash (find-row "hash" "dedup-retry")]
    (is (= 36 (count rows)))
    (is (= :allow (:result (relation/check spec rows))))
    (is (= "control/initial-fixture"
           (violated "data_model" (assoc int64-incr :before-version 0))))
    (is (= "REQ-DM-TYPE-001/live-version"
           (violated "data_model" (assoc absent-set-nx :after-version 0))))
    (is (= "REQ-DM-TYPE-001/live-version"
           (violated "data_model" (assoc int64-incr :after-version 1))))
    (is (= "REQ-DM-TYPE-001/live-version"
           (violated "data_model" (assoc int64-incr :after-digest (:before-digest int64-incr)))))
    (is (= "REQ-DM-TYPE-001/failed-op-preservation"
           (violated "data_model" (assoc int64-cas-mismatch :after-version 2))))
    (is (= "REQ-DM-TYPE-001/failed-op-preservation"
           (violated "data_model" (assoc hash-incr :after-digest "mutated"))))
    (is (= "REQ-DM-CAS-004/precondition-outcome"
           (violated "data_model" (assoc int64-set-nx :status "applied" :after-version 2 :after-digest "mutated"))))
    (is (= "REQ-DM-CAS-004/precondition-outcome"
           (violated "data_model" (assoc int64-cas-mismatch :status "applied" :after-version 2 :after-digest "mutated"))))
    (is (= "REQ-DM-TYPE-002/wrong-type-isolation"
           (violated "data_model" (assoc hash-incr :status "applied" :after-version 2 :after-digest "mutated"))))
    (is (= "REQ-DM-TYPE-002/wrong-type-isolation"
           (violated "data_model" (assoc bytes-int-incr :status "wrong-type" :after-version 1 :after-digest (:before-digest bytes-int-incr)))))
    (is (= "REQ-DM-TYPE-002/wrong-type-isolation"
           (violated "data_model" (assoc dedup-hash :status "wrong-type" :after-version 1 :after-digest (:before-digest dedup-hash)))))
    (is (= "REQ-DM-BASE-005/logical-bytes-and-structural"
           (violated "data_model" (assoc int64-incr :structural-ok false))))
    (is (= "REQ-DM-BASE-005/logical-bytes-and-structural"
           (violated "data_model" (assoc int64-incr :logical-bytes 999))))
    (is (= "REQ-DM-BASE-005/logical-bytes-and-structural"
           (violated "data_model" (assoc int64-incr :metrics-logical-bytes 999))))
    (is (= "REQ-DM-BASE-006/deterministic-replay"
           (violated "data_model" (assoc int64-incr :replay-digest "diverged"))))
    (is (= "REQ-DM-DEDUP-003/duplicate-token-replay"
           (violated "data_model" (assoc dedup-hash :retry-outcome "different"))))
    (is (= "REQ-DM-DEDUP-003/duplicate-token-replay"
           (violated "data_model" (assoc dedup-hash :retry-digest "changed"))))
    (is (= "REQ-DM-DEDUP-003/duplicate-token-replay"
           (violated "data_model" (assoc dedup-hash :dedup-hits 0))))
    (is (= "REQ-DM-DEDUP-003/duplicate-token-replay"
           (violated "data_model" (assoc int64-incr :dedup-hits 1))))))

(deftest local-shard-contracts
  (let [spec (models/data (io/file models/here "models/shard_engine.edn"))
        routes ["owned" "wrong-shard"]
        ops ["put-get-legacy" "cas-if-absent" "incr" "hset-hdel-empty"
             "ttl-expire-simclock" "dedup-retry"]
        rows (vec (for [route routes
                        op ops
                        :let [owned? (= route "owned")
                              before-mut (if owned? 0 1)
                              after-mut (if owned?
                                          (if (= op "hset-hdel-empty") 2 1)
                                          1)
                              before-dig (str "before-" route "-" op)
                              after-dig (if owned?
                                          (str "after-" op)
                                          before-dig)
                              secondary (if owned?
                                          (case op
                                            "put-get-legacy" "found"
                                            "hset-hdel-empty" "emptied"
                                            "ttl-expire-simclock" "expired"
                                            "dedup-retry" "replayed"
                                            "none")
                                          (if (#{"cas-if-absent" "incr"} op)
                                            "none"
                                            "wrong-shard"))
                              empty-end? (and owned? (#{"hset-hdel-empty" "ttl-expire-simclock"} op))
                              keys-count (if empty-end? 0 1)
                              bytes (if empty-end? 0 24)]]
                    {:route route
                     :op op
                     :status (if owned? "applied" "wrong-shard")
                     :secondary-status secondary
                     :wrong-shard-rejected (not owned?)
                     :before-mutations before-mut
                     :after-mutations after-mut
                     :before-digest before-dig
                     :after-digest after-dig
                     :replay-digest after-dig
                     :shard-key-count keys-count
                     :v2-type-sum keys-count
                     :shard-logical-bytes bytes
                     :v2-logical-bytes bytes
                     :expected-bytes bytes
                     :empty-metrics-keys 22
                     :after-metrics-keys 22
                     :metrics-keys-match true
                     :cas-succeeded (if (and owned? (= op "cas-if-absent")) 1 0)
                     :active-expirations (if (and owned? (= op "ttl-expire-simclock")) 1 0)
                     :dedup-hits (if (and owned? (= op "dedup-retry")) 1 0)}))
        find-row (fn [route op]
                   (first (filter #(and (= (:route %) route) (= (:op %) op)) rows)))
        owned-legacy (find-row "owned" "put-get-legacy")
        owned-cas (find-row "owned" "cas-if-absent")
        owned-incr (find-row "owned" "incr")
        owned-hdel (find-row "owned" "hset-hdel-empty")
        owned-ttl (find-row "owned" "ttl-expire-simclock")
        owned-dedup (find-row "owned" "dedup-retry")
        wrong-incr (find-row "wrong-shard" "incr")
        wrong-ttl (find-row "wrong-shard" "ttl-expire-simclock")]
    (is (= 12 (count rows)))
    (is (= :allow (:result (relation/check spec rows))))
    (is (= "REQ-DM-BASE-002/wrong-shard-isolation"
           (violated "shard_engine" (assoc wrong-incr :wrong-shard-rejected false))))
    (is (= "REQ-DM-BASE-002/wrong-shard-isolation"
           (violated "shard_engine" (assoc wrong-incr :status "applied"))))
    (is (= "REQ-DM-BASE-002/wrong-shard-isolation"
           (violated "shard_engine" (assoc wrong-incr :after-mutations 2))))
    (is (= "REQ-DM-BASE-002/wrong-shard-isolation"
           (violated "shard_engine" (assoc wrong-incr :after-digest "mutated"))))
    (is (= "REQ-DM-TYPE-009/inline-logical-bytes"
           (violated "shard_engine" (assoc owned-incr :v2-logical-bytes 999))))
    (is (= "REQ-DM-TYPE-009/inline-logical-bytes"
           (violated "shard_engine" (assoc owned-incr :shard-logical-bytes 999 :v2-logical-bytes 999))))
    (is (= "REQ-DM-TYPE-009/inline-logical-bytes"
           (violated "shard_engine" (assoc owned-incr :v2-type-sum 0))))
    (is (= "REQ-DM-BASE-006/dst-clock-determinism"
           (violated "shard_engine" (assoc owned-ttl :replay-digest "diverged"))))
    (is (= "REQ-DM-BASE-006/dst-clock-determinism"
           (violated "shard_engine" (assoc owned-incr :before-digest ""))))
    (is (= "REQ-DM-OPS-001/fixed-metrics-keys"
           (violated "shard_engine" (assoc owned-incr :empty-metrics-keys 21))))
    (is (= "REQ-DM-OPS-001/fixed-metrics-keys"
           (violated "shard_engine" (assoc owned-hdel :after-metrics-keys 23))))
    (is (= "REQ-DM-OPS-001/fixed-metrics-keys"
           (violated "shard_engine" (assoc owned-incr :metrics-keys-match false))))
    (is (= "control/route-completeness"
           (violated "shard_engine" (assoc owned-incr :status "error"))))
    (is (= "control/route-completeness"
           (violated "shard_engine" (assoc owned-incr :after-mutations 0))))
    (is (= "control/route-completeness"
           (violated "shard_engine" (assoc owned-incr :after-digest (:before-digest owned-incr) :replay-digest (:before-digest owned-incr)))))
    (is (= "control/route-completeness"
           (violated "shard_engine" (assoc owned-legacy :secondary-status "missing"))))
    (is (= "control/route-completeness"
           (violated "shard_engine" (assoc owned-cas :cas-succeeded 0))))
    (is (= "control/route-completeness"
           (violated "shard_engine" (assoc owned-hdel :secondary-status "nonempty" :shard-key-count 1 :v2-type-sum 1 :shard-logical-bytes 10 :v2-logical-bytes 10 :expected-bytes 10))))
    (is (= "control/route-completeness"
           (violated "shard_engine" (assoc owned-ttl :active-expirations 0))))
    (is (= "control/route-completeness"
           (violated "shard_engine" (assoc owned-dedup :after-mutations 2))))
    (is (= "control/route-completeness"
           (violated "shard_engine" (assoc owned-dedup :dedup-hits 0))))
    (is (= "control/route-completeness"
           (violated "shard_engine" (assoc wrong-ttl :secondary-status "not-expired"))))))

(deftest replicated-data-contracts
  (let [spec (models/data (io/file models/here "models/replicated_data.edn"))
        paths ["wal-replay" "snapshot-v2-tail"]
        scenarios ["rich-types" "cas-version" "wrong-type-isolation"
                   "v1-snapshot-upgrade" "corrupt-v2-reject" "expire-batch-parity"]
        rows (vec (for [path paths
                        scenario scenarios
                        :let [snap? (= path "snapshot-v2-tail")
                              init-dig (str "init-" scenario)
                              final-dig (str "final-" scenario)
                              applied (case scenario
                                        "rich-types" 9
                                        "cas-version" 7
                                        "wrong-type-isolation" 7
                                        "v1-snapshot-upgrade" 5
                                        "corrupt-v2-reject" 5
                                        "expire-batch-parity" 7)
                              key-count (case scenario
                                          "rich-types" 6
                                          "cas-version" 1
                                          "wrong-type-isolation" 3
                                          "v1-snapshot-upgrade" 3
                                          "corrupt-v2-reject" 4
                                          "expire-batch-parity" 2)
                              clock-ms (case scenario
                                         "rich-types" 108
                                         "cas-version" 206
                                         "wrong-type-isolation" 320
                                         "v1-snapshot-upgrade" 600
                                         "corrupt-v2-reject" 130
                                         "expire-batch-parity" 1500)
                              bytes (case scenario
                                      "rich-types" 85
                                      "cas-version" 7
                                      "wrong-type-isolation" 34
                                      "v1-snapshot-upgrade" 29
                                      "corrupt-v2-reject" 47
                                      "expire-batch-parity" 24)
                              status (case scenario
                                       "rich-types" "converged"
                                       "cas-version" "cas-converged"
                                       "wrong-type-isolation" "wrong-type"
                                       "v1-snapshot-upgrade" "upgraded"
                                       "corrupt-v2-reject" "rejected"
                                       "expire-batch-parity" "expired")
                              wt? (= scenario "wrong-type-isolation")
                              v1? (= scenario "v1-snapshot-upgrade")
                              corrupt? (= scenario "corrupt-v2-reject")
                              exp? (= scenario "expire-batch-parity")]]
                    {:path path
                     :scenario scenario
                     :status status
                     :initial-digest init-dig
                     :leader-digest final-dig
                     :follower-a-digest final-dig
                     :follower-b-digest final-dig
                     :recovery-digest final-dig
                     :wal-parity-digest final-dig
                     :leader-applied applied
                     :follower-a-applied applied
                     :follower-b-applied applied
                     :recovery-applied applied
                     :key-count key-count
                     :logical-bytes bytes
                     :expected-bytes bytes
                     :structural-ok true
                     :snapshot-version (if snap? 2 0)
                     :cas-final-version (if (= scenario "cas-version") 3 0)
                     :wrong-type-rejected wt?
                     :pre-wt-digest (if wt? final-dig "none")
                     :pre-wt-version (if wt? 1 0)
                     :post-wt-version (if wt? 1 0)
                     :pre-wt-bytes (if wt? bytes 0)
                     :v1-upgraded-version (if v1? 1 0)
                     :v1-upgraded-expires-none v1?
                     :v1-upgraded-clock-ms 0
                     :v1-upgraded-structural-ok v1?
                     :corrupt-rejected corrupt?
                     :prior-digest (if corrupt? final-dig "none")
                     :after-corrupt-digest (if corrupt? final-dig "none")
                     :prior-applied (if corrupt? applied 0)
                     :after-corrupt-applied (if corrupt? applied 0)
                     :expired-count (if exp? 2 0)
                     :kept-key-live exp?
                     :logical-clock-ms clock-ms}))
        find-row (fn [path scenario]
                   (first (filter #(and (= (:path %) path) (= (:scenario %) scenario)) rows)))
        rich-wal (find-row "wal-replay" "rich-types")
        rich-snap (find-row "snapshot-v2-tail" "rich-types")
        cas-snap (find-row "snapshot-v2-tail" "cas-version")
        wt-wal (find-row "wal-replay" "wrong-type-isolation")
        v1-wal (find-row "wal-replay" "v1-snapshot-upgrade")
        corrupt-snap (find-row "snapshot-v2-tail" "corrupt-v2-reject")
        exp-snap (find-row "snapshot-v2-tail" "expire-batch-parity")]
    (is (= 12 (count rows)))
    (is (= :allow (:result (relation/check spec rows))))
    (is (= "REQ-DM-BASE-001/replica-digest-agreement"
           (violated "replicated_data" (assoc rich-wal :follower-a-digest "diverged"))))
    (is (= "REQ-DM-BASE-001/replica-digest-agreement"
           (violated "replicated_data" (assoc rich-wal :follower-b-digest "diverged"))))
    (is (= "REQ-DM-BASE-001/replica-digest-agreement"
           (violated "replicated_data" (assoc rich-wal :follower-b-applied 8))))
    (is (= "REQ-DM-BASE-001/replica-digest-agreement"
           (violated "replicated_data" (assoc rich-wal :leader-digest ""))))
    (is (= "REQ-DM-SNAP-001/wal-vs-snapshot-v2-parity"
           (violated "replicated_data" (assoc rich-snap :recovery-digest "diverged"))))
    (is (= "REQ-DM-SNAP-001/wal-vs-snapshot-v2-parity"
           (violated "replicated_data" (assoc rich-snap :wal-parity-digest "diverged"))))
    (is (= "REQ-DM-SNAP-001/wal-vs-snapshot-v2-parity"
           (violated "replicated_data" (assoc rich-snap :recovery-applied 8))))
    (is (= "REQ-DM-SNAP-001/wal-vs-snapshot-v2-parity"
           (violated "replicated_data" (assoc rich-snap :logical-bytes 999))))
    (is (= "REQ-DM-SNAP-001/wal-vs-snapshot-v2-parity"
           (violated "replicated_data" (assoc rich-snap :structural-ok false))))
    (is (= "REQ-DM-SNAP-001/wal-vs-snapshot-v2-parity"
           (violated "replicated_data" (assoc rich-snap :snapshot-version 1))))
    (is (= "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard"
           (violated "replicated_data" (assoc v1-wal :v1-upgraded-version 0))))
    (is (= "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard"
           (violated "replicated_data" (assoc v1-wal :v1-upgraded-expires-none false))))
    (is (= "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard"
           (violated "replicated_data" (assoc v1-wal :v1-upgraded-clock-ms 50))))
    (is (= "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard"
           (violated "replicated_data" (assoc v1-wal :v1-upgraded-structural-ok false))))
    (is (= "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard"
           (violated "replicated_data" (assoc corrupt-snap :corrupt-rejected false))))
    (is (= "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard"
           (violated "replicated_data" (assoc corrupt-snap :after-corrupt-digest "mutated"))))
    (is (= "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard"
           (violated "replicated_data" (assoc corrupt-snap :after-corrupt-applied 10))))
    (is (= "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard"
           (violated "replicated_data" (assoc rich-wal :corrupt-rejected true))))
    (is (= "REQ-DM-TYPE-002/replicated-wrong-type-isolation"
           (violated "replicated_data" (assoc wt-wal :wrong-type-rejected false))))
    (is (= "REQ-DM-TYPE-002/replicated-wrong-type-isolation"
           (violated "replicated_data" (assoc wt-wal :pre-wt-digest "changed"))))
    (is (= "REQ-DM-TYPE-002/replicated-wrong-type-isolation"
           (violated "replicated_data" (assoc wt-wal :post-wt-version 2))))
    (is (= "REQ-DM-TYPE-002/replicated-wrong-type-isolation"
           (violated "replicated_data" (assoc wt-wal :pre-wt-bytes 1))))
    (is (= "REQ-DM-TYPE-002/replicated-wrong-type-isolation"
           (violated "replicated_data" (assoc rich-wal :wrong-type-rejected true))))
    (is (= "control/scenario-completeness"
           (violated "replicated_data" (assoc rich-wal :snapshot-version 2))))
    (is (= "control/scenario-completeness"
           (violated "replicated_data" (assoc rich-wal :key-count 5))))
    (is (= "control/scenario-completeness"
           (violated "replicated_data" (assoc cas-snap :cas-final-version 2))))
    (is (= "control/scenario-completeness"
           (violated "replicated_data" (assoc exp-snap :expired-count 1))))
    (is (= "control/scenario-completeness"
           (violated "replicated_data" (assoc exp-snap :kept-key-live false))))
    (is (= "control/scenario-completeness"
           (violated "replicated_data" (assoc wt-wal :status "converged"))))
    (is (= "control/scenario-completeness"
           (violated "replicated_data"
                     (assoc rich-wal
                            :leader-digest (:initial-digest rich-wal)
                            :follower-a-digest (:initial-digest rich-wal)
                            :follower-b-digest (:initial-digest rich-wal)
                            :recovery-digest (:initial-digest rich-wal)
                            :wal-parity-digest (:initial-digest rich-wal)))))))

(deftest deterministic-ttl-contracts
  (let [spec (models/data (io/file models/here "models/deterministic_ttl.edn"))
        modes ["direct-cluster" "snapshot-v2-failover"]
        scenarios ["clock-skew-monotonic" "read-barrier-no-zombie"
                   "ttl-command-matrix" "cas-post-expiry"
                   "sweep-refresh-race" "dst-seed-parity"]
        rows (vec (for [mode modes
                        scenario scenarios
                        :let [snap? (= mode "snapshot-v2-failover")
                              init-dig (str "init-" scenario)
                              final-dig (str "final-" scenario)
                              init-clk (case scenario
                                         "clock-skew-monotonic" 100000000
                                         "read-barrier-no-zombie" 10000
                                         "ttl-command-matrix" 100000
                                         "cas-post-expiry" 10000
                                         "sweep-refresh-race" 1000
                                         "dst-seed-parity" 10000)
                              cmd-ts (case scenario
                                       "clock-skew-monotonic" 100001000
                                       "read-barrier-no-zombie" 11500
                                       "ttl-command-matrix" 106000
                                       "cas-post-expiry" 10600
                                       "sweep-refresh-race" 2500
                                       "dst-seed-parity" 20000)
                              status (case scenario
                                       "clock-skew-monotonic" "monotonic-converged"
                                       "read-barrier-no-zombie" "barrier-committed"
                                       "ttl-command-matrix" "ttl-matrix-ok"
                                       "cas-post-expiry" "cas-post-expiry-ok"
                                       "sweep-refresh-race" "sweep-preserved-refresh"
                                       "dst-seed-parity" "dst-parity-ok")
                              key-count (case scenario
                                          "clock-skew-monotonic" 5
                                          "read-barrier-no-zombie" 1
                                          "ttl-command-matrix" 2
                                          "cas-post-expiry" 1
                                          "sweep-refresh-race" 1
                                          "dst-seed-parity" 4)
                              bytes (case scenario
                                      "clock-skew-monotonic" 50
                                      "read-barrier-no-zombie" 11
                                      "ttl-command-matrix" 17
                                      "cas-post-expiry" 18
                                      "sweep-refresh-race" 11
                                      "dst-seed-parity" 60)
                              barrier? (= scenario "read-barrier-no-zombie")
                              cas? (= scenario "cas-post-expiry")
                              sweep? (= scenario "sweep-refresh-race")
                              dst? (= scenario "dst-seed-parity")]]
                    {:mode mode
                     :scenario scenario
                     :status status
                     :initial-digest init-dig
                     :leader-digest final-dig
                     :follower-a-digest final-dig
                     :follower-b-digest final-dig
                     :dst-replay-digest final-dig
                     :initial-clock-ms init-clk
                     :command-ts-ms cmd-ts
                     :logical-clock-ms cmd-ts
                     :leader-clock-monotonic true
                     :snapshot-version (if snap? 2 0)
                     :key-count key-count
                     :logical-bytes bytes
                     :expected-bytes bytes
                     :read-barrier-committed barrier?
                     :key-live false
                     :zombie-resurrected false
                     :cas-stale-applied false
                     :cas-absent-applied cas?
                     :cas-final-version (if cas? 2 0)
                     :lazy-expirations (if cas? 4 0)
                     :active-expirations (case scenario
                                           "read-barrier-no-zombie" 1
                                           "sweep-refresh-race" 6
                                           "dst-seed-parity" 7
                                           0)
                     :kept-key-live sweep?
                     :dst-seed-diverged dst?}))
        find-row (fn [mode scenario]
                   (first (filter #(and (= (:mode %) mode) (= (:scenario %) scenario)) rows)))
        skew-direct (find-row "direct-cluster" "clock-skew-monotonic")
        zombie-snap (find-row "snapshot-v2-failover" "read-barrier-no-zombie")
        ttl-direct (find-row "direct-cluster" "ttl-command-matrix")
        cas-direct (find-row "direct-cluster" "cas-post-expiry")
        sweep-snap (find-row "snapshot-v2-failover" "sweep-refresh-race")
        dst-direct (find-row "direct-cluster" "dst-seed-parity")
        dst-snap (find-row "snapshot-v2-failover" "dst-seed-parity")]
    (is (= 12 (count rows)))
    (is (= :allow (:result (relation/check spec rows))))
    (is (= "REQ-DM-TTL-001/monotonic-proposal-clock"
           (violated "deterministic_ttl" (assoc skew-direct :leader-clock-monotonic false))))
    (is (= "REQ-DM-TTL-001/monotonic-proposal-clock"
           (violated "deterministic_ttl" (assoc skew-direct :command-ts-ms 99000000))))
    (is (= "REQ-DM-TTL-001/monotonic-proposal-clock"
           (violated "deterministic_ttl" (assoc skew-direct :logical-clock-ms 100000500))))
    (is (= "REQ-DM-TTL-001/monotonic-proposal-clock"
           (violated "deterministic_ttl" (assoc skew-direct :follower-a-digest "diverged"))))
    (is (= "REQ-DM-TTL-001/monotonic-proposal-clock"
           (violated "deterministic_ttl" (assoc skew-direct :follower-b-digest "diverged"))))
    (is (= "REQ-DM-TTL-001/monotonic-proposal-clock"
           (violated "deterministic_ttl" (assoc skew-direct :leader-digest ""))))
    (is (= "REQ-DM-TTL-002/no-zombie-resurrection"
           (violated "deterministic_ttl" (assoc zombie-snap :read-barrier-committed false))))
    (is (= "REQ-DM-TTL-002/no-zombie-resurrection"
           (violated "deterministic_ttl" (assoc zombie-snap :key-live true))))
    (is (= "REQ-DM-TTL-002/no-zombie-resurrection"
           (violated "deterministic_ttl" (assoc zombie-snap :zombie-resurrected true))))
    (is (= "REQ-DM-TTL-002/no-zombie-resurrection"
           (violated "deterministic_ttl" (assoc zombie-snap :active-expirations 0))))
    (is (= "REQ-DM-CAS-003/post-expiry-precondition"
           (violated "deterministic_ttl" (assoc cas-direct :cas-stale-applied true))))
    (is (= "REQ-DM-CAS-003/post-expiry-precondition"
           (violated "deterministic_ttl" (assoc cas-direct :cas-absent-applied false))))
    (is (= "REQ-DM-CAS-003/post-expiry-precondition"
           (violated "deterministic_ttl" (assoc cas-direct :cas-final-version 0))))
    (is (= "REQ-DM-CAS-003/post-expiry-precondition"
           (violated "deterministic_ttl" (assoc cas-direct :lazy-expirations 3))))
    (is (= "REQ-DM-CAS-003/post-expiry-precondition"
           (violated "deterministic_ttl" (assoc cas-direct :logical-bytes 999))))
    (is (= "REQ-DM-CAS-003/post-expiry-precondition"
           (violated "deterministic_ttl" (assoc skew-direct :cas-stale-applied true))))
    (is (= "REQ-DM-CAS-003/post-expiry-precondition"
           (violated "deterministic_ttl" (assoc skew-direct :cas-absent-applied true))))
    (is (= "REQ-DM-CAS-003/post-expiry-precondition"
           (violated "deterministic_ttl" (assoc skew-direct :cas-final-version 1))))
    (is (= "REQ-DM-TTL-005/sweep-refresh-safety"
           (violated "deterministic_ttl" (assoc sweep-snap :kept-key-live false))))
    (is (= "REQ-DM-TTL-005/sweep-refresh-safety"
           (violated "deterministic_ttl" (assoc sweep-snap :active-expirations 0))))
    (is (= "REQ-DM-TTL-005/sweep-refresh-safety"
           (violated "deterministic_ttl" (assoc ttl-direct :kept-key-live true))))
    (is (= "REQ-DM-BASE-006/dst-replay-and-snapshot-parity"
           (violated "deterministic_ttl" (assoc dst-direct :dst-replay-digest "diverged"))))
    (is (= "REQ-DM-BASE-006/dst-replay-and-snapshot-parity"
           (violated "deterministic_ttl" (assoc dst-direct :initial-digest ""))))
    (is (= "REQ-DM-BASE-006/dst-replay-and-snapshot-parity"
           (violated "deterministic_ttl" (assoc dst-direct :logical-bytes 999))))
    (is (= "REQ-DM-BASE-006/dst-replay-and-snapshot-parity"
           (violated "deterministic_ttl" (assoc dst-snap :snapshot-version 0))))
    (is (= "REQ-DM-BASE-006/dst-replay-and-snapshot-parity"
           (violated "deterministic_ttl" (assoc dst-direct :dst-seed-diverged false))))
    (is (= "control/ttl-matrix-completeness"
           (violated "deterministic_ttl" (assoc skew-direct :snapshot-version 2))))
    (is (= "control/ttl-matrix-completeness"
           (violated "deterministic_ttl" (assoc skew-direct :key-count 0))))
    (is (= "control/ttl-matrix-completeness"
           (violated "deterministic_ttl" (assoc skew-direct :logical-bytes 0 :expected-bytes 0))))
    (is (= "control/ttl-matrix-completeness"
           (violated "deterministic_ttl" (assoc ttl-direct :status "error"))))
    (is (= "control/ttl-matrix-completeness"
           (violated "deterministic_ttl" (assoc cas-direct :cas-final-version 1))))
    (is (= "control/ttl-matrix-completeness"
           (violated "deterministic_ttl" (assoc sweep-snap :active-expirations 4))))
    (is (= "control/ttl-matrix-completeness"
           (violated "deterministic_ttl"
                     (assoc dst-direct
                            :leader-digest (:initial-digest dst-direct)
                            :follower-a-digest (:initial-digest dst-direct)
                            :follower-b-digest (:initial-digest dst-direct)
                            :dst-replay-digest (:initial-digest dst-direct)))))))

(deftest replicated-dedup-and-metrics
  (let [spec (models/data (io/file models/here "models/idempotency_and_metrics.edn"))
        paths ["wal-failover" "snapshot-v2-install"]
        scenarios ["non-idempotent-retry" "cached-rejection-retry"
                   "payload-conflict" "entry-window-eviction"
                   "byte-and-client-cap" "fixed-metrics-series"]
        rows (vec (for [path paths
                        scenario scenarios
                        :let [snap? (= path "snapshot-v2-install")
                              init-dig (str "init-" scenario)
                              final-dig (str "final-" scenario)
                              status (case scenario
                                       "non-idempotent-retry" "session-retry-ok"
                                       "cached-rejection-retry" "rejection-cached-ok"
                                       "payload-conflict" "conflict-rejected-ok"
                                       "entry-window-eviction" "window-eviction-ok"
                                       "byte-and-client-cap" "caps-enforced-ok"
                                       "fixed-metrics-series" "metrics-cardinality-ok")
                              key-count (case scenario
                                          "non-idempotent-retry" 11
                                          "cached-rejection-retry" 4
                                          "payload-conflict" 2
                                          "entry-window-eviction" 1
                                          "byte-and-client-cap" 3
                                          "fixed-metrics-series" 209)
                              bytes (case scenario
                                      "non-idempotent-retry" 160
                                      "cached-rejection-retry" 64
                                      "payload-conflict" 28
                                      "entry-window-eviction" 14
                                      "byte-and-client-cap" 720
                                      "fixed-metrics-series" 3200)
                              ver (case scenario
                                    "non-idempotent-retry" 2
                                    "cached-rejection-retry" 1
                                    "payload-conflict" 1
                                    "entry-window-eviction" 8
                                    "byte-and-client-cap" 20
                                    "fixed-metrics-series" 30)
                              hits (case scenario
                                     "non-idempotent-retry" 12
                                     "cached-rejection-retry" 4
                                     "payload-conflict" 1
                                     "entry-window-eviction" 2
                                     "byte-and-client-cap" 1
                                     "fixed-metrics-series" 1)
                              conflicts (case scenario
                                          "payload-conflict" 2
                                          "fixed-metrics-series" 1
                                          0)
                              win-exp (case scenario
                                        "entry-window-eviction" 4
                                        "byte-and-client-cap" 3
                                        "fixed-metrics-series" 1
                                        0)
                              evicts (case scenario
                                       "entry-window-eviction" 4
                                       "byte-and-client-cap" 16
                                       "fixed-metrics-series" 22
                                       0)
                              entries (case scenario
                                        "non-idempotent-retry" 12
                                        "cached-rejection-retry" 4
                                        "payload-conflict" 1
                                        "entry-window-eviction" 4
                                        "byte-and-client-cap" 6
                                        "fixed-metrics-series" 8)
                              max-entries (case scenario
                                            "entry-window-eviction" 4
                                            "byte-and-client-cap" 6
                                            "fixed-metrics-series" 8
                                            16)
                              dedup-bytes (case scenario
                                            "non-idempotent-retry" 256
                                            "cached-rejection-retry" 128
                                            "payload-conflict" 16
                                            "entry-window-eviction" 64
                                            "byte-and-client-cap" 96
                                            "fixed-metrics-series" 128)
                              max-bytes (case scenario
                                          "non-idempotent-retry" 16384
                                          "cached-rejection-retry" 8192
                                          "payload-conflict" 8192
                                          "entry-window-eviction" 16384
                                          "byte-and-client-cap" 256
                                          "fixed-metrics-series" 4096)
                              watermarks (case scenario
                                           "entry-window-eviction" 2
                                           "byte-and-client-cap" 8
                                           "fixed-metrics-series" 16
                                           0)
                              max-clients (if (= scenario "byte-and-client-cap") 8 16)]]
                    {:path path
                     :scenario scenario
                     :status status
                     :initial-digest init-dig
                     :before-retry-digest final-dig
                     :leader-digest final-dig
                     :follower-a-digest final-dig
                     :follower-b-digest final-dig
                     :recovery-digest final-dig
                     :snapshot-version (if snap? 2 0)
                     :key-count key-count
                     :logical-bytes bytes
                     :expected-bytes bytes
                     :version-before ver
                     :version-after ver
                     :dedup-hits hits
                     :dedup-conflicts conflicts
                     :dedup-window-expired win-exp
                     :dedup-evictions evicts
                     :dedup-entries entries
                     :max-dedup-entries max-entries
                     :dedup-bytes dedup-bytes
                     :max-dedup-bytes max-bytes
                     :watermark-clients watermarks
                     :max-dedup-clients max-clients
                     :recovery-active-entries entries
                     :recovery-watermark-count watermarks
                     :retry-response-matched true
                     :conflict-rejected (pos? conflicts)
                     :window-expired-rejected (pos? win-exp)
                     :rejection-no-double-count (= scenario "cached-rejection-retry")
                     :session-seq-untokenized-ok (= scenario "non-idempotent-retry")
                     :series-count 22
                     :json-key-count 22
                     :metrics-keys-match true}))
        find-row (fn [path scenario]
                   (first (filter #(and (= (:path %) path) (= (:scenario %) scenario)) rows)))
        retry-wal (find-row "wal-failover" "non-idempotent-retry")
        rej-snap (find-row "snapshot-v2-install" "cached-rejection-retry")
        conf-wal (find-row "wal-failover" "payload-conflict")
        evict-snap (find-row "snapshot-v2-install" "entry-window-eviction")
        caps-snap (find-row "snapshot-v2-install" "byte-and-client-cap")
        metrics-wal (find-row "wal-failover" "fixed-metrics-series")]
    (is (= 12 (count rows)))
    (is (= :allow (:result (relation/check spec rows))))
    (is (= "REQ-DM-DEDUP-003/at-most-once-and-conflict"
           (violated "idempotency_and_metrics" (assoc retry-wal :dedup-hits 0))))
    (is (= "REQ-DM-DEDUP-003/at-most-once-and-conflict"
           (violated "idempotency_and_metrics" (assoc retry-wal :retry-response-matched false))))
    (is (= "REQ-DM-DEDUP-003/at-most-once-and-conflict"
           (violated "idempotency_and_metrics" (assoc retry-wal :leader-digest "mutated"))))
    (is (= "REQ-DM-DEDUP-003/at-most-once-and-conflict"
           (violated "idempotency_and_metrics" (assoc retry-wal :version-after 3))))
    (is (= "REQ-DM-DEDUP-003/at-most-once-and-conflict"
           (violated "idempotency_and_metrics" (assoc retry-wal :session-seq-untokenized-ok false))))
    (is (= "REQ-DM-DEDUP-003/at-most-once-and-conflict"
           (violated "idempotency_and_metrics" (assoc rej-snap :rejection-no-double-count false))))
    (is (= "REQ-DM-DEDUP-003/at-most-once-and-conflict"
           (violated "idempotency_and_metrics" (assoc conf-wal :conflict-rejected false))))
    (is (= "REQ-DM-DEDUP-003/at-most-once-and-conflict"
           (violated "idempotency_and_metrics" (assoc conf-wal :dedup-conflicts 0))))
    (is (= "REQ-DM-DEDUP-003/at-most-once-and-conflict"
           (violated "idempotency_and_metrics" (assoc retry-wal :conflict-rejected true))))
    (is (= "REQ-DM-DEDUP-004/failover-and-snapshot-parity"
           (violated "idempotency_and_metrics" (assoc retry-wal :follower-a-digest "diverged"))))
    (is (= "REQ-DM-DEDUP-004/failover-and-snapshot-parity"
           (violated "idempotency_and_metrics" (assoc retry-wal :follower-b-digest "diverged"))))
    (is (= "REQ-DM-DEDUP-004/failover-and-snapshot-parity"
           (violated "idempotency_and_metrics" (assoc evict-snap :recovery-digest "diverged"))))
    (is (= "REQ-DM-DEDUP-004/failover-and-snapshot-parity"
           (violated "idempotency_and_metrics" (assoc evict-snap :recovery-active-entries 99))))
    (is (= "REQ-DM-DEDUP-004/failover-and-snapshot-parity"
           (violated "idempotency_and_metrics" (assoc evict-snap :recovery-watermark-count 99))))
    (is (= "REQ-DM-DEDUP-004/failover-and-snapshot-parity"
           (violated "idempotency_and_metrics" (assoc evict-snap :snapshot-version 0))))
    (is (= "REQ-DM-DEDUP-005/bounded-window-and-watermarks"
           (violated "idempotency_and_metrics" (assoc evict-snap :max-dedup-entries 2))))
    (is (= "REQ-DM-DEDUP-005/bounded-window-and-watermarks"
           (violated "idempotency_and_metrics" (assoc caps-snap :dedup-bytes 257))))
    (is (= "REQ-DM-DEDUP-005/bounded-window-and-watermarks"
           (violated "idempotency_and_metrics" (assoc caps-snap :max-dedup-clients 4))))
    (is (= "REQ-DM-DEDUP-005/bounded-window-and-watermarks"
           (violated "idempotency_and_metrics" (assoc evict-snap :window-expired-rejected false))))
    (is (= "REQ-DM-DEDUP-005/bounded-window-and-watermarks"
           (violated "idempotency_and_metrics" (assoc evict-snap :dedup-window-expired 0))))
    (is (= "REQ-DM-DEDUP-005/bounded-window-and-watermarks"
           (violated "idempotency_and_metrics" (assoc retry-wal :window-expired-rejected true))))
    (is (= "REQ-DM-OPS-002/fixed-22-series-cardinality"
           (violated "idempotency_and_metrics" (assoc metrics-wal :series-count 21))))
    (is (= "REQ-DM-OPS-002/fixed-22-series-cardinality"
           (violated "idempotency_and_metrics" (assoc metrics-wal :json-key-count 23))))
    (is (= "REQ-DM-OPS-002/fixed-22-series-cardinality"
           (violated "idempotency_and_metrics" (assoc metrics-wal :metrics-keys-match false))))
    (is (= "control/dedup-matrix-completeness"
           (violated "idempotency_and_metrics" (assoc retry-wal :snapshot-version 2))))
    (is (= "control/dedup-matrix-completeness"
           (violated "idempotency_and_metrics" (assoc retry-wal :key-count 0))))
    (is (= "control/dedup-matrix-completeness"
           (violated "idempotency_and_metrics" (assoc retry-wal :logical-bytes 999))))
    (is (= "control/dedup-matrix-completeness"
           (violated "idempotency_and_metrics" (assoc retry-wal :status "error"))))
    (is (= "control/dedup-matrix-completeness"
           (violated "idempotency_and_metrics" (assoc retry-wal :dedup-hits 1))))
    (is (= "control/dedup-matrix-completeness"
           (violated "idempotency_and_metrics"
                     (assoc metrics-wal
                            :before-retry-digest (:initial-digest metrics-wal)
                            :leader-digest (:initial-digest metrics-wal)
                            :follower-a-digest (:initial-digest metrics-wal)
                            :follower-b-digest (:initial-digest metrics-wal)
                            :recovery-digest (:initial-digest metrics-wal)))))))

(deftest protocol-v2-wire-contracts
  (let [spec (models/data (io/file models/here "models/protocol_v2_wire.edn"))
        versions ["v2" "v1-strict"]
        cases ["rich-data-and-token" "topology-snapshot" "redirect-and-domain-err"
               "prealloc-cap-reject" "nonfinite-zset-reject" "truncated-and-trailing"]
        rows (vec (for [version versions
                        case-name cases
                        :let [v2? (= version "v2")
                              status (if v2?
                                       (case case-name
                                         "rich-data-and-token" "v2-rich-roundtrip-ok"
                                         "topology-snapshot" "v2-topology-ok"
                                         "redirect-and-domain-err" "v2-redirect-domain-ok"
                                         "prealloc-cap-reject" "v2-prealloc-rejected-ok"
                                         "nonfinite-zset-reject" "v2-nonfinite-canonical-ok"
                                         "truncated-and-trailing" "v2-trunc-trailing-ok")
                                       (case case-name
                                         "rich-data-and-token" "v1-binary-roundtrip-ok"
                                         "topology-snapshot" "v1-rejected-topology"
                                         "redirect-and-domain-err" "v1-redirect-ok-domain-rejected"
                                         "prealloc-cap-reject" "v1-prealloc-rejected-ok"
                                         "nonfinite-zset-reject" "v1-rejected-zset"
                                         "truncated-and-trailing" "v1-trunc-trailing-ok"))
                              roundtrip? (boolean (or (and v2? (#{"rich-data-and-token"
                                                                  "topology-snapshot"
                                                                  "redirect-and-domain-err"} case-name))
                                                      (and (not v2?) (#{"rich-data-and-token"
                                                                        "redirect-and-domain-err"} case-name))))
                              prealloc? (= case-name "prealloc-cap-reject")
                              trunc? (= case-name "truncated-and-trailing")
                              nonfinite? (boolean (and v2? (= case-name "nonfinite-zset-reject")))]]
                    {:version version
                     :case case-name
                     :status status
                     :wire-version (if v2? 2 1)
                     :dual-version-ok true
                     :v1-rejected-v2 true
                     :roundtrip-exact roundtrip?
                     :token-roundtrip-exact (boolean (and v2? (= case-name "rich-data-and-token")))
                     :topo-query-guarded (boolean (and v2? (= case-name "topology-snapshot")))
                     :status-payload-checked (boolean (and v2? (#{"topology-snapshot"
                                                                 "redirect-and-domain-err"} case-name)))
                     :prealloc-rejected prealloc?
                     :u32-max-count-rejected (boolean (and v2? prealloc?))
                     :trunc-trailing-rejected trunc?
                     :nonfinite-rejected nonfinite?
                     :neg-zero-normalized nonfinite?}))
        find-row (fn [version case-name]
                   (first (filter #(and (= (:version %) version) (= (:case %) case-name)) rows)))
        v2-rich (find-row "v2" "rich-data-and-token")
        v1-rich (find-row "v1-strict" "rich-data-and-token")
        v2-topo (find-row "v2" "topology-snapshot")
        v1-topo (find-row "v1-strict" "topology-snapshot")
        v2-redir (find-row "v2" "redirect-and-domain-err")
        v1-redir (find-row "v1-strict" "redirect-and-domain-err")
        v2-prealloc (find-row "v2" "prealloc-cap-reject")
        v1-prealloc (find-row "v1-strict" "prealloc-cap-reject")
        v2-nonfin (find-row "v2" "nonfinite-zset-reject")
        v1-nonfin (find-row "v1-strict" "nonfinite-zset-reject")
        v2-trunc (find-row "v2" "truncated-and-trailing")
        v1-trunc (find-row "v1-strict" "truncated-and-trailing")]
    (is (= 12 (count rows)))
    (is (<= 14 (count models/models)))
    (is (= :allow (:result (relation/check spec rows))))
    (is (= "REQ-P2-WIRE-001/dual-version-coexistence"
           (violated "protocol_v2_wire" (assoc v2-rich :dual-version-ok false))))
    (is (= "REQ-P2-WIRE-001/dual-version-coexistence"
           (violated "protocol_v2_wire" (assoc v1-rich :v1-rejected-v2 false))))
    (is (= "REQ-P2-WIRE-001/dual-version-coexistence"
           (violated "protocol_v2_wire" (assoc v2-rich :wire-version 1))))
    (is (= "REQ-P2-WIRE-001/dual-version-coexistence"
           (violated "protocol_v2_wire" (assoc v1-rich :wire-version 2))))
    (is (= "REQ-P2-WIRE-002/lossless-data-and-token-roundtrip"
           (violated "protocol_v2_wire" (assoc v2-rich :roundtrip-exact false))))
    (is (= "REQ-P2-WIRE-002/lossless-data-and-token-roundtrip"
           (violated "protocol_v2_wire" (assoc v2-rich :token-roundtrip-exact false))))
    (is (= "REQ-P2-WIRE-002/lossless-data-and-token-roundtrip"
           (violated "protocol_v2_wire" (assoc v1-rich :roundtrip-exact false))))
    (is (= "REQ-P2-WIRE-002/lossless-data-and-token-roundtrip"
           (violated "protocol_v2_wire" (assoc v1-rich :token-roundtrip-exact true))))
    (is (= "REQ-P2-WIRE-003/topology-and-domain-error-framing"
           (violated "protocol_v2_wire" (assoc v2-topo :roundtrip-exact false))))
    (is (= "REQ-P2-WIRE-003/topology-and-domain-error-framing"
           (violated "protocol_v2_wire" (assoc v2-topo :topo-query-guarded false))))
    (is (= "REQ-P2-WIRE-003/topology-and-domain-error-framing"
           (violated "protocol_v2_wire" (assoc v2-topo :status-payload-checked false))))
    (is (= "REQ-P2-WIRE-003/topology-and-domain-error-framing"
           (violated "protocol_v2_wire" (assoc v2-redir :roundtrip-exact false))))
    (is (= "REQ-P2-WIRE-003/topology-and-domain-error-framing"
           (violated "protocol_v2_wire" (assoc v2-redir :status-payload-checked false))))
    (is (= "REQ-P2-WIRE-003/topology-and-domain-error-framing"
           (violated "protocol_v2_wire" (assoc v1-topo :roundtrip-exact true))))
    (is (= "REQ-P2-WIRE-003/topology-and-domain-error-framing"
           (violated "protocol_v2_wire" (assoc v1-redir :roundtrip-exact false))))
    (is (= "REQ-P2-WIRE-004/prealloc-bounds-fail-closed"
           (violated "protocol_v2_wire" (assoc v2-prealloc :prealloc-rejected false))))
    (is (= "REQ-P2-WIRE-004/prealloc-bounds-fail-closed"
           (violated "protocol_v2_wire" (assoc v2-prealloc :u32-max-count-rejected false))))
    (is (= "REQ-P2-WIRE-004/prealloc-bounds-fail-closed"
           (violated "protocol_v2_wire" (assoc v1-prealloc :prealloc-rejected false))))
    (is (= "REQ-P2-WIRE-004/prealloc-bounds-fail-closed"
           (violated "protocol_v2_wire" (assoc v1-prealloc :u32-max-count-rejected true))))
    (is (= "REQ-P2-WIRE-004/prealloc-bounds-fail-closed"
           (violated "protocol_v2_wire" (assoc v2-trunc :trunc-trailing-rejected false))))
    (is (= "REQ-P2-WIRE-004/prealloc-bounds-fail-closed"
           (violated "protocol_v2_wire" (assoc v1-trunc :trunc-trailing-rejected false))))
    (is (= "REQ-P2-WIRE-005/nonfinite-float-canonical"
           (violated "protocol_v2_wire" (assoc v2-nonfin :nonfinite-rejected false))))
    (is (= "REQ-P2-WIRE-005/nonfinite-float-canonical"
           (violated "protocol_v2_wire" (assoc v2-nonfin :neg-zero-normalized false))))
    (is (= "REQ-P2-WIRE-005/nonfinite-float-canonical"
           (violated "protocol_v2_wire" (assoc v1-nonfin :nonfinite-rejected true))))
    (is (= "control/wire-matrix-completeness"
           (violated "protocol_v2_wire" (assoc v2-rich :status "wrong-status"))))
    (is (= "control/wire-matrix-completeness"
           (violated "protocol_v2_wire" (assoc v2-topo :token-roundtrip-exact true))))
    (is (= "control/wire-matrix-completeness"
           (violated "protocol_v2_wire" (assoc v2-rich :topo-query-guarded true))))
    (is (= "control/wire-matrix-completeness"
           (violated "protocol_v2_wire" (assoc v2-rich :status-payload-checked true))))
    (is (= "control/wire-matrix-completeness"
           (violated "protocol_v2_wire" (assoc v2-rich :prealloc-rejected true))))
    (is (= "control/wire-matrix-completeness"
           (violated "protocol_v2_wire" (assoc v2-rich :trunc-trailing-rejected true))))
    (is (= "control/wire-matrix-completeness"
           (violated "protocol_v2_wire" (assoc v2-rich :nonfinite-rejected true))))
    (is (= "control/wire-matrix-completeness"
           (violated "protocol_v2_wire" (assoc v2-prealloc :roundtrip-exact true))))
    (is (= "control/wire-matrix-completeness"
           (violated "protocol_v2_wire" (assoc v1-nonfin :status "error"))))))

(deftest protocol-v2-ingress-contracts
  (let [spec (models/data (io/file models/here "models/protocol_v2_ingress.edn"))
        ingresses ["local-adapter" "placement-multi-group"]
        scenarios ["v1-v2-mux" "wrong-shard-first" "not-owner-or-leader-redirect"
                   "ttl-barrier-and-dedup" "topology-pending-isolation" "fixed-metrics-series"]
        rows (vec (for [ingress ingresses
                        scenario scenarios
                        :let [place? (= ingress "placement-multi-group")
                              mux? (= scenario "v1-v2-mux")
                              wrong? (= scenario "wrong-shard-first")
                              redir? (= scenario "not-owner-or-leader-redirect")
                              ttl? (= scenario "ttl-barrier-and-dedup")
                              topo? (= scenario "topology-pending-isolation")
                              status (if place?
                                       (case scenario
                                         "v1-v2-mux" "placement-v1-v2-mux-ok"
                                         "wrong-shard-first" "placement-wrong-shard-first-ok"
                                         "not-owner-or-leader-redirect" "placement-voter-and-leader-redirect-ok"
                                         "ttl-barrier-and-dedup" "placement-ttl-barrier-and-dedup-ok"
                                         "topology-pending-isolation" "placement-topology-pending-isolated-ok"
                                         "fixed-metrics-series" "placement-fixed-metrics-24-ok")
                                       (case scenario
                                         "v1-v2-mux" "local-v1-v2-mux-ok"
                                         "wrong-shard-first" "local-wrong-shard-first-ok"
                                         "not-owner-or-leader-redirect" "local-not-voter-redirect-ok"
                                         "ttl-barrier-and-dedup" "local-ttl-and-dedup-ok"
                                         "topology-pending-isolation" "local-topology-pending-isolated-ok"
                                         "fixed-metrics-series" "local-fixed-metrics-24-ok"))]]
                    {:ingress ingress
                     :scenario scenario
                     :status status
                     :v1-ok mux?
                     :v2-ok mux?
                     :v1-strict-rejected-v2 mux?
                     :wrong-shard-rejected wrong?
                     :state-unmutated (boolean (or wrong? redir?))
                     :catalog-counters-unmutated wrong?
                     :redirect-status-ok redir?
                     :not-voter-redirected redir?
                     :not-leader-redirected (boolean (and place? redir?))
                     :leader-hint (if redir? 1 0)
                     :endpoint-hint (if redir? "127.0.0.1:38001" "")
                     :route-epoch (if redir? 1 0)
                     :follow-redirect-ok redir?
                     :ttl-expired-absent ttl?
                     :zombie-resurrected false
                     :expire-batch-committed (boolean (and place? ttl?))
                     :dedup-hits (if ttl? 1 0)
                     :dedup-replay-exact ttl?
                     :topo-query-ok topo?
                     :topo-bad-shard-rejected topo?
                     :pending-exposed false
                     :v2-series-count 24
                     :v2-json-key-count 24
                     :v2-metrics-keys-match true}))
        find-row (fn [ingress scenario]
                   (first (filter #(and (= (:ingress %) ingress) (= (:scenario %) scenario)) rows)))
        local-mux (find-row "local-adapter" "v1-v2-mux")
        place-mux (find-row "placement-multi-group" "v1-v2-mux")
        local-wrong (find-row "local-adapter" "wrong-shard-first")
        place-wrong (find-row "placement-multi-group" "wrong-shard-first")
        local-redir (find-row "local-adapter" "not-owner-or-leader-redirect")
        place-redir (find-row "placement-multi-group" "not-owner-or-leader-redirect")
        local-ttl (find-row "local-adapter" "ttl-barrier-and-dedup")
        place-ttl (find-row "placement-multi-group" "ttl-barrier-and-dedup")
        local-topo (find-row "local-adapter" "topology-pending-isolation")
        place-topo (find-row "placement-multi-group" "topology-pending-isolation")
        local-metrics (find-row "local-adapter" "fixed-metrics-series")
        place-metrics (find-row "placement-multi-group" "fixed-metrics-series")]
    (is (= 12 (count rows)))
    (is (= 16 (count models/models)))
    (is (= :allow (:result (relation/check spec rows))))
    (is (= "REQ-P2-WIRE-001/v1-v2-stream-multiplexing"
           (violated "protocol_v2_ingress" (assoc local-mux :v1-ok false))))
    (is (= "REQ-P2-WIRE-001/v1-v2-stream-multiplexing"
           (violated "protocol_v2_ingress" (assoc place-mux :v2-ok false))))
    (is (= "REQ-P2-WIRE-001/v1-v2-stream-multiplexing"
           (violated "protocol_v2_ingress" (assoc local-mux :v1-strict-rejected-v2 false))))
    (is (= "REQ-P2-INGRESS-001/wrong-shard-before-routing"
           (violated "protocol_v2_ingress" (assoc local-wrong :wrong-shard-rejected false))))
    (is (= "REQ-P2-INGRESS-001/wrong-shard-before-routing"
           (violated "protocol_v2_ingress" (assoc place-wrong :state-unmutated false))))
    (is (= "REQ-P2-INGRESS-001/wrong-shard-before-routing"
           (violated "protocol_v2_ingress" (assoc place-wrong :catalog-counters-unmutated false))))
    (is (= "REQ-P2-INGRESS-001/wrong-shard-before-routing"
           (violated "protocol_v2_ingress" (assoc local-wrong :redirect-status-ok true))))
    (is (= "REQ-P2-INGRESS-003/redirect-and-leader-hints"
           (violated "protocol_v2_ingress" (assoc local-redir :redirect-status-ok false))))
    (is (= "REQ-P2-INGRESS-003/redirect-and-leader-hints"
           (violated "protocol_v2_ingress" (assoc place-redir :not-voter-redirected false))))
    (is (= "REQ-P2-INGRESS-003/redirect-and-leader-hints"
           (violated "protocol_v2_ingress" (assoc place-redir :not-leader-redirected false))))
    (is (= "REQ-P2-INGRESS-003/redirect-and-leader-hints"
           (violated "protocol_v2_ingress" (assoc local-redir :not-leader-redirected true))))
    (is (= "REQ-P2-INGRESS-003/redirect-and-leader-hints"
           (violated "protocol_v2_ingress" (assoc place-redir :state-unmutated false))))
    (is (= "REQ-P2-INGRESS-003/redirect-and-leader-hints"
           (violated "protocol_v2_ingress" (assoc place-redir :leader-hint 0))))
    (is (= "REQ-P2-INGRESS-003/redirect-and-leader-hints"
           (violated "protocol_v2_ingress" (assoc place-redir :endpoint-hint ""))))
    (is (= "REQ-P2-INGRESS-003/redirect-and-leader-hints"
           (violated "protocol_v2_ingress" (assoc local-redir :route-epoch 0))))
    (is (= "REQ-P2-INGRESS-003/redirect-and-leader-hints"
           (violated "protocol_v2_ingress" (assoc place-redir :follow-redirect-ok false))))
    (is (= "REQ-P2-BASE-001/ttl-barrier-and-dedup"
           (violated "protocol_v2_ingress" (assoc local-ttl :zombie-resurrected true))))
    (is (= "REQ-P2-BASE-001/ttl-barrier-and-dedup"
           (violated "protocol_v2_ingress" (assoc place-mux :zombie-resurrected true))))
    (is (= "REQ-P2-BASE-001/ttl-barrier-and-dedup"
           (violated "protocol_v2_ingress" (assoc place-ttl :ttl-expired-absent false))))
    (is (= "REQ-P2-BASE-001/ttl-barrier-and-dedup"
           (violated "protocol_v2_ingress" (assoc place-ttl :dedup-hits 0))))
    (is (= "REQ-P2-BASE-001/ttl-barrier-and-dedup"
           (violated "protocol_v2_ingress" (assoc local-ttl :dedup-replay-exact false))))
    (is (= "REQ-P2-BASE-001/ttl-barrier-and-dedup"
           (violated "protocol_v2_ingress" (assoc place-ttl :expire-batch-committed false))))
    (is (= "REQ-P2-BASE-001/ttl-barrier-and-dedup"
           (violated "protocol_v2_ingress" (assoc local-ttl :expire-batch-committed true))))
    (is (= "REQ-P2-INGRESS-004/topology-pending-isolation"
           (violated "protocol_v2_ingress" (assoc place-topo :pending-exposed true))))
    (is (= "REQ-P2-INGRESS-004/topology-pending-isolation"
           (violated "protocol_v2_ingress" (assoc local-mux :pending-exposed true))))
    (is (= "REQ-P2-INGRESS-004/topology-pending-isolation"
           (violated "protocol_v2_ingress" (assoc local-topo :topo-query-ok false))))
    (is (= "REQ-P2-INGRESS-004/topology-pending-isolation"
           (violated "protocol_v2_ingress" (assoc place-topo :topo-bad-shard-rejected false))))
    (is (= "REQ-P2-OPS-002/fixed-v2-metrics-cardinality"
           (violated "protocol_v2_ingress" (assoc local-metrics :v2-series-count 23))))
    (is (= "REQ-P2-OPS-002/fixed-v2-metrics-cardinality"
           (violated "protocol_v2_ingress" (assoc place-metrics :v2-json-key-count 25))))
    (is (= "REQ-P2-OPS-002/fixed-v2-metrics-cardinality"
           (violated "protocol_v2_ingress" (assoc place-metrics :v2-metrics-keys-match false))))
    (is (= "control/ingress-matrix-completeness"
           (violated "protocol_v2_ingress" (assoc local-mux :status "wrong-status"))))
    (is (= "control/ingress-matrix-completeness"
           (violated "protocol_v2_ingress" (assoc place-metrics :status "wrong-status"))))
    (is (= "control/ingress-matrix-completeness"
           (violated "protocol_v2_ingress" (assoc local-wrong :v1-ok true))))
    (is (= "control/ingress-matrix-completeness"
           (violated "protocol_v2_ingress" (assoc local-mux :wrong-shard-rejected true))))
    (is (= "control/ingress-matrix-completeness"
           (violated "protocol_v2_ingress" (assoc local-mux :state-unmutated true))))
    (is (= "control/ingress-matrix-completeness"
           (violated "protocol_v2_ingress" (assoc local-mux :redirect-status-ok true))))
    (is (= "control/ingress-matrix-completeness"
           (violated "protocol_v2_ingress" (assoc local-mux :dedup-hits 1))))
    (is (= "control/ingress-matrix-completeness"
           (violated "protocol_v2_ingress" (assoc local-mux :topo-query-ok true))))))

(deftest client-sdk-contracts
  (let [spec (models/data (io/file models/here "models/client_sdk.edn"))
        transports ["sim-transport" "tcp-loopback"]
        scenarios ["pipelined-cancel-safety"
                   "monotonic-route-convergence"
                   "default-dedup-retry-once"
                   "untokenized-ambiguous-fail-closed"
                   "domain-error-fast-fail"
                   "dst-purity-and-fixed-metrics"]
        rows (vec (for [transport transports
                        scenario scenarios
                        :let [sim? (= transport "sim-transport")
                              pipe? (= scenario "pipelined-cancel-safety")
                              route? (= scenario "monotonic-route-convergence")
                              dedup? (= scenario "default-dedup-retry-once")
                              ambig? (= scenario "untokenized-ambiguous-fail-closed")
                              domerr? (= scenario "domain-error-fast-fail")
                              dst? (= scenario "dst-purity-and-fixed-metrics")
                              status (if sim?
                                       (case scenario
                                         "pipelined-cancel-safety" "sim-pipelined-cancel-ok"
                                         "monotonic-route-convergence" "sim-monotonic-route-ok"
                                         "default-dedup-retry-once" "sim-dedup-retry-once-ok"
                                         "untokenized-ambiguous-fail-closed" "sim-ambiguous-fail-closed-ok"
                                         "domain-error-fast-fail" "sim-domain-fast-fail-ok"
                                         "dst-purity-and-fixed-metrics" "sim-dst-purity-metrics-ok")
                                       (case scenario
                                         "pipelined-cancel-safety" "tcp-pipelined-cancel-ok"
                                         "monotonic-route-convergence" "tcp-monotonic-route-ok"
                                         "default-dedup-retry-once" "tcp-dedup-retry-once-ok"
                                         "untokenized-ambiguous-fail-closed" "tcp-ambiguous-fail-closed-ok"
                                         "domain-error-fast-fail" "tcp-domain-fast-fail-ok"
                                         "dst-purity-and-fixed-metrics" "tcp-purity-metrics-ok"))
                              retries-transport (cond
                                                  dedup? 2
                                                  ambig? 2
                                                  (and dst? sim?) 10
                                                  :else 0)
                              retries-total (cond
                                              route? 2
                                              dedup? 2
                                              ambig? 2
                                              (and dst? sim?) 10
                                              :else 0)
                              tokens-minted (cond
                                              dedup? 2
                                              domerr? 1
                                              dst? 12
                                              :else 0)]]
                    {:transport transport
                     :scenario scenario
                     :status status
                     :in-flight-at-rest 0
                     :pipelined-concurrent-ok pipe?
                     :cancelled-mid-flight pipe?
                     :sibling-after-cancel-ok pipe?
                     :no-reconnect-on-cancel pipe?
                     :coalesced-topology-ok route?
                     :topology-refreshes (if route? 1 0)
                     :nonvoter-redirect-converged route?
                     :follower-redirect-converged route?
                     :redirects-received (if route? 2 0)
                     :epoch-regressed false
                     :stale-redirect-rejected route?
                     :token-reused-identical dedup?
                     :dedup-hits (if dedup? 2 0)
                     :double-applied false
                     :ambiguous-fail-closed ambig?
                     :ambiguous-retries 0
                     :safe-read-write-retried ambig?
                     :wrong-type-fast-fail domerr?
                     :wrong-shard-fast-fail domerr?
                     :domain-errors-received (if domerr? 1 0)
                     :retries-transport retries-transport
                     :retries-total retries-total
                     :tokens-minted tokens-minted
                     :purity-audit-ok dst?
                     :dst-replay-parity (boolean (and dst? sim?))
                     :churn-verified dst?
                     :metrics-series-count 17
                     :metrics-json-key-count 17
                     :metrics-keys-match true}))
        find-row (fn [transport scenario]
                   (first (filter #(and (= (:transport %) transport) (= (:scenario %) scenario)) rows)))
        sim-pipe (find-row "sim-transport" "pipelined-cancel-safety")
        tcp-pipe (find-row "tcp-loopback" "pipelined-cancel-safety")
        sim-route (find-row "sim-transport" "monotonic-route-convergence")
        tcp-route (find-row "tcp-loopback" "monotonic-route-convergence")
        sim-dedup (find-row "sim-transport" "default-dedup-retry-once")
        tcp-dedup (find-row "tcp-loopback" "default-dedup-retry-once")
        sim-ambig (find-row "sim-transport" "untokenized-ambiguous-fail-closed")
        tcp-ambig (find-row "tcp-loopback" "untokenized-ambiguous-fail-closed")
        sim-dom (find-row "sim-transport" "domain-error-fast-fail")
        tcp-dom (find-row "tcp-loopback" "domain-error-fast-fail")
        sim-dst (find-row "sim-transport" "dst-purity-and-fixed-metrics")
        tcp-dst (find-row "tcp-loopback" "dst-purity-and-fixed-metrics")]
    (is (= 12 (count rows)))
    (is (= 16 (count models/models)))
    (is (= :allow (:result (relation/check spec rows))))
    (is (= "REQ-P2-SDK-003/pipelined-cancel-safety"
           (violated "client_sdk" (assoc sim-pipe :in-flight-at-rest 1))))
    (is (= "REQ-P2-SDK-003/pipelined-cancel-safety"
           (violated "client_sdk" (assoc tcp-route :in-flight-at-rest 1))))
    (is (= "REQ-P2-SDK-003/pipelined-cancel-safety"
           (violated "client_sdk" (assoc sim-pipe :pipelined-concurrent-ok false))))
    (is (= "REQ-P2-SDK-003/pipelined-cancel-safety"
           (violated "client_sdk" (assoc tcp-pipe :cancelled-mid-flight false))))
    (is (= "REQ-P2-SDK-003/pipelined-cancel-safety"
           (violated "client_sdk" (assoc tcp-pipe :sibling-after-cancel-ok false))))
    (is (= "REQ-P2-SDK-003/pipelined-cancel-safety"
           (violated "client_sdk" (assoc sim-pipe :no-reconnect-on-cancel false))))
    (is (= "REQ-P2-SDK-003/pipelined-cancel-safety"
           (violated "client_sdk" (assoc tcp-pipe :retries-transport 1))))
    (is (= "REQ-P2-SDK-002/monotonic-route-convergence"
           (violated "client_sdk" (assoc sim-route :epoch-regressed true))))
    (is (= "REQ-P2-SDK-002/monotonic-route-convergence"
           (violated "client_sdk" (assoc tcp-pipe :epoch-regressed true))))
    (is (= "REQ-P2-SDK-002/monotonic-route-convergence"
           (violated "client_sdk" (assoc sim-route :coalesced-topology-ok false))))
    (is (= "REQ-P2-SDK-002/monotonic-route-convergence"
           (violated "client_sdk" (assoc tcp-route :topology-refreshes 3))))
    (is (= "REQ-P2-SDK-002/monotonic-route-convergence"
           (violated "client_sdk" (assoc sim-route :nonvoter-redirect-converged false))))
    (is (= "REQ-P2-SDK-002/monotonic-route-convergence"
           (violated "client_sdk" (assoc tcp-route :follower-redirect-converged false))))
    (is (= "REQ-P2-SDK-002/monotonic-route-convergence"
           (violated "client_sdk" (assoc sim-route :redirects-received 1))))
    (is (= "REQ-P2-SDK-002/monotonic-route-convergence"
           (violated "client_sdk" (assoc tcp-route :stale-redirect-rejected false))))
    (is (= "REQ-P2-SDK-001/default-dedup-retry-once"
           (violated "client_sdk" (assoc sim-dedup :double-applied true))))
    (is (= "REQ-P2-SDK-001/default-dedup-retry-once"
           (violated "client_sdk" (assoc tcp-ambig :double-applied true))))
    (is (= "REQ-P2-SDK-001/default-dedup-retry-once"
           (violated "client_sdk" (assoc tcp-dedup :token-reused-identical false))))
    (is (= "REQ-P2-SDK-001/default-dedup-retry-once"
           (violated "client_sdk" (assoc sim-dedup :dedup-hits 1))))
    (is (= "REQ-P2-SDK-001/default-dedup-retry-once"
           (violated "client_sdk" (assoc tcp-dedup :retries-transport 1))))
    (is (= "REQ-P2-SDK-001/default-dedup-retry-once"
           (violated "client_sdk" (assoc sim-dedup :tokens-minted 1))))
    (is (= "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail"
           (violated "client_sdk" (assoc sim-ambig :ambiguous-fail-closed false))))
    (is (= "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail"
           (violated "client_sdk" (assoc tcp-ambig :ambiguous-retries 1))))
    (is (= "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail"
           (violated "client_sdk" (assoc sim-ambig :safe-read-write-retried false))))
    (is (= "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail"
           (violated "client_sdk" (assoc tcp-ambig :retries-transport 1))))
    (is (= "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail"
           (violated "client_sdk" (assoc tcp-ambig :retries-total 1))))
    (is (= "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail"
           (violated "client_sdk" (assoc sim-ambig :tokens-minted 1))))
    (is (= "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail"
           (violated "client_sdk" (assoc sim-dom :wrong-type-fast-fail false))))
    (is (= "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail"
           (violated "client_sdk" (assoc tcp-dom :wrong-shard-fast-fail false))))
    (is (= "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail"
           (violated "client_sdk" (assoc sim-dom :domain-errors-received 0))))
    (is (= "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail"
           (violated "client_sdk" (assoc tcp-dom :retries-total 1))))
    (is (= "REQ-P2-BASE-005/dst-purity-and-replay-parity"
           (violated "client_sdk" (assoc sim-dst :purity-audit-ok false))))
    (is (= "REQ-P2-BASE-005/dst-purity-and-replay-parity"
           (violated "client_sdk" (assoc tcp-dst :purity-audit-ok false))))
    (is (= "REQ-P2-BASE-005/dst-purity-and-replay-parity"
           (violated "client_sdk" (assoc sim-dst :dst-replay-parity false))))
    (is (= "REQ-P2-BASE-005/dst-purity-and-replay-parity"
           (violated "client_sdk" (assoc tcp-dst :dst-replay-parity true))))
    (is (= "REQ-P2-BASE-005/dst-purity-and-replay-parity"
           (violated "client_sdk" (assoc tcp-dst :churn-verified false))))
    (is (= "REQ-P2-BASE-005/dst-purity-and-replay-parity"
           (violated "client_sdk" (assoc sim-dst :retries-transport 0))))
    (is (= "REQ-P2-OPS-002/fixed-client-metrics-cardinality"
           (violated "client_sdk" (assoc sim-dst :metrics-series-count 16))))
    (is (= "REQ-P2-OPS-002/fixed-client-metrics-cardinality"
           (violated "client_sdk" (assoc tcp-dst :metrics-json-key-count 18))))
    (is (= "REQ-P2-OPS-002/fixed-client-metrics-cardinality"
           (violated "client_sdk" (assoc sim-pipe :metrics-keys-match false))))
    (is (= "control/client-sdk-matrix-completeness"
           (violated "client_sdk" (assoc sim-pipe :status "wrong-status"))))
    (is (= "control/client-sdk-matrix-completeness"
           (violated "client_sdk" (assoc tcp-dst :status "wrong-status"))))
    (is (= "control/client-sdk-matrix-completeness"
           (violated "client_sdk" (assoc sim-route :pipelined-concurrent-ok true))))
    (is (= "control/client-sdk-matrix-completeness"
           (violated "client_sdk" (assoc sim-pipe :coalesced-topology-ok true))))
    (is (= "control/client-sdk-matrix-completeness"
           (violated "client_sdk" (assoc sim-pipe :dedup-hits 1))))
    (is (= "control/client-sdk-matrix-completeness"
           (violated "client_sdk" (assoc sim-pipe :ambiguous-fail-closed true))))
    (is (= "control/client-sdk-matrix-completeness"
           (violated "client_sdk" (assoc sim-pipe :wrong-type-fast-fail true))))
    (is (= "control/client-sdk-matrix-completeness"
           (violated "client_sdk" (assoc sim-pipe :purity-audit-ok true))))))

