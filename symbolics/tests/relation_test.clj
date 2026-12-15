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
                [:implies true] [:= :enabled 1] [:majority :ordinal :members]
                [:or true [:eval "anything"]] [:< true false]]]
    (is (invalid? (assoc-in sample [:invariants 0 :assert] expr) [])))
  (doseq [domains [{:ordinal []} {:ordinal [1 1]} {:ordinal [1 true]}
                   {:ordinal (vec (range 4097)) :enabled [false true]}
                   {:ordinal [1] :enabled [true] :receipt [1]}]]
    (is (invalid? (assoc sample :domains domains) [])))
  (doseq [rows [[(first cases) (first cases)]
                [(assoc (first cases) :ordinal 3)]
                [(assoc (first cases) :issued "true")]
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

