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
