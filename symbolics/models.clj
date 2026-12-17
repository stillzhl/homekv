;; Load trusted checker code beside this driver. Models and observations
;; are always data, parsed with Axiom's strict bounded EDN reader.
(ns homekv.symbolics.models
  (:require [axiom.contract :as contract] [axiom.model :as model] [clojure.java.io :as io]))
(def here (.getParentFile (io/file *file*)))
(load-file (str (io/file here "relation.clj")))
(require '[homekv.symbolics.relation :as relation])
(def models ["architecture" "structure" "requests" "snapshot" "snapshot_lifecycle" "wal" "corruption" "recovery_ops" "data_model" "shard_engine" "replicated_data" "deterministic_ttl" "idempotency_and_metrics" "protocol_v2_wire" "protocol_v2_ingress" "client_sdk"])
(defn data [file]
  (when (> (.length file) contract/max-bytes)
    (model/invalid! "Observation exceeds EDN limit" {}))
  (contract/read-data (slurp file :encoding "UTF-8")))

(defn check-all [dir]
  (mapv (fn [name]
          (let [file (str name ".edn")]
            (relation/check (data (io/file here "models" file)) (data (io/file dir file)))))
        models))

(defn ids []
  (mapv #(:id (data (io/file here "models" (str % ".edn")))) models))

(defn decide [reports]
  (let [results (set (map :result reports))]
    (cond (results :deny) :deny
          (and (= (count reports) (count models)) (= results #{:allow})) :allow
          :else :defer)))

(defn report [dir]
  (let [reports (check-all dir)]
    {:result (decide reports) :checks reports}))
