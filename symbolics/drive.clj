;; HomeKV policy and observations stay here. Axiom owns the dependency
;; rules, process supervision, patch admission and candidate-bound decision.
(require '[axiom.contract :as contract]
         '[axiom.execute :as execute]
         '[axiom.model :as model]
         '[axiom.nomos :as nomos]
         '[axiom.supervisor :as supervisor]
         '[clojure.java.io :as io]
         '[clojure.java.shell :refer [sh]]
         '[clojure.string :as str])
(import '[java.nio.file Files])
(load-file (str (io/file (.getParentFile (io/file *file*)) "models.clj")))
(require '[homekv.symbolics.models :as models])

(defn ensure! [ok message]
  (when-not ok (throw (ex-info message {}))))

(defn git [root & args]
  (let [{:keys [exit out err]} (apply sh "git" "-C" root args)]
    (ensure! (zero? exit) (str "git " (first args) " failed: " err))
    out))

(defn file-hash [path]
  (model/sha256-bytes (Files/readAllBytes (.toPath (io/file path)))))

(defn changes [root base head allowed]
  ;; No renames, mode changes, symlinks, deletions or partial diffs.
  (let [raw (git root "diff" "--raw" "--no-renames" "--no-ext-diff" "-z" base head)
        entries (partition-all 2 (str/split raw #"\u0000"))
        files (mapv (fn [[header path]]
                      (let [[_ old new kind] (re-matches #":(000000|100644) (100644) [0-9a-f]+ [0-9a-f]+ ([AM])" header)
                            add? (= kind "A")]
                        (ensure! (and kind (contains? allowed path))
                                 (str "Unsupported or out-of-scope change: " path))
                        {:kind (if add? :add :modify) :new-path path :new-mode new
                         :old-path (when-not add? path) :old-mode (when-not add? old)}))
                    entries)]
    (ensure! (= allowed (set (map :new-path files))) "Expected both implementation and regression tests")
    {:complete? true :files files}))

(defn supervise [root seed head pilot files dir clj]
  (let [paths (mapv :new-path files)
        task {:task/id (:id pilot)
              :task/class :task-class/standard
              :task/seed-dir seed
              :task/capabilities {:capability/write-file (:files pilot)}
              :task/scope {:scope/path-prefixes (:files pilot)}
              :agent/argv (into ["/bin/bash" (str root "/symbolics/propose") root head] paths)
              :task/agent-timeout-ms 30000
              :budget/max-attempts 2 ; one process step, then A1's end-of-script probe
              :task/pinned-recipe ["/bin/bash" (str root "/symbolics/verify") (str dir) clj]
              :task/recipe-timeout-seconds 1800}
        expected (execute/patch-digest
                  (mapv (fn [{:keys [kind new-path]}]
                          {:diff/path new-path :diff/op kind :diff/symlink? false
                           :diff/digest (model/sha256-bytes
                                         (git root "cat-file" "blob" (str head ":" new-path) :out-enc :bytes))})
                        (sort-by :new-path files)))
        {:supervisor/keys [exit report]} (supervisor/run-task
                                          {:task/adapter "process"
                                           :task/definition (pr-str task)})]
    (ensure! (zero? exit) (str "Supervisor failure: " report))
    ;; A blocked task also exits 0. Bind completion to exactly the proposed bytes.
    (when (= :completed (:task/status report))
      (ensure! (and (= expected (:patch/digest report))
                    (= [:proposal-admitted] (mapv :step (:proposal/steps report)))
                    (:patch/evidence-digest report) (false? (:pr/published report)))
               "Missing evidence, changed patch or unexpected publication"))
    (dissoc report :agent/argv)))

(defn dir-prefix [path]
  (when-let [idx (str/last-index-of path "/")]
    (subs path 0 (inc idx))))

(defn drive [root seed pin base head command requested clj]
  (let [path #(str root "/symbolics/" %)
        {:keys [spec tree approval tasks pilot]} (contract/read-data (slurp (path "plan.edn")))
        verify? (= command "verify")
        parent (first (filter #(= (:id %) (:parent pilot)) tasks))
        _ (ensure! (= tree (str/trim (git root "rev-parse" (str base ":" spec))))
                   "Spec 0009 changed. Review its four documents and refresh the plan.")
        _ (ensure! (and parent (not (:merged parent)) (not (:review parent))
                        (or (not verify?) (= requested (:id pilot)))) "Unknown or inactive pilot")
        ;; A merge ancestry check and a local Rust run are different obligations.
        ;; Even a passing pilot cannot discharge the parent task's merge check.
        rows (conj tasks (assoc pilot :depends-on (:depends-on parent)))
        relations (models/ids)
        gates (into (mapv (fn [id] {:id id :kind :test-suite :suite id :profile "bounded-relation"})
                          relations)
                    (map (fn [{:keys [id]}]
                      (if (= id (:id pilot))
                        {:id id :kind :test-suite :suite "snapshot-install" :profile "rust-locked"}
                        {:id id :kind :test-suite :suite "merged-into-base" :profile "git-ancestry"}))
                         rows))
        contract {:schema/version 1 :project/id "stillzhl/homekv"
                  :specs [{:id "0009" :state :accepted :approval approval
                           :revision (model/digest {:spec spec :git-tree tree})}]
                  :tasks (mapv (fn [{:keys [id depends-on]}]
                                 {:id id :spec "0009" :depends-on depends-on
                                  :scope (if (= id (:id pilot))
                                           (into #{"src/" "tests/"} (keep dir-prefix (:files pilot)))
                                           #{"src/" "tests/"})
                                  :obligations (if (= id (:id pilot)) (into #{id} relations) #{id})}) rows)
                  :obligations gates}
        recipe (model/digest [pin (mapv #(file-hash (path %))
                                       ["plan.edn" "drive.clj" "run" "propose" "verify"
                                        "check.clj" "models.clj" "relation.clj" "probe"
                                        "models/architecture.edn" "models/structure.edn" "models/requests.edn" "models/snapshot.edn" "models/snapshot_lifecycle.edn" "models/wal.edn" "models/corruption.edn" "models/recovery_ops.edn" "models/data_model.edn" "models/shard_engine.edn" "models/replicated_data.edn" "models/deterministic_ttl.edn" "models/idempotency_and_metrics.edn" "models/protocol_v2_wire.edn" "models/protocol_v2_ingress.edn" "models/client_sdk.edn"
                                        "probes/observations.rs" "probes/wal.rs" "probes/snapshot_lifecycle.rs" "probes/corruption.rs" "probes/recovery_ops.rs" "probes/data_model.rs" "probes/shard_engine.rs" "probes/replicated_data.rs" "probes/deterministic_ttl.rs" "probes/idempotency_and_metrics.rs" "probes/protocol_v2_wire.rs" "probes/protocol_v2_ingress.rs" "probes/client_sdk.rs" "probes/structure/Cargo.toml"
                                        "probes/structure/Cargo.lock" "probes/structure/src/imports.rs" "probes/structure/src/main.rs"])])
        policy {:schema/version 1 :accepted-states #{:accepted} :producers #{"homekv-local"}
                :recipe-digest recipe :max-age-seconds 3600}
        candidate {:repository (:project/id contract) :base base :head head :tested-commit head
                   :tested-tree (str/trim (git root "rev-parse" (str head "^{tree}")))
                   :contract-digest (model/digest contract) :policy-digest (model/digest policy)
                   :recipe-digest recipe}
        now #(quot (System/currentTimeMillis) 1000)
        evidence (fn [id result]
                   (let [gate (first (filter #(= id (:id %)) gates))]
                     {:id (str "local-" id) :type :evidence
                      :payload (merge (select-keys gate [:suite :profile])
                                      {:obligation id :producer "homekv-local" :attempt 1
                                       :candidate candidate :recipe-digest recipe
                                       :observed-at (now) :result result})}))
        merged (filterv :merged tasks)
        events (mapv (fn [{:keys [id merged]}]
                       (git root "merge-base" "--is-ancestor" merged base)
                       (evidence id :pass)) merged)
        scenario {:schema/version 1 :contract contract :policy policy :candidate candidate
                  :events events :task (:id pilot) :now (now) :changes {:complete? true :files []}}
        {:keys [eligible waiting]} (nomos/next-report scenario)
        ready (set (map :task eligible))
        choice (select-keys pilot [:id :parent :requirements :files])]
    (if-not verify?
      (do (println (model/edn-str
                    {:base base :axiom pin :spec-tree tree :merged (mapv :id merged)
                     :in-review (mapv #(select-keys % [:id :review]) (filter :review tasks))
                     :waiting (mapv #(select-keys % [:task :unmet-dependencies]) waiting)
                     :models relations :next (when (ready (:id pilot)) choice)}))
          (if (ready (:id pilot)) 0 3))
      (let [changes (changes root base head (:files pilot))
            pending (assoc scenario :changes changes)
            _ (ensure! (and (ready requested) (= :defer (:result (nomos/evaluate pending))))
                       "Task is blocked or already accounted for")
            dir (.toFile (Files/createTempDirectory (.toPath (doto (io/file root "target") .mkdirs))
                                                    "axiom-" (make-array java.nio.file.attribute.FileAttribute 0)))
            _ (binding [*out* *err*] (println "Local evidence:" (str dir)))
            report (supervise root seed head pilot (:files changes) dir clj)
            receipt (io/file dir "relations.edn")
            ;; Re-evaluate raw observations in the controller. The Rust side
            ;; cannot turn a successful process exit into a symbolic pass.
            checks (when (.isFile receipt)
                     (let [replayed (models/report dir)]
                       (ensure! (= replayed (models/data receipt)) "Evidence changed after replay")
                       replayed))
            symbolic (keep (fn [{:keys [model result]}]
                             (case result
                               :allow (evidence model :pass)
                               :deny (evidence model :fail)
                               :defer nil)) (:checks checks))
            rust (cond (= :completed (:task/status report)) :pass
                       (and (= :allow (:result checks))
                            (= :verification-failed (:task/blocker report))) :fail)
            latest (cond-> (into events symbolic) rust (conj (evidence requested rust)))
            input (assoc pending :now (now) :events latest)
            decision (nomos/evaluate input)
            output {:axiom pin :task choice :candidate candidate :supervisor report
                    :relations checks :decision (nomos/explain-decision decision)}]
        (spit (io/file dir "scenario.edn") (model/edn-str input))
        (spit (io/file dir "report.edn") (model/edn-str output))
        (println (model/edn-str output))
        (case (:result decision) :allow 0 :deny 2 :defer 3)))))

(System/exit
 (try (apply drive *command-line-args*)
      (catch Exception e
        (binding [*out* *err*] (println (.getMessage e) (ex-data e)))
        4)))
