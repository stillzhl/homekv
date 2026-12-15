;; A read-only assertion on a single Git tree. This evaluates evidence for
;; that tree. It does not authorize a patch, approve a spec or close a task.
(require '[axiom.model :as model] '[axiom.nomos :as nomos]
         '[clojure.java.io :as io] '[clojure.string :as str])
(def here (.getParentFile (io/file *file*)))
(load-file (str (io/file here "../models.clj")))
(require '[homekv.symbolics.models :as models])

(defn check! [ok msg] (when-not ok (throw (ex-info msg {}))))

(defn gate [[dir controller]]
  (let [read! #(models/data (io/file dir %))
        [engine sha tree] (str/split-lines (slurp (io/file dir "identity")))
        {:keys [proofs witnesses mutants requirements] :as manifest}
        (models/data (io/file here "obligations.edn"))
        checked (read! "proofs.edn")
        controls (concat witnesses mutants)
        expected (merge (zipmap proofs (repeat :proof))
                        (zipmap witnesses (repeat :witness))
                        (zipmap mutants (repeat :mutant)))
        _ (check! (and (seq proofs) (seq witnesses) (seq mutants)
                       (= (count expected) (+ (count proofs) (count controls)))
                       (= checked expected)) "Incomplete or duplicate formal evidence")
        _ (doseq [[path blob] requirements]
            (check! (= blob (get (read! "requirements.edn") path))
                    (str "Review changed requirement " path)))
        observations (models/report dir)
        _ (check! (= observations (read! "relations.edn")) "Rust evidence changed after capture")
        _ (check! (= :allow (:result observations)) "Rust observations must all pass")
        suites (vec (concat (map #(vector (str "proof/" %) "induction-or-equivalence") proofs)
                            (map #(vector (str "control/" %) "solver-control") controls)
                            (map #(vector % "rust-observations") (models/ids))))
        gates (mapv (fn [[id profile]] {:id id :kind :test-suite :suite id :profile profile}) suites)
        task "homekv/safety"
        contract {:schema/version 1 :project/id "stillzhl/homekv"
                  :specs [{:id "0007" :state :accepted :approval "stillzhl/homekv/pull/100"
                           :revision (model/digest requirements)}]
                  :tasks [{:id task :spec "0007" :depends-on #{} :scope #{"symbolics/"}
                           :obligations (set (map :id gates))}]
                  :obligations gates}
        recipe (model/digest [controller engine manifest])
        policy {:schema/version 1 :accepted-states #{:accepted} :producers #{"homekv-check"}
                :recipe-digest recipe :max-age-seconds 3600}
        candidate {:repository (:project/id contract) :base sha :head sha :tested-commit sha
                   :tested-tree tree :contract-digest (model/digest contract)
                   :policy-digest (model/digest policy) :recipe-digest recipe}
        now (quot (System/currentTimeMillis) 1000)
        event (fn [{:keys [id suite profile]}]
                {:id (str "evidence/" id) :type :evidence
                 :payload {:candidate candidate :obligation id :producer "homekv-check"
                           :suite suite :profile profile :recipe-digest recipe
                           :observed-at now :attempt 1 :result :pass}})
        input {:schema/version 1 :contract contract :candidate candidate :policy policy
               :task task :events (mapv event gates) :now now :changes {:complete? true :files []}}
        decision (nomos/evaluate input)]
    (spit (io/file dir "scenario.edn") (model/edn-str input))
    (spit (io/file dir "decision.edn") (model/edn-str decision))
    (println (model/edn-str {:commit sha :tree tree :controller controller :axiom engine
                             :theorems (count proofs) :controls (count controls)
                             :observations (reduce + (map :observed (:checks observations)))
                             :decision (:result decision)}))
    (check! (= :allow (:result decision)) "Nomos did not allow the candidate")))

(gate *command-line-args*)
