(require 'clojure.test '[axiom.model :as model] '[clojure.java.io :as io])
(def here (.getParentFile (io/file *file*)))
(load-file (str (io/file here "models.clj")))
(require '[homekv.symbolics.models :as models])

(defn run [[dir]]
  (if (= dir "test")
    (do (load-file (str (io/file here "tests/relation_test.clj")))
        (let [counts (clojure.test/run-tests 'homekv.symbolics.tests)]
          (if (zero? (+ (:fail counts) (:error counts))) 0 2)))
    (let [{:keys [result] :as report} (models/report dir)]
      (println (model/edn-str report))
      ({:allow 0 :deny 2 :defer 3} result))))

(System/exit (try (run *command-line-args*)
                  (catch Exception e
                    (binding [*out* *err*] (println (.getMessage e)))
                    4)))
