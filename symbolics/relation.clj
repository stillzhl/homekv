(ns homekv.symbolics.relation
  "Bounded, data-only predicates over observations. No policy evaluation via eval."
  (:require [axiom.contract :as contract]
            [axiom.model :as model]
            [clojure.set :as set]))

(def ^:private max-cases 4096)
(def ^:private types #{:nat :bool :text :ids :names})

(defn- require! [ok message]
  (when-not ok (model/invalid! message {})))

(defn- nat-value? [x] (and (integer? x) (<= 0 x Long/MAX_VALUE)))

(defn- value-type [v]
  (cond (nat-value? v) :nat
        (boolean? v) :bool
        (string? v) :text
        (and (set? v) (empty? v)) :empty-set
        (and (set? v) (every? nat-value? v)) :ids
        (and (set? v) (every? string? v)) :names
        :else (model/invalid! "Invalid relation value" {})))

(defn- type-compatible? [expected actual]
  (or (= expected actual)
      (and (= actual :empty-set) (contains? #{:ids :names} expected))))

(defn- set-compatible? [a b]
  (or (= a b)
      (and (= a :empty-set) (contains? #{:ids :names} b))
      (and (= b :empty-set) (contains? #{:ids :names} a))))

(defn- signature [op args]
  (case op
    (:and :or) (and (<= 2 (count args)) (every? #{:bool} args))
    :not (= args [:bool])
    :implies (= args [:bool :bool])
    := (and (= 2 (count args)) (apply set-compatible? args))
    (:< :<=) (= args [:nat :nat])
    :majority (and (= 2 (count args))
                   (every? #(contains? #{:ids :empty-set} %) args))
    :member (and (= 2 (count args))
                 (let [[coll elem] args]
                   (or (and (contains? #{:ids :empty-set} coll) (= elem :nat))
                       (and (contains? #{:names :empty-set} coll) (= elem :text)))))
    false))

(defn- predicate [op [a b :as args]]
  (case op
    :and (every? true? args)
    :or (boolean (some true? args))
    :not (not a)
    :implies (or (not a) b)
    := (= a b)
    :< (< a b)
    :<= (<= a b)
    :member (contains? a b)
    :majority (> (* 2 (count (set/intersection a b))) (count a))))

(defn- expression [columns form]
  (cond
    (keyword? form)
    (do (require! (contains? columns form) "Unknown relation column")
        [(columns form) #(get % form)])
    (vector? form)
    (let [[op & args] form
          children (mapv #(expression columns %) args)]
      (require! (signature op (mapv first children)) "Unknown predicate, arity or type mismatch")
      [:bool (fn [row] (predicate op (mapv (fn [[_ f]] (f row)) children)))])
    :else [(value-type form) (constantly form)]))

(defn- valid-id? [v] (and (string? v) (re-matches #"[A-Za-z0-9][A-Za-z0-9._/-]{0,127}" v)))

(defn- compile-model [{:keys [id domains observations invariants] :as spec}]
  (require! (and (map? spec)
                 (= (set (keys spec)) #{:schema/version :id :domains :observations :invariants})
                 (= 1 (:schema/version spec)) (valid-id? id)
                 (map? domains) (seq domains) (map? observations) (seq observations)
                 (every? keyword? (concat (keys domains) (keys observations)))
                 (not-any? #(contains? observations %) (keys domains))
                 (every? types (vals observations))
                 (vector? invariants) (seq invariants))
            "Malformed relation model")
  (doseq [xs (vals domains)]
    (require! (and (vector? xs) (seq xs) (= (count xs) (count (set xs)))
                   (apply = (map value-type xs))) "Expected distinct, homogeneous finite domain"))
  (let [expected (reduce (fn [n xs]
                           (let [m (* n (count xs))]
                             (require! (<= m max-cases) "Relation case limit exceeded")
                             m)) 1 (vals domains))
        columns (into observations (map (fn [[k vs]] [k (value-type (first vs))]) domains))
        checks (mapv (fn [{:keys [id assert] :as rule}]
                       (require! (and (map? rule) (= #{:id :assert} (set (keys rule)))
                                      (valid-id? id) (vector? assert))
                                 "Malformed invariant")
                       (let [[t f] (expression columns assert)]
                         (require! (= :bool t) "Invariant must return a Boolean")
                         [id f])) invariants)]
    (require! (= (count checks) (count (set (map first checks)))) "Duplicate invariant ID")
    {:expected expected :columns columns :checks checks
     :inputs (into {} (map (fn [[k vs]] [k (set vs)]) domains))}))

(defn check
  "Every domain tuple must occur once. A concrete violation outranks
   incomplete coverage. Invalid models or observations raise :invalid."
  [spec rows]
  (contract/check-value! spec)
  (contract/check-value! rows)
  (let [{:keys [expected inputs columns checks]} (compile-model spec)]
    (require! (and (vector? rows) (<= (count rows) expected)) "Invalid observation count")
    (doseq [row rows]
      (require! (and (map? row) (= (set (keys columns)) (set (keys row)))
                     (every? (fn [[k t]] (type-compatible? t (value-type (row k)))) columns)
                     (every? (fn [[k choices]] (contains? choices (row k))) inputs))
                "Observation outside model schema or domain"))
    (let [tuples (mapv #(select-keys % (keys inputs)) rows)
          _ (require! (= (count tuples) (count (set tuples))) "Duplicate observation tuple")
          bad (first (for [row rows [id f] checks :when (not (f row))]
                       {:rule id :witness row}))
          result (cond bad :deny (< (count rows) expected) :defer :else :allow)]
      (cond-> {:mode :bounded-observation :model (:id spec)
               :model-digest (model/digest spec) :rows-digest (model/digest rows)
               :expected expected :observed (count rows) :result result
               :rules (mapv first checks)}
        bad (assoc :counterexample bad)
        (= result :defer) (assoc :reason :incomplete-coverage)))))
