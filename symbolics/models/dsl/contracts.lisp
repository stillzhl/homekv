;;;; Shared HomeKV relation vocabulary for native Common Lisp (axiom.dsl) models.
;;;; Mirrors the former `symbolics/models/contracts.axl` so every relation compiles
;;;; to identical Canonical v1 static EDN under `symbolics/models/*.edn`.

(in-package #:axiom.dsl.user)

(defun %as-list (seq)
  (cond
    ((null seq) nil)
    ((listp seq) seq)
    (t (ax-items seq))))

(defun requirement (id predicate)
  (dict :id id :assert predicate))

(defun together (predicates)
  (let ((items (%as-list predicates)))
    (cond
      ((null items) (dsl-error "A check requires at least one predicate"))
      ((null (rest items)) (->ax (first items)))
      (t (apply #'vec :and items)))))

(defun given (condition &rest predicates)
  (vec :implies condition (together predicates)))

(defun in-scenario (scenario &rest predicates)
  (given (vec := :scenario scenario) (together predicates)))

(defun outside-scenario (scenario &rest predicates)
  (given (vec :not (vec := :scenario scenario)) (together predicates)))

(defun nonempty (field)
  (vec :not (vec := field "")))

(defun fixed-metrics (series keys match size)
  (vec :and
       (vec := series size)
       (vec := keys size)
       (vec := match +ax-true+)))

;;; The order of the status columns follows the order of the modes.
;;; One row per case, with one expected predicate per mode. A missing
;;; status fails during model construction, even without observations.
(defun status-matrix (mode modes case-field outcomes)
  (let ((mode-list (%as-list modes))
        (row-list (%as-list outcomes)))
    (apply #'vec
           (loop for mode-val in mode-list
                 for i from 0
                 collect
                 (given (vec := mode mode-val)
                        (together
                         (loop for raw-row in row-list
                               for row = (%as-list raw-row)
                               collect
                               (if (= (length row) (1+ (length mode-list)))
                                   (let ((status (nth (1+ i) row)))
                                     (given (vec := case-field (first row))
                                            (if (or (stringp status) (ax-str? status))
                                                (vec := :status status)
                                                status)))
                                   (dsl-error "Expected one status per mode" raw-row)))))))))

;;; RF=3. Comparing state digests is independent of comparing log indexes.
(defparameter replica-digests
  (vec (nonempty :leader-digest)
       (nonempty :follower-a-digest)
       (nonempty :follower-b-digest)))

(defparameter followers-agree
  (vec (vec := :follower-a-digest :leader-digest)
       (vec := :follower-b-digest :leader-digest)))

;;; The release probes split their checks between named surfaces. Each bare
;;; flag in a surface requirement means the probe must report true. Numeric
;;; bounds and negative controls have explicit predicates.
(defun on-surface (surface id &rest checks)
  (requirement id
               (given (vec := :surface surface)
                      (together
                       (mapcar (lambda (check)
                                 (if (or (and (keywordp check)
                                              (not (member check '(:ax/nil :ax/true :ax/false))))
                                         (axv:ax-kw-p check))
                                     (vec := check +ax-true+)
                                     check))
                               checks)))))

;;; These measurements describe the historical manifest. They do not
;;; establish that any solver query passed in this run.
(defparameter formal-counts
  (vec (vec := :formal-proofs 55)
       (vec := :formal-witnesses 6)
       (vec := :formal-mutants 11)
       (vec := :formal-total 72)))

(defparameter v1-boundaries
  (vec (vec := :protected-modules-present 16)
       (vec := :client-rs-present 1)
       (vec := :pinned-requirements-matched 4)))

(defparameter v1-release-checks
  (together
   (ax-concat (vec (vec := :dp-series-count 24)
                   (vec := :actor-series-count 24)
                   (vec := :vopr-base-mutations-len 6))
              formal-counts
              v1-boundaries)))

;;; Specs 0017–0020 measure the total only and count client.rs within
;;; the 16 protected architecture modules.
(defparameter repository-checks
  (vec :and
       (vec := :cargo-version-100 +ax-true+)
       (vec := :lock-package-count 330)
       (vec := :parking-lot-count 0)
       (vec := :dp-series-count 24)
       (vec := :actor-series-count 24)
       (vec := :vopr-base-mutations-len 6)
       (vec := :formal-total 72)
       (vec := :protected-modules-present 16)
       (vec := :pinned-requirements-matched 4)))

(defparameter repository-observations
  (dict :cargo-version-100 :bool
        :lock-package-count :nat
        :parking-lot-count :nat
        :dp-series-count :nat
        :actor-series-count :nat
        :vopr-base-mutations-len :nat
        :formal-total :nat
        :protected-modules-present :nat
        :pinned-requirements-matched :nat))
