;;;; REQ-M3-DUR-002/003 and Spec 0007 §§3–4. A successful initial append
;;;; anchors each case. Observe a second append and reopen after dropping
;;;; the store. The strings are exact encoded log sequences, not counters.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/wal-append-reopen"
  :domains (dict :fault #("none" "write" "sync" "metadata")
                 :width #(1 3))
  :observations (dict :prior :text
                      :proposed :text
                      :accepted :bool
                      :failed-tail-visible :bool
                      :before :text
                      :live :text
                      :reopened :text)
  :invariants
  (vec
   (requirement "control/persisted-prefix"
     (vec :and (vec := :before :prior) (vec :not (vec := :prior :proposed))))

   (requirement "REQ-M3-DUR-002/append-outcome"
     (vec := :accepted (vec := :fault "none")))

   (requirement "REQ-M5-WAL-005/retry-after-rollback"
     (vec := :failed-tail-visible +ax-false+))

   (requirement "REQ-M5-WAL-004/complete-append"
     (given :accepted
       (vec := :live :proposed)
       (vec := :reopened :proposed)))

   (requirement "REQ-M5-WAL-005/no-unacknowledged-suffix"
     (given (vec :not :accepted)
       (vec := :live :prior)
       (vec := :reopened :prior)))))
