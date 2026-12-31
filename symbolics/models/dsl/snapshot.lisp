;;;; Spec 0007 §6. Prior durable point (2,5), live point (2,6).
;;;; State labels are complete StateMachineView values including membership.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/install-and-reopen"
  :domains (dict :term #(1 2 3)
                 :index #(5 6 7)
                 :same-value #(:ax/false :ax/true)
                 :matching-meta #(:ax/false :ax/true)
                 :fits #(:ax/false :ax/true))
  :observations (dict :live :text
                      :previous :text
                      :proposed :text
                      :after :text
                      :reopened :text
                      :installed :bool
                      :pointer-unchanged :bool)
  :invariants
  (vec
   (requirement "REQ-M5-SNAP-006/limit"
     (given :installed :fits))

   (requirement "REQ-M5-SNAP-003/meta"
     (given :installed :matching-meta))

   (requirement "REQ-M5-SNAP-003/monotonic"
     (given :installed
       (vec :<= 2 :term)
       (vec :<= 6 :index)))

   (requirement "REQ-M3-SM-003/same-position"
     (given (vec :and :installed (vec := :index 6)) (vec := :proposed :live)))

   (requirement "REQ-M5-SNAP-003/reject"
     (given (vec :not :installed)
       (vec := :live :after)
       (vec := :previous :reopened)
       :pointer-unchanged))

   (requirement "REQ-DUR-003/installed-reopen"
     (given :installed
       (vec := :after :proposed)
       (vec := :reopened :proposed)))

   (requirement "control/valid-install-and-retry"
     (given (vec :and
                 :matching-meta
                 :fits
                 (vec :<= 2 :term)
                 (vec :or (vec :< 6 :index)
                          (vec :and (vec := 6 :index) (vec := 2 :term) :same-value)))
       :installed))))
