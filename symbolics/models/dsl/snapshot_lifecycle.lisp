;;;; Native Common Lisp relation model for HomeKV snapshot crash lifecycle.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/snapshot-crash-lifecycle"
  :domains (dict :op #("build" "install")
                 :fault #("none" "stage-write" "before-rename" "staged-corrupt" "after-rename"))
  :observations (dict :prior :text
                      :before-live :text
                      :target :text
                      :accepted :bool
                      :live-snap :text
                      :live-applied :text
                      :reopened-snap :text
                      :reopened-applied :text)
  :invariants
  (vec
   (requirement "control/distinct-states"
     (vec :and
          (vec :not (vec := :prior :target))
          (nonempty :prior)
          (vec :not (vec := :prior "none"))
          (vec :not (vec := :target "none"))
          (given (vec := :op "build") (vec := :before-live :target))
          (given (vec := :op "install") (vec := :before-live :prior))))

   (requirement "REQ-M5-SNAP-001/crash-outcome"
     (vec := :accepted (vec := :fault "none")))

   (requirement "REQ-M5-SNAP-001/complete-advance"
     (given :accepted
       (vec := :live-snap :target)
       (vec := :live-applied :target)
       (vec := :reopened-snap :target)
       (vec := :reopened-applied :target)))

   (requirement "REQ-M5-SNAP-001/no-pointer-advance-on-error"
     (given (vec :not :accepted)
       (vec := :live-snap :prior)
       (vec := :live-applied :before-live)))

   (requirement "REQ-M5-SNAP-001/pre-rename-preserves-prior"
     (given (vec :member (set-of "stage-write" "before-rename" "staged-corrupt") :fault)
       (vec := :reopened-snap :prior)
       (vec := :reopened-applied :prior)))

   (requirement "REQ-M5-SNAP-001/no-torn-state-after-rename"
     (given (vec := :fault "after-rename")
       (vec := :reopened-snap :reopened-applied)
       (vec := :reopened-snap :target)))))
