;;;; Native Common Lisp relation model for HomeKV WAL corruption matrix.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(defrelation "homekv/wal-corruption-matrix"
  :domains (dict :surface #("wal-sealed" "wal-newest" "meta" "snapshot")
                 :fault #("none" "bitflip" "trunc-acked" "structural" "torn-tail"))
  :observations (dict :expected :text
                      :opened :bool
                      :truncated :bool
                      :recovered :text
                      :sibling-ok :bool)
  :invariants
  (vec
   (requirement "control/nonempty-fixture"
     (vec :and (vec :not (vec := :expected "")) (vec :not (vec := :expected "error"))))

   (requirement "REQ-M5-COR-003/truncatable-only-at-newest-wal-tail"
     (vec := :opened
          (vec :or (vec := :fault "none")
                   (vec :and (vec := :surface "wal-newest") (vec := :fault "torn-tail")))))

   (requirement "REQ-M5-WAL-005/torn-tail-truncation-recorded"
     (vec := :truncated
          (vec :and (vec := :surface "wal-newest") (vec := :fault "torn-tail"))))

   (requirement "REQ-M5-COR-002/fail-closed-no-partial-state"
     (given (vec :not :opened) (vec := :recovered "error")))

   (requirement "REQ-M5-REC-003/exact-prefix-recovery"
     (given :opened (vec := :recovered :expected)))

   (requirement "REQ-M5-COR-002/sibling-isolation"
     (vec := :sibling-ok +ax-true+))))
