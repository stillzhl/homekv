;;;; Spec 0008, REQ-DM-CAS-001/002/004. One unexpired Bytes key.
;;;; "Alice" and "Bob" are the entire value domain for this projection.
;;;; create = SET Alice NX, replace = SET Bob XX, remove = DEL if value == Alice.
;;;; Native Common Lisp (`axiom.dsl.user`) contract emitted to static Canonical v1
;;;; `symbolics/systems/conditional-key.edn` via `symbolics/emit`.

(in-package #:axiom.dsl.user)

(labels ((creates-alice () (responds "create" "applied" "Alice"))
         (replaces-with-bob () (responds "replace" "applied" "Bob"))
         (removes-alice () (responds "remove" "applied" "absent"))
         (reads (value) (responds "read" value))
         (stale-delete (reply last-read)
           (vec #("create" "applied")
                #("replace" "applied")
                (vec "remove" reply)
                (vec "read" last-read))))
  (let ((conditional-key
          (defsystem
            :states #("absent" "Alice" "Bob")
            :initial "absent"
            :inputs #("create" "replace" "remove" "read")
            :outputs #("applied" "rejected" "missing" "Alice" "Bob")

            :requirements
            (vec (must-run "create-once"
                   #(#("create" "applied") #("create" "rejected") #("read" "Alice"))
                   :end "Alice")
                 (must-run "replacement-survives-stale-delete"
                   (stale-delete "rejected" "Bob")
                   :end "Bob")
                 (must-not-run "stale-delete-loses-replacement"
                   (stale-delete "applied" "missing"))
                 (must-run "delete-and-recreate"
                   #(#("create" "applied") #("remove" "applied") #("read" "missing")
                     #("create" "applied") #("read" "Alice"))
                   :end "Alice"))

            :behavior
            (vec (on-state "absent"
                   (creates-alice)
                   (rejects "replace")
                   (rejects "remove")
                   (reads "missing"))
                 (on-state "Alice"
                   (rejects "create")
                   (replaces-with-bob)
                   (removes-alice)
                   (reads "Alice"))
                 (on-state "Bob"
                   (rejects "create")
                   (replaces-with-bob)
                   (rejects "remove")
                   (reads "Bob"))))))
    (system-gate "homekv/conditional-key" conditional-key)))
