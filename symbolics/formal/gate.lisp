;;;; A read-only assertion on a single Git tree. This evaluates evidence for
;;;; that tree. It does not authorize a patch, approve a spec or close a task.

(defparameter *gate-here*
  (make-pathname :name nil :type nil :defaults *load-truename*))

(load (merge-pathnames #P"../engine.lisp" *gate-here*) :verbose nil :print nil)
(load (merge-pathnames #P"../models.lisp" *gate-here*) :verbose nil :print nil)

(load (merge-pathnames #P"../systems/evaluate.lisp" *gate-here*) :verbose nil :print nil)

(defun check! (ok msg)
  (unless ok
    (error "~A" msg)))

(defun split-lines (text)
  (let ((lines nil)
        (start 0)
        (n (length text)))
    (loop for i from 0 below n
          when (char= (char text i) #\Newline)
            do (let ((end (if (and (> i start) (char= (char text (1- i)) #\Return))
                              (1- i)
                              i)))
                 (push (subseq text start end) lines)
                 (setf start (1+ i))))
    (when (< start n)
      (push (subseq text start n) lines))
    (nreverse lines)))

(defun run-gate (dir controller)
  (unless (and dir controller)
    (error "Usage: gate.lisp DIR CONTROLLER"))
  (let* ((dir-path (uiop:ensure-directory-pathname dir))
         (read! (lambda (name) (hkv-models:data (merge-pathnames name dir-path))))
         (identity-lines (split-lines
                          (uiop:read-file-string (merge-pathnames #P"identity" dir-path)
                                                 :external-format :utf-8)))
         (engine (first identity-lines))
         (sha (second identity-lines))
         (tree (third identity-lines))
         (manifest (hkv-models:data (merge-pathnames #P"obligations.edn" *gate-here*)))
         (proofs (axv:ax-map-get-kw manifest "proofs"))
         (witnesses (axv:ax-map-get-kw manifest "witnesses"))
         (mutants (axv:ax-map-get-kw manifest "mutants"))
         (requirements (axv:ax-map-get-kw manifest "requirements"))
         (checked (funcall read! "proofs.edn"))
         (proof-list (coerce (axv:ax-vec-items proofs) 'list))
         (witness-list (coerce (axv:ax-vec-items witnesses) 'list))
         (mutant-list (coerce (axv:ax-vec-items mutants) 'list))
         (controls (append witness-list mutant-list))
         (expected-pairs
           (append (mapcar (lambda (p) (cons p (axv:kw "proof"))) proof-list)
                   (mapcar (lambda (w) (cons w (axv:kw "witness"))) witness-list)
                   (mapcar (lambda (m) (cons m (axv:kw "mutant"))) mutant-list)))
         (expected (axv:pairs->ax-map expected-pairs)))
    (check! (and (consp proof-list)
                 (consp witness-list)
                 (consp mutant-list)
                 (= (length proof-list) 55)
                 (= (length witness-list) 6)
                 (= (length mutant-list) 11)
                 (= (axv:ax-count expected) 72)
                 (= (axv:ax-count expected) (+ (length proof-list) (length controls)))
                 (axv:ax-equal checked expected))
            "Incomplete or duplicate formal evidence")
    (let* ((formal-report (funcall read! "formal-report.edn"))
           (expected-suites (axv:ax-set-of (axv:make-ax-str "replication")
                                           (axv:make-ax-str "admission")
                                           (axv:make-ax-str "actor_leases")))
           (seen-suites nil)
           (report-pairs nil)
           (seen-ids (make-hash-table :test #'equal)))
      (check! (and (axv:ax-map-p formal-report)
                   (axv:kw-is (axv:ax-map-get-kw formal-report "verdict") nil "allow")
                   (let ((zv (axv:ax-map-get-kw formal-report "z3-version")))
                     (and (axv:ax-str-p zv) (string= (axv:ax-str-val zv) "4.13.3"))))
              "Formal report must be allowed on pinned Z3 4.13.3")
      (let ((suites (axv:ax-map-get-kw formal-report "suites")))
        (check! (and (axv:ax-vec-p suites) (= (axv:ax-count suites) 3))
                "Formal report must contain exactly three suites")
        (loop for suite across (axv:ax-vec-items suites)
              for sid = (axv:ax-map-get-kw suite "id")
              for sver = (axv:ax-map-get-kw suite "z3-version")
              for decls = (axv:ax-map-get-kw suite "declarations")
              do (check! (and (axv:ax-map-p suite)
                              (axv:ax-str-p sid)
                              (axv:kw-is (axv:ax-map-get-kw suite "verdict") nil "allow")
                              (axv:ax-str-p sver)
                              (string= (axv:ax-str-val sver) "4.13.3")
                              (axv:ax-vec-p decls))
                         "Formal suite report failed closed")
                 (push sid seen-suites)
                 (loop for decl across (axv:ax-vec-items decls)
                       for did = (axv:ax-map-get-kw decl "id")
                       for dkind = (axv:ax-map-get-kw decl "kind")
                       do (check! (and (axv:ax-map-p decl)
                                       (axv:ax-str-p did)
                                       (axv:ax-kw-p dkind)
                                       (axv:kw-is (axv:ax-map-get-kw decl "verdict") nil "allow"))
                                  "Formal declaration did not reach :allow")
                          (check! (null (gethash (axv:ax-str-val did) seen-ids))
                                  "Duplicate obligation in formal-report.edn")
                          (setf (gethash (axv:ax-str-val did) seen-ids) t)
                          (push (cons did dkind) report-pairs))))
      (check! (axv:ax-equal expected-suites (axv:seq->ax-set seen-suites))
              "Formal report suites do not match replication/admission/actor_leases")
      (check! (axv:ax-equal (axv:pairs->ax-map report-pairs) expected)
              "Formal report obligations do not match obligations.edn"))
    (let ((actual-reqs (funcall read! "requirements.edn")))
      (loop for (path . blob) across (axv:ax-map-entries requirements)
            do (check! (axv:ax-equal blob (axv:ax-map-get actual-reqs path))
                       (format nil "Review changed requirement ~A" (axv:ax-str-val path)))))
    (let* ((observations (hkv-models:report dir))
           (recorded (funcall read! "relations.edn"))
           (system (conditional-key-decision dir-path))
           (system-id (axv:ax-map-get-kw system "decision/id")))
      (check! (string= (axc:json-str system)
                       (uiop:read-file-string (merge-pathnames #P"conditional-key-decision.json" dir-path)
                                              :external-format :utf-8))
              "Conditional key evidence changed after capture")
      (check! (axv:kw-is (axv:ax-map-get-kw system "verdict") nil "allow")
              "Conditional key system did not allow. Inspect conditional-key.md.")
      (check! (axv:ax-equal observations recorded) "Rust evidence changed after capture")
      (check! (axv:kw-is (axv:ax-map-get-kw observations "result") nil "allow")
              "Rust observations must all pass")
      (let* ((model-ids (coerce (axv:ax-vec-items (hkv-models:ids)) 'list))
             (suites
               (append
                (list (cons "homekv/conditional-key" "finite-system"))
                (mapcar (lambda (p)
                          (cons (concatenate 'string "proof/" (axv:ax-str-val p))
                                "induction-or-equivalence"))
                        proof-list)
                (mapcar (lambda (c)
                          (cons (concatenate 'string "control/" (axv:ax-str-val c))
                                "solver-control"))
                        controls)
                (mapcar (lambda (id)
                          (cons (axv:ax-str-val id)
                                "rust-observations"))
                        model-ids)))
             (gates
               (axv:seq->ax-vec
                (mapcar (lambda (pair)
                          (let ((id (axv:make-ax-str (car pair)))
                                (profile (axv:make-ax-str (cdr pair))))
                            (axv:ax-map-of "id" id
                                           "kind" (axv:kw "test-suite")
                                           "suite" id
                                           "profile" profile)))
                        suites)))
             (task (axv:make-ax-str "homekv/safety"))
             (contract
               (axv:ax-map-of
                "schema/version" (axv:make-ax-int 1)
                "project/id" (axv:make-ax-str "stillzhl/homekv")
                "specs" (axv:ax-vec-of
                         (axv:ax-map-of
                          "id" (axv:make-ax-str "0007")
                          "state" (axv:kw "accepted")
                          "approval" (axv:make-ax-str "stillzhl/homekv/pull/100")
                          "revision" (axv:make-ax-str (axc:digest requirements))))
                "tasks" (axv:ax-vec-of
                         (axv:ax-map-of
                          "id" task
                          "spec" (axv:make-ax-str "0007")
                          "depends-on" (axv:ax-set-of)
                          "scope" (axv:ax-set-of (axv:make-ax-str "symbolics/"))
                          "obligations" (axv:seq->ax-set
                                         (mapcar (lambda (g) (axv:ax-map-get-kw g "id"))
                                                 (coerce (axv:ax-vec-items gates) 'list)))))
                "obligations" gates))
             (recipe (axv:make-ax-str
                      (axc:digest (axv:ax-vec-of (axv:make-ax-str controller)
                                                 (axv:make-ax-str engine)
                                                 manifest system-id))))
             (policy
               (axv:ax-map-of
                "schema/version" (axv:make-ax-int 1)
                "accepted-states" (axv:ax-set-of (axv:kw "accepted"))
                "producers" (axv:ax-set-of (axv:make-ax-str "homekv-check"))
                "recipe-digest" recipe
                "max-age-seconds" (axv:make-ax-int 3600)))
             (sha-ax (axv:make-ax-str sha))
             (candidate
               (axv:ax-map-of
                "repository" (axv:ax-map-get-kw contract "project/id")
                "base" sha-ax
                "head" sha-ax
                "tested-commit" sha-ax
                "tested-tree" (axv:make-ax-str tree)
                "contract-digest" (axv:make-ax-str (axc:digest contract))
                "policy-digest" (axv:make-ax-str (axc:digest policy))
                "recipe-digest" recipe))
             (now (axv:make-ax-int (floor (axproc:now-epoch-ms) 1000)))
             (events
               (axv:seq->ax-vec
                (mapcar (lambda (g)
                          (let* ((id (axv:ax-map-get-kw g "id"))
                                 (suite (axv:ax-map-get-kw g "suite"))
                                 (profile (axv:ax-map-get-kw g "profile")))
                            (axv:ax-map-of
                             "id" (axv:make-ax-str
                                   (concatenate 'string "evidence/" (axv:ax-str-val id)))
                             "type" (axv:kw "evidence")
                             "payload" (axv:ax-map-of
                                        "candidate" candidate
                                        "obligation" id
                                        "producer" (axv:make-ax-str "homekv-check")
                                        "suite" suite
                                        "profile" profile
                                        "recipe-digest" recipe
                                        "observed-at" now
                                        "attempt" (axv:make-ax-int 1)
                                        "result" (axv:kw "pass")))))
                        (coerce (axv:ax-vec-items gates) 'list))))
             (input
               (axv:ax-map-of
                "schema/version" (axv:make-ax-int 1)
                "contract" contract
                "candidate" candidate
                "policy" policy
                "task" task
                "events" events
                "now" now
                "changes" (axv:ax-map-of "complete?" axv:+true+
                                         "files" (axv:ax-vec-of))))
             (decision (axk1:evaluate input))
             (obs-count
               (reduce #'+ (loop for c across (axv:ax-vec-items (axv:ax-map-get-kw observations "checks"))
                                 collect (axv:ax-int-val (axv:ax-map-get-kw c "observed")))
                       :initial-value 0))
             (summary
               (axv:ax-map-of
                "commit" sha-ax
                "tree" (axv:make-ax-str tree)
                "controller" (axv:make-ax-str controller)
                "axiom" (axv:make-ax-str engine)
                "conditional-key" system-id
                "theorems" (axv:make-ax-int (length proof-list))
                "controls" (axv:make-ax-int (length controls))
                "observations" (axv:make-ax-int obs-count)
                "decision" (axv:ax-map-get-kw decision "result"))))
        (axfs:write-file-utf8 (merge-pathnames #P"scenario.edn" dir-path) (axc:edn-str input))
        (axfs:write-file-utf8 (merge-pathnames #P"decision.edn" dir-path) (axc:edn-str decision))
        (axfs:write-file-utf8 (merge-pathnames #P"relations.json" dir-path)
                              (axc:json-str observations))
        (axfs:write-file-utf8 (merge-pathnames #P"gate.json" dir-path)
                              (axc:json-str (axv:ax-map-assoc-kw
                                              summary "decision/id" (axv:ax-map-get-kw decision "decision/id"))))
        (write-line (axc:edn-str summary) *standard-output*)
        (check! (axv:kw-is (axv:ax-map-get-kw decision "result") nil "allow")
                "Axiom did not allow the candidate")))))

(sb-ext:exit
 :code (handler-case
           (let ((args (rest sb-ext:*posix-argv*)))
             (run-gate (first args) (second args))
             0)
         (error (e)
           (format *error-output* "~A~%" e)
           4)))
