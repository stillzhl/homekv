;;;; A read-only assertion on a single Git tree. This evaluates evidence for
;;;; that tree. It does not authorize a patch, approve a spec or close a task.

(defparameter *gate-here*
  (make-pathname :name nil :type nil :defaults *load-truename*))

(load (merge-pathnames #P"../engine.lisp" *gate-here*) :verbose nil :print nil)
(load (merge-pathnames #P"../models.lisp" *gate-here*) :verbose nil :print nil)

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
                 (= (axv:ax-count expected) (+ (length proof-list) (length controls)))
                 (axv:ax-equal checked expected))
            "Incomplete or duplicate formal evidence")
    (let ((actual-reqs (funcall read! "requirements.edn")))
      (loop for (path . blob) across (axv:ax-map-entries requirements)
            do (check! (axv:ax-equal blob (axv:ax-map-get actual-reqs path))
                       (format nil "Review changed requirement ~A" (axv:ax-str-val path)))))
    (let* ((observations (hkv-models:report dir))
           (recorded (funcall read! "relations.edn")))
      (check! (axv:ax-equal observations recorded) "Rust evidence changed after capture")
      (check! (axv:kw-is (axv:ax-map-get-kw observations "result") nil "allow")
              "Rust observations must all pass")
      (let* ((model-ids (coerce (axv:ax-vec-items (hkv-models:ids)) 'list))
             (suites
               (append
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
                                                 manifest))))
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
                "theorems" (axv:make-ax-int (length proof-list))
                "controls" (axv:make-ax-int (length controls))
                "observations" (axv:make-ax-int obs-count)
                "decision" (axv:ax-map-get-kw decision "result"))))
        (axfs:write-file-utf8 (merge-pathnames #P"scenario.edn" dir-path) (axc:edn-str input))
        (axfs:write-file-utf8 (merge-pathnames #P"decision.edn" dir-path) (axc:edn-str decision))
        (write-line (axc:edn-str summary) *standard-output*)
        (check! (axv:kw-is (axv:ax-map-get-kw decision "result") nil "allow")
                "Nomos did not allow the candidate")))))

(sb-ext:exit
 :code (handler-case
           (let ((args (rest sb-ext:*posix-argv*)))
             (run-gate (first args) (second args))
             0)
         (error (e)
           (format *error-output* "~A~%" e)
           4)))
