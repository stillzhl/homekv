;;;; HomeKV policy and observations stay here. Axiom owns the dependency
;;;; rules, process supervision, patch admission and candidate-bound decision.

(let ((here (make-pathname :name nil :type nil :defaults *load-truename*)))
  (load (merge-pathnames #P"engine.lisp" here) :verbose nil :print nil)
  (load (merge-pathnames #P"models.lisp" here) :verbose nil :print nil))

(defun ensure! (ok message)
  (unless ok
    (error "~A" message)))

(defun run-git-octets (root &rest args)
  (let ((res (axproc:run-bounded-program
              (append (list "/usr/bin/git" "-C" root) args)
              :output-cap-bytes 16777216)))
    (unless (and (null (axproc:run-bound-exceeded res))
                 (eql 0 (axproc:run-exit res)))
      (error "git ~A failed: ~A"
             (first args)
             (handler-case (axr:decode-strict-utf8! (axproc:run-stderr res))
               (error () "unreadable stderr"))))
    (axproc:run-stdout res)))

(defun run-git (root &rest args)
  (axr:decode-strict-utf8! (apply #'run-git-octets root args)))

(defun file-hash (path)
  (axv:make-ax-str (axc:sha256-bytes (axfs:read-file-octets path))))

(defun split-nul (text)
  (let ((parts nil)
        (start 0)
        (n (length text)))
    (loop for i from 0 below n
          when (char= (char text i) #\Nul)
            do (push (subseq text start i) parts)
               (setf start (1+ i)))
    (when (< start n)
      (push (subseq text start n) parts))
    (nreverse parts)))

(defun hex-digits-p (s)
  (and (plusp (length s))
       (loop for ch across s
             always (digit-char-p ch 16))))

(defun parse-raw-header (header)
  "Match :(000000|100644) (100644) [0-9a-f]+ [0-9a-f]+ ([AM])"
  (when (and (plusp (length header)) (char= (char header 0) #\:))
    (let ((parts (axv:str-split (subseq header 1) #\Space)))
      (when (= (length parts) 5)
        (destructuring-bind (old new h1 h2 kind) parts
          (when (and (or (string= old "000000") (string= old "100644"))
                     (string= new "100644")
                     (hex-digits-p h1)
                     (hex-digits-p h2)
                     (or (string= kind "A") (string= kind "M")))
            (values old new kind)))))))

(defun parse-changes (root base head allowed)
  "No renames, mode changes, symlinks, deletions or partial diffs."
  (let* ((raw (run-git root "diff" "--raw" "--no-renames" "--no-ext-diff" "-z" base head))
         (parts (split-nul raw))
         (files nil))
    (loop for rest on parts by #'cddr
          for header = (first rest)
          for path = (second rest)
          do (multiple-value-bind (old new kind) (parse-raw-header header)
               (let* ((path-ax (when path (axv:make-ax-str path)))
                      (add-p (string= kind "A")))
                 (ensure! (and kind path-ax (axv:ax-set-contains? allowed path-ax))
                          (format nil "Unsupported or out-of-scope change: ~A" path))
                 (push (axv:ax-map-of
                        "kind" (axv:kw (if add-p "add" "modify"))
                        "new-path" path-ax
                        "new-mode" (axv:make-ax-str new)
                        "old-path" (if add-p axv:+nil+ path-ax)
                        "old-mode" (if add-p axv:+nil+ (axv:make-ax-str old)))
                       files))))
    (setf files (nreverse files))
    (let ((seen-paths (axv:seq->ax-set (mapcar (lambda (f) (axv:ax-map-get-kw f "new-path")) files))))
      (ensure! (axv:ax-equal allowed seen-paths)
               "Expected both implementation and regression tests"))
    (axv:ax-map-of "complete?" axv:+true+
                   "files" (axv:seq->ax-vec files))))

(defun dir-prefix (path-str)
  (let ((idx (position #\/ path-str :from-end t)))
    (when idx
      (subseq path-str 0 (1+ idx)))))

(defun find-by-id (vec id-ax)
  (loop for item across (axv:ax-vec-items vec)
        when (axv:ax-equal id-ax (axv:ax-map-get-kw item "id"))
          return item))

(defun supervise (root seed head pilot files dir sbcl)
  (let* ((file-items (coerce (axv:ax-vec-items files) 'list))
         (paths (mapcar (lambda (f) (axv:ax-map-get-kw f "new-path")) file-items))
         (pilot-files (axv:ax-map-get-kw pilot "files"))
         (task
           (axv:ax-map-of
            "task/id" (axv:ax-map-get-kw pilot "id")
            "task/class" (axv:make-kw "task-class" "standard")
            "task/seed-dir" (axv:make-ax-str seed)
            "task/capabilities" (axv:ax-map-of
                                 "capability/write-file" pilot-files)
            "task/scope" (axv:ax-map-of
                          "scope/path-prefixes" pilot-files)
            "agent/argv" (axv:seq->ax-vec
                          (append (list (axv:make-ax-str "/bin/bash")
                                        (axv:make-ax-str (concatenate 'string root "/symbolics/propose"))
                                        (axv:make-ax-str root)
                                        (axv:make-ax-str head))
                                  paths))
            "task/agent-timeout-ms" (axv:make-ax-int 30000)
            "budget/max-attempts" (axv:make-ax-int 2)
            "task/pinned-recipe" (axv:ax-vec-of
                                  (axv:make-ax-str "/bin/bash")
                                  (axv:make-ax-str (concatenate 'string root "/symbolics/verify"))
                                  (axv:make-ax-str (namestring dir))
                                  (axv:make-ax-str sbcl))
            "task/recipe-timeout-seconds" (axv:make-ax-int 1800)))
         (sorted-files (sort (copy-list file-items)
                             #'axc:utf16<
                             :key (lambda (f) (axv:ax-str-val (axv:ax-map-get-kw f "new-path")))))
         (expected
           (axv:make-ax-str
            (axexec:patch-digest
             (axv:seq->ax-vec
              (mapcar (lambda (f)
                        (let ((np (axv:ax-map-get-kw f "new-path"))
                              (kind (axv:ax-map-get-kw f "kind")))
                          (axv:ax-map-of
                           "diff/path" np
                           "diff/op" kind
                           "diff/symlink?" axv:+false+
                           "diff/digest" (axv:make-ax-str
                                          (axc:sha256-bytes
                                           (run-git-octets root "cat-file" "blob"
                                                           (format nil "~A:~A" head (axv:ax-str-val np))))))))
                      sorted-files)))))
         (sup-res (axsup:run-task
                   (axv:ax-map-of
                    "task/adapter" (axv:make-ax-str "process")
                    "task/definition" (axv:make-ax-str (axc:edn-str task)))))
         (exit-code (axv:ax-int-val (axv:ax-map-get-kw sup-res "supervisor/exit")))
         (report (axv:ax-map-get-kw sup-res "supervisor/report")))
    (ensure! (zerop exit-code)
             (format nil "Supervisor failure: ~A" (axc:edn-str report)))
    (when (axv:kw-is (axv:ax-map-get-kw report "task/status") nil "completed")
      (let* ((steps (axv:ax-map-get-kw report "proposal/steps"))
             (step-kws (when (axv:ax-vec-p steps)
                         (mapcar (lambda (s) (axv:ax-map-get-kw s "step"))
                                 (coerce (axv:ax-vec-items steps) 'list))))
             (ev-dig (axv:ax-map-get-kw report "patch/evidence-digest")))
        (ensure! (and (axv:ax-equal expected (axv:ax-map-get-kw report "patch/digest"))
                      (= (length step-kws) 1)
                      (axv:kw-is (first step-kws) nil "proposal-admitted")
                      (and ev-dig (not (axv:ax-nil-p ev-dig)))
                      (eq (axv:ax-map-get-kw report "pr/published") axv:+false+))
                 "Missing evidence, changed patch or unexpected publication")))
    (axv:ax-map-dissoc-kw report "agent/argv")))

(defun now-seconds ()
  (axv:make-ax-int (floor (axproc:now-epoch-ms) 1000)))

(defun run-drive (root seed pin base head command requested sbcl)
  (let* ((sym-dir (concatenate 'string root "/symbolics/"))
         (plan-path (concatenate 'string sym-dir "plan.edn"))
         (plan (hkv-models:data plan-path))
         (spec (axv:ax-map-get-kw plan "spec"))
         (tree (axv:ax-map-get-kw plan "tree"))
         (approval (axv:ax-map-get-kw plan "approval"))
         (tasks (axv:ax-map-get-kw plan "tasks"))
         (pilot (axv:ax-map-get-kw plan "pilot"))
         (verify-p (string= command "verify"))
         (parent (find-by-id tasks (axv:ax-map-get-kw pilot "parent"))))
    (ensure! (string= (axv:ax-str-val tree)
                      (axv:str-trim (run-git root "rev-parse" (format nil "~A:~A" base (axv:ax-str-val spec)))))
             "Spec 0009 changed. Review its four documents and refresh the plan.")
    (ensure! (and parent
                  (let ((m (axv:ax-map-get-kw parent "merged"))) (or (null m) (axv:ax-nil-p m)))
                  (let ((r (axv:ax-map-get-kw parent "review"))) (or (null r) (axv:ax-nil-p r)))
                  (or (not verify-p) (string= requested (axv:ax-str-val (axv:ax-map-get-kw pilot "id")))))
             "Unknown or inactive pilot")
    (let* ((pilot-id (axv:ax-map-get-kw pilot "id"))
           (pilot-with-deps (axv:ax-map-assoc-kw pilot "depends-on" (axv:ax-map-get-kw parent "depends-on")))
           (rows (axv:ax-vec-conj tasks pilot-with-deps))
           (relations (hkv-models:ids))
           (rel-list (coerce (axv:ax-vec-items relations) 'list))
           (row-list (coerce (axv:ax-vec-items rows) 'list))
           (gates
             (axv:seq->ax-vec
              (append
               (mapcar (lambda (id)
                         (axv:ax-map-of "id" id
                                        "kind" (axv:kw "test-suite")
                                        "suite" id
                                        "profile" (axv:make-ax-str "bounded-relation")))
                       rel-list)
               (mapcar (lambda (row)
                         (let ((id (axv:ax-map-get-kw row "id")))
                           (if (axv:ax-equal id pilot-id)
                               (axv:ax-map-of "id" id
                                              "kind" (axv:kw "test-suite")
                                              "suite" (axv:make-ax-str "snapshot-install")
                                              "profile" (axv:make-ax-str "rust-locked"))
                               (axv:ax-map-of "id" id
                                              "kind" (axv:kw "test-suite")
                                              "suite" (axv:make-ax-str "merged-into-base")
                                              "profile" (axv:make-ax-str "git-ancestry")))))
                       row-list))))
           (pilot-files (axv:ax-map-get-kw pilot "files"))
           (pilot-prefixes
             (let ((acc (list (axv:make-ax-str "src/") (axv:make-ax-str "tests/"))))
               (loop for f across (axv:ax-set-items pilot-files)
                     for pfx = (dir-prefix (axv:ax-str-val f))
                     when pfx
                       do (push (axv:make-ax-str pfx) acc))
               (axv:seq->ax-set acc)))
           (contract
             (axv:ax-map-of
              "schema/version" (axv:make-ax-int 1)
              "project/id" (axv:make-ax-str "stillzhl/homekv")
              "specs" (axv:ax-vec-of
                       (axv:ax-map-of
                        "id" (axv:make-ax-str "0009")
                        "state" (axv:kw "accepted")
                        "approval" approval
                        "revision" (axv:make-ax-str
                                    (axc:digest (axv:ax-map-of "spec" spec "git-tree" tree)))))
              "tasks" (axv:seq->ax-vec
                       (mapcar (lambda (row)
                                 (let* ((id (axv:ax-map-get-kw row "id"))
                                        (is-pilot (axv:ax-equal id pilot-id)))
                                   (axv:ax-map-of
                                    "id" id
                                    "spec" (axv:make-ax-str "0009")
                                    "depends-on" (axv:ax-map-get-kw row "depends-on")
                                    "scope" (if is-pilot
                                                pilot-prefixes
                                                (axv:ax-set-of (axv:make-ax-str "src/")
                                                               (axv:make-ax-str "tests/")))
                                    "obligations" (if is-pilot
                                                      (axv:seq->ax-set (cons id rel-list))
                                                      (axv:ax-set-of id)))))
                               row-list))
              "obligations" gates))
           (recipe-files
             '("plan.edn" "engine.lisp" "drive.lisp" "run" "propose" "verify"
               "check.lisp" "models.lisp" "probe"
               "models/architecture.edn" "models/structure.edn" "models/requests.edn"
               "models/snapshot.edn" "models/snapshot_lifecycle.edn" "models/wal.edn"
               "models/corruption.edn" "models/recovery_ops.edn" "models/data_model.edn"
               "models/shard_engine.edn" "models/replicated_data.edn" "models/deterministic_ttl.edn"
               "models/idempotency_and_metrics.edn" "models/protocol_v2_wire.edn"
               "models/protocol_v2_ingress.edn" "models/client_sdk.edn" "models/client_e2e.axl"
               "models/actor_cluster.edn" "models/vopr_simulation.axl"
               "probes/observations.rs" "probes/wal.rs" "probes/snapshot_lifecycle.rs"
               "probes/corruption.rs" "probes/recovery_ops.rs" "probes/data_model.rs"
               "probes/shard_engine.rs" "probes/replicated_data.rs" "probes/deterministic_ttl.rs"
               "probes/idempotency_and_metrics.rs" "probes/protocol_v2_wire.rs"
               "probes/protocol_v2_ingress.rs" "probes/client_sdk.rs" "probes/client_e2e.rs"
               "probes/actor_cluster.rs" "probes/vopr_simulation.rs"
               "probes/structure/Cargo.toml" "probes/structure/Cargo.lock"
               "probes/structure/src/imports.rs" "probes/structure/src/main.rs"))
           (recipe
             (axv:make-ax-str
              (axc:digest
               (axv:ax-vec-of
                (axv:make-ax-str pin)
                (axv:seq->ax-vec
                 (mapcar (lambda (rel) (file-hash (concatenate 'string sym-dir rel)))
                         recipe-files))))))
           (policy
             (axv:ax-map-of
              "schema/version" (axv:make-ax-int 1)
              "accepted-states" (axv:ax-set-of (axv:kw "accepted"))
              "producers" (axv:ax-set-of (axv:make-ax-str "homekv-local"))
              "recipe-digest" recipe
              "max-age-seconds" (axv:make-ax-int 3600)))
           (candidate
             (axv:ax-map-of
              "repository" (axv:ax-map-get-kw contract "project/id")
              "base" (axv:make-ax-str base)
              "head" (axv:make-ax-str head)
              "tested-commit" (axv:make-ax-str head)
              "tested-tree" (axv:make-ax-str
                             (axv:str-trim (run-git root "rev-parse" (format nil "~A^{tree}" head))))
              "contract-digest" (axv:make-ax-str (axc:digest contract))
              "policy-digest" (axv:make-ax-str (axc:digest policy))
              "recipe-digest" recipe))
           (make-evidence
             (lambda (id-ax result-kw)
               (let ((gate (find-by-id gates id-ax)))
                 (axv:ax-map-of
                  "id" (axv:make-ax-str (concatenate 'string "local-" (axv:ax-str-val id-ax)))
                  "type" (axv:kw "evidence")
                  "payload" (axv:ax-map-of
                             "suite" (axv:ax-map-get-kw gate "suite")
                             "profile" (axv:ax-map-get-kw gate "profile")
                             "obligation" id-ax
                             "producer" (axv:make-ax-str "homekv-local")
                             "attempt" (axv:make-ax-int 1)
                             "candidate" candidate
                             "recipe-digest" recipe
                             "observed-at" (now-seconds)
                             "result" result-kw)))))
           (task-list (coerce (axv:ax-vec-items tasks) 'list))
           (merged (remove-if-not (lambda (tk)
                                    (let ((m (axv:ax-map-get-kw tk "merged")))
                                      (and m (not (axv:ax-nil-p m)))))
                                  task-list))
           (events
             (mapcar (lambda (tk)
                       (run-git root "merge-base" "--is-ancestor"
                                (axv:ax-str-val (axv:ax-map-get-kw tk "merged"))
                                base)
                       (funcall make-evidence (axv:ax-map-get-kw tk "id") (axv:kw "pass")))
                     merged))
           (scenario
             (axv:ax-map-of
              "schema/version" (axv:make-ax-int 1)
              "contract" contract
              "policy" policy
              "candidate" candidate
              "events" (axv:seq->ax-vec events)
              "task" pilot-id
              "now" (now-seconds)
              "changes" (axv:ax-map-of "complete?" axv:+true+
                                       "files" (axv:ax-vec-of))))
           (next-rep (axk1:next-report scenario))
           (eligible-vec (axv:ax-map-get-kw next-rep "eligible"))
           (waiting-vec (axv:ax-map-get-kw next-rep "waiting"))
           (ready (axv:seq->ax-set
                   (loop for e across (axv:ax-vec-items eligible-vec)
                         collect (axv:ax-map-get-kw e "task"))))
           (choice (axv:ax-map-select-keys pilot '("id" "parent" "requirements" "files"))))
      (if (not verify-p)
          (let* ((in-review
                   (axv:seq->ax-vec
                    (mapcar (lambda (tk) (axv:ax-map-select-keys tk '("id" "review")))
                            (remove-if-not (lambda (tk)
                                             (let ((r (axv:ax-map-get-kw tk "review")))
                                               (and r (not (axv:ax-nil-p r)))))
                                           task-list))))
                 (waiting
                   (axv:seq->ax-vec
                    (loop for w across (axv:ax-vec-items waiting-vec)
                          collect (axv:ax-map-select-keys w '("task" "unmet-dependencies")))))
                 (summary
                   (axv:ax-map-of
                    "base" (axv:make-ax-str base)
                    "axiom" (axv:make-ax-str pin)
                    "spec-tree" tree
                    "merged" (axv:seq->ax-vec
                              (mapcar (lambda (tk) (axv:ax-map-get-kw tk "id")) merged))
                    "in-review" in-review
                    "waiting" waiting
                    "models" relations
                    "next" (if (axv:ax-set-contains? ready pilot-id) choice axv:+nil+))))
            (write-line (axc:edn-str summary) *standard-output*)
            (if (axv:ax-set-contains? ready pilot-id) 0 3))
          (let* ((changes (parse-changes root base head pilot-files))
                 (pending (axv:ax-map-assoc-kw scenario "changes" changes))
                 (req-ax (axv:make-ax-str requested)))
            (ensure! (and (axv:ax-set-contains? ready req-ax)
                          (axv:kw-is (axv:ax-map-get-kw (axk1:evaluate pending) "result") nil "defer"))
                     "Task is blocked or already accounted for")
            (let* ((target-dir (format nil "~A/target" root))
                   (dir (format nil "~A/axiom-~D-~D"
                                target-dir
                                (sb-posix:getpid)
                                (axproc:now-epoch-ms))))
              (ensure-directories-exist (uiop:ensure-directory-pathname target-dir))
              (sb-posix:mkdir dir #o700)
              (format *error-output* "Local evidence: ~A~%" dir)
              (let* ((report (supervise root seed head pilot
                                        (axv:ax-map-get-kw changes "files") dir sbcl))
                     (receipt-path (format nil "~A/relations.edn" dir))
                     (checks (when (axfs:regular-file-p receipt-path)
                               (let ((replayed (hkv-models:report dir)))
                                 (ensure! (axv:ax-equal replayed (hkv-models:data receipt-path))
                                          "Evidence changed after replay")
                                 replayed)))
                     (symbolic
                       (when checks
                         (loop for c across (axv:ax-vec-items (axv:ax-map-get-kw checks "checks"))
                               for model-id = (axv:ax-map-get-kw c "model")
                               for res = (axv:ax-map-get-kw c "result")
                               when (axv:kw-is res nil "allow")
                                 collect (funcall make-evidence model-id (axv:kw "pass"))
                               when (axv:kw-is res nil "deny")
                                 collect (funcall make-evidence model-id (axv:kw "fail")))))
                     (sup-status (axv:ax-map-get-kw report "task/status"))
                     (rust (cond
                             ((axv:kw-is sup-status nil "completed") (axv:kw "pass"))
                             ((and checks
                                   (axv:kw-is (axv:ax-map-get-kw checks "result") nil "allow")
                                   (axv:kw-is (axv:ax-map-get-kw report "task/blocker") nil "verification-failed"))
                              (axv:kw "fail"))
                             (t nil)))
                     (latest (append events symbolic (when rust (list (funcall make-evidence req-ax rust)))))
                     (input (axv:ax-map-assoc-kw
                             (axv:ax-map-assoc-kw pending "now" (now-seconds))
                             "events" (axv:seq->ax-vec latest)))
                     (decision (axk1:evaluate input))
                     (output (axv:ax-map-of
                              "axiom" (axv:make-ax-str pin)
                              "task" choice
                              "candidate" candidate
                              "supervisor" report
                              "relations" (or checks axv:+nil+)
                              "decision" (axk1:explain-decision decision)))
                     (dec-res (axv:ax-map-get-kw decision "result")))
                (axfs:write-file-utf8 (format nil "~A/scenario.edn" dir) (axc:edn-str input))
                (axfs:write-file-utf8 (format nil "~A/report.edn" dir) (axc:edn-str output))
                (write-line (axc:edn-str output) *standard-output*)
                (cond
                  ((axv:kw-is dec-res nil "allow") 0)
                  ((axv:kw-is dec-res nil "deny") 2)
                  ((axv:kw-is dec-res nil "defer") 3)
                  (t 4)))))))))

(sb-ext:exit
 :code (handler-case
           (let ((args (rest sb-ext:*posix-argv*)))
             (unless (= (length args) 8)
               (error "Expected 8 arguments, got ~D" (length args)))
             (apply #'run-drive args))
         (error (e)
           (format *error-output* "~A~%" e)
           4)))
