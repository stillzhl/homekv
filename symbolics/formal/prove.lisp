;;;; Pure-Axiom formal proof runner for HomeKV.
;;;; Loads static Canonical v1 replication.edn and actor_leases.edn via
;;;; `axr:read-strict-data` and evaluates trusted-controller admission.lisp
;;;; (bound to the syn-extracted AST) via `AXIOM.DSL.USER` (zero `.axl` VM eval),
;;;; compiling through Axiom's SMT compiler and pinned Z3 subprocess adapter.
;;;; Renders human-review markdown from the same evaluated declarations and
;;;; reports. Fails closed on any non-:allow verdict, version mismatch,
;;;; duplicate obligation name, or malformed input.

(defparameter *prove-here*
  (make-pathname :name nil :type nil :defaults *load-truename*))

(load (merge-pathnames #P"../engine.lisp" *prove-here*) :verbose nil :print nil)

(defparameter *required-z3-version* "4.13.3")
(defparameter *query-timeout-ms* 20000)
(defparameter *max-ast-bytes* (* 4 1024 1024))

(defun opt-str (v)
  (cond
    ((or (null v) (axv:ax-nil-p v)) nil)
    ((axv:ax-str-p v) (axv:ax-str-val v))
    ((stringp v) v)
    (t nil)))

(defun read-bounded-regular-bytes (path max-bytes label)
  (let ((kind (axfs:lstat-kind path)))
    (unless kind
      (axv:operational! (format nil "~A does not exist" label)
                        (axv:ax-map-of "path" (axv:make-ax-str path))))
    (unless (or (eq kind :regular)
                (and (eq kind :symlink)
                     (ignore-errors (sb-posix:s-isreg (sb-posix:stat-mode (sb-posix:stat path))))))
      (axv:operational! (format nil "~A is not a regular file" label)
                        (axv:ax-map-of "path" (axv:make-ax-str path))))
    (let ((buf (make-array (1+ max-bytes) :element-type '(unsigned-byte 8)))
          (n 0))
      (handler-case
          (with-open-file (in path :direction :input :element-type '(unsigned-byte 8))
            (setf n (read-sequence buf in)))
        (error (e)
          (axv:operational! (format nil "Failed to read ~A" label)
                            (axv:ax-map-of "path" (axv:make-ax-str path)
                                           "detail" (axv:make-ax-str (princ-to-string e))))))
      (when (> n max-bytes)
        (axv:invalid! (format nil "~A exceeds ~D-byte limit" label max-bytes)
                      (axv:ax-map-of "path" (axv:make-ax-str path))))
      (subseq buf 0 n))))

(defun load-suite-edn (filename)
  (let* ((path (merge-pathnames (pathname filename) *prove-here*))
         (bytes (read-bounded-regular-bytes (namestring path) axv:+max-bytes+ filename))
         (text (axr:decode-strict-utf8! bytes))
         (raw (axr:read-strict-data text)))
    (axsmt:validate-suite! raw)))

(defun load-suite-controller-dsl (filename &key inputs)
  "Evaluate trusted controller-owned Common Lisp DSL file beside prove.lisp
with *read-eval* nil, a clean readtable, and axdsl:*inputs* bound to INPUTS."
  (let* ((path (merge-pathnames (pathname filename) *prove-here*))
         (bytes (read-bounded-regular-bytes (namestring path) axv:+max-bytes+ filename))
         (source-text (axr:decode-strict-utf8! bytes))
         (user-pkg (or (find-package "AXIOM.DSL.USER")
                       (make-package "AXIOM.DSL.USER"
                                     :use (list "CL" "AXIOM.DSL"))))
         (eof-sentinel (gensym "EOF"))
         (forms
           (let ((*read-eval* nil)
                 (*readtable* (copy-readtable nil))
                 (*package* user-pkg))
             (with-input-from-string (in source-text)
               (loop for form = (read in nil eof-sentinel)
                     until (eq form eof-sentinel)
                     collect form)))))
    (when (null forms)
      (axv:invalid! (format nil "Controller DSL file contains no forms: ~A" filename) nil))
    (let ((val nil))
      (let ((*standard-output* *error-output*)
            (*package* user-pkg)
            (axdsl:*inputs* (or inputs (axv:ax-map-of)))
            (axdsl:*blobs-supplied-p* (not (null inputs))))
        (dolist (form forms)
          (setf val (eval form))))
      (axv:check-strict-data! val)
      (axsmt:validate-suite! val))))

(defun collect-suite-obligations (suites)
  "Verify no duplicate declaration IDs across SUITES and return list of (id . kind)."
  (let ((seen (make-hash-table :test #'equal))
        (pairs nil))
    (dolist (suite suites (nreverse pairs))
      (let ((suite-id (opt-str (axv:ax-map-get-kw suite "id")))
            (decls (axv:ax-vec-items (axv:ax-map-get-kw suite "declarations"))))
        (loop for d across decls
              for id-ax = (axv:ax-map-get-kw d "id")
              for id-str = (opt-str id-ax)
              for kind-ax = (axv:ax-map-get-kw d "kind")
              do (unless (and id-str
                              (axv:ax-kw-p kind-ax)
                              (null (axv:ax-kw-ns kind-ax))
                              (member (axv:ax-kw-name kind-ax)
                                      '("proof" "witness" "mutant")
                                      :test #'string=))
                   (axv:invalid! "Malformed formal obligation declaration"
                                 (axv:ax-map-of "suite" (axv:make-ax-str (or suite-id "")))))
                 (when (gethash id-str seen)
                   (axv:invalid! (format nil "Duplicate formal obligation ~A" id-str)
                                 (axv:ax-map-of "obligation" id-ax)))
                 (setf (gethash id-str seen) t)
                 (push (cons id-ax kind-ax) pairs))))))

(defun worst-verdict (reports)
  "Aggregate suite reports fail-closed: operational(5) > deny(2) > defer(3) > allow(0)."
  (let ((verdicts (mapcar (lambda (r) (axv:ax-map-get-kw r "verdict")) reports)))
    (cond
      ((some (lambda (v) (axv:kw-is v nil "operational")) verdicts)
       (values (axv:kw "operational") 5))
      ((some (lambda (v) (axv:kw-is v nil "deny")) verdicts)
       (values (axv:kw "deny") 2))
      ((some (lambda (v) (axv:kw-is v nil "defer")) verdicts)
       (values (axv:kw "defer") 3))
      ((every (lambda (v) (axv:kw-is v nil "allow")) verdicts)
       (values (axv:kw "allow") 0))
      (t
       (values (axv:kw "operational") 5)))))

(defun log-non-allow-diagnostics (reports)
  (dolist (rep reports)
    (let ((suite-id (or (opt-str (axv:ax-map-get-kw rep "id")) "<unknown>"))
          (verdict (axv:ax-map-get-kw rep "verdict"))
          (z3-ver (opt-str (axv:ax-map-get-kw rep "z3-version"))))
      (unless (and (axv:kw-is verdict nil "allow")
                   (equal z3-ver *required-z3-version*))
        (format *error-output* "Suite ~A verdict=~A z3-version=~A~%"
                suite-id (axc:edn-str verdict) (or z3-ver "<nil>"))
        (let ((decls (axv:ax-map-get-kw rep "declarations")))
          (when (axv:ax-vec-p decls)
            (loop for d across (axv:ax-vec-items decls)
                  unless (axv:kw-is (axv:ax-map-get-kw d "verdict") nil "allow")
                    do (format *error-output* "  ~A (~A): verdict=~A reason=~A~%"
                               (or (opt-str (axv:ax-map-get-kw d "id")) "<unknown>")
                               (axc:edn-str (axv:ax-map-get-kw d "kind"))
                               (axc:edn-str (axv:ax-map-get-kw d "verdict"))
                               (axc:edn-str (axv:ax-map-get-kw d "reason"))))))))))

(defun run-prove (admission-ast-path formal-report-path)
  (unless (and admission-ast-path (plusp (length admission-ast-path))
               formal-report-path (plusp (length formal-report-path)))
    (axv:invalid! "Usage: prove.lisp ADMISSION_AST FORMAL_REPORT" nil))
  ;; Load, evaluate, and validate all suites before probing Z3 so malformed
  ;; or tampered inputs always exit 4 even if no solver is installed.
  (let* ((ast-bytes (read-bounded-regular-bytes admission-ast-path *max-ast-bytes* "admission.ast"))
         (ast-sha (axc:sha256-bytes ast-bytes))
         (ast-text (axr:decode-strict-utf8! ast-bytes))
         (adm-name (axv:make-ax-str "admission"))
         (adm-sha-ax (axv:make-ax-str ast-sha))
         ;; *inputs* is keyed by string blob name (matching Axiom load-blobs!).
         (adm-inputs (axv:pairs->ax-map
                      (list (cons adm-name
                                  (axv:ax-map-of "text" (axv:make-ax-str ast-text)
                                                 "sha256" adm-sha-ax)))))
         (adm-blobs (axv:pairs->ax-map (list (cons adm-name adm-sha-ax))))
         (replication-suite (load-suite-edn "replication.edn"))
         (admission-suite (load-suite-controller-dsl "admission.lisp" :inputs adm-inputs))
         (actor-leases-suite (load-suite-edn "actor_leases.edn"))
         (all-suites (list replication-suite admission-suite actor-leases-suite))
         (obligation-pairs (collect-suite-obligations all-suites)))
    (let* ((z3-bin (axadz3:resolve-z3-binary))
           (solve-fn (axadz3:make-z3-solve-fn :z3-path z3-bin
                                              :require-version *required-z3-version*
                                              :timeout-ms *query-timeout-ms*))
           (rep-replication (axsmt:evaluate-suite replication-suite
                                                  :solve-fn solve-fn
                                                  :z3-version *required-z3-version*
                                                  :timeout-ms *query-timeout-ms*
                                                  :admission-p t))
           (rep-admission (axsmt:evaluate-suite admission-suite
                                                :solve-fn solve-fn
                                                :z3-version *required-z3-version*
                                                :blob-digests adm-blobs
                                                :timeout-ms *query-timeout-ms*
                                                :admission-p t))
           (rep-actor-leases (axsmt:evaluate-suite actor-leases-suite
                                                   :solve-fn solve-fn
                                                   :z3-version *required-z3-version*
                                                   :timeout-ms *query-timeout-ms*
                                                   :admission-p t))
           (reports (list rep-replication rep-admission rep-actor-leases))
           (versions-ok-p (every (lambda (r)
                                   (equal (opt-str (axv:ax-map-get-kw r "z3-version"))
                                          *required-z3-version*))
                                 reports)))
      (multiple-value-bind (overall-verdict exit-code) (worst-verdict reports)
        (unless versions-ok-p
          (setf overall-verdict (axv:kw "operational")
                exit-code 5))
        (let* ((observed-z3 (if versions-ok-p
                                *required-z3-version*
                                (or (some (lambda (r) (opt-str (axv:ax-map-get-kw r "z3-version")))
                                          reports)
                                    "")))
               (formal-report (axv:ax-map-of
                               "verdict" overall-verdict
                               "z3-version" (axv:make-ax-str observed-z3)
                               "suites" (axv:seq->ax-vec reports))))
          (axfs:write-file-utf8 formal-report-path (axc:edn-str formal-report))
          ;; Render the same evaluated declarations and solver reports. Never
          ;; invoke a second solver to produce the review.
          (loop for suite in all-suites
                for report in reports
                for filename in '("replication.md" "admission.md" "actor_leases.md")
                do (axfs:write-file-utf8
                    (merge-pathnames filename (uiop:pathname-directory-pathname formal-report-path))
                    (axreview:proof-markdown suite report)))
          (unless (and (zerop exit-code) (axv:kw-is overall-verdict nil "allow") versions-ok-p)
            (log-non-allow-diagnostics reports)
            (return-from run-prove exit-code))
          (write-line (axc:edn-str (axv:pairs->ax-map obligation-pairs)) *standard-output*)
          0)))))

(sb-ext:exit
 :code (handler-case
           (let ((args (rest sb-ext:*posix-argv*)))
             (unless (= (length args) 2)
               (error 'axv:axiom-error
                      :kind :invalid
                      :message "Usage: prove.lisp ADMISSION_AST FORMAL_REPORT"))
             (run-prove (first args) (second args)))
         (axv:axiom-error (e)
           (format *error-output* "~A: ~A~%" (axv:axiom-error-kind e) (axv:axiom-error-message e))
           (if (eq (axv:axiom-error-kind e) :invalid) 4 5))
         (error (e)
           (format *error-output* "~A~%" e)
           4)))
