;;;; Loads and caches the pinned Axiom Common Lisp engine modules in dependency order.

(require :asdf)
(require :sb-posix)

(defvar *homekv-axiom-loaded* nil)

(unless *homekv-axiom-loaded*

  (let* ((engine-env (sb-ext:posix-getenv "AXIOM_ENGINE_DIR"))
         (engine-dir
           (progn
             (unless (and engine-env (plusp (length engine-env)))
               (error "AXIOM_ENGINE_DIR environment variable is unset or empty"))
             (let ((dir (probe-file (uiop:ensure-directory-pathname engine-env))))
               (unless dir
                 (error "AXIOM_ENGINE_DIR does not exist: ~A" engine-env))
               (uiop:ensure-directory-pathname dir))))
         (cache-env (sb-ext:posix-getenv "AXIOM_FASL_CACHE"))
         (fasl-root
           (uiop:ensure-directory-pathname
            (if (and cache-env (plusp (length cache-env)))
                cache-env
                (merge-pathnames #P".cache/cl-fasl/" engine-dir))))
         (modules '("src/packages.lisp"
                    "src/value.lisp"
                    "src/canonical.lisp"
                    "src/reader.lisp"
                    "src/kernel-v1.lisp"
                    "src/axl.lisp"
                    "src/logic.lisp"
                    "src/relation.lisp"
                    "src/smt.lisp"
                    "src/system.lisp"
                    "src/histories.lisp"
                    "src/refinement.lisp"
                    "src/architecture.lisp"
                    "src/faults.lisp"
                    "src/harness.lisp"
                    "src/review.lisp"
                    "src/dsl.lisp"
                    "src/ingest.lisp"
                    "src/git.lisp"
                    "src/runner.lisp"
                    "src/github.lisp"
                    "src/policy.lisp"
                    "src/capability.lisp"
                    "src/gate.lisp"
                    "src/ledger.lisp"
                    "src/execute.lisp"
                    "src/adapters/fs.lisp"
                    "src/adapters/proc.lisp"
                    "src/adapters/z3.lisp"
                    "src/adapters/sqlite.lisp"
                    "src/adapters/store.lisp"
                    "src/adapters/git.lisp"
                    "src/adapters/runner.lisp"
                    "src/adapters/github.lisp"
                    "src/adapters/checks.lisp"
                    "src/adapters/pr.lisp"
                    "src/adapters/worktree.lisp"
                    "src/adapters/agent.lisp"
                    "src/supervisor.lisp"
                    "src/cli.lisp")))
    (ensure-directories-exist fasl-root)
    (let ((*compile-verbose* nil)
          (*compile-print* nil)
          (*load-verbose* nil)
          (*load-print* nil))
      (handler-bind ((style-warning #'muffle-warning))
        (dolist (rel-path modules)
          (let* ((src (merge-pathnames rel-path engine-dir))
                 (rel-pn (pathname rel-path))
                 (fasl (merge-pathnames (make-pathname :type "fasl" :defaults rel-pn) fasl-root)))
            (unless (probe-file fasl)
              (let ((tmp-fasl (make-pathname
                               :name (format nil "~A.tmp.~D" (pathname-name fasl) (sb-posix:getpid))
                               :type "fasl"
                               :defaults fasl)))
                (ensure-directories-exist fasl)
                (unwind-protect
                     (multiple-value-bind (output-truename warnings-p failure-p)
                         (compile-file src :output-file tmp-fasl :verbose nil :print nil)
                       (declare (ignore warnings-p))
                       (when (or failure-p (null output-truename))
                         (error "Failed to compile Axiom module: ~A" rel-path))
                       (rename-file output-truename fasl))
                  (when (probe-file tmp-fasl)
                    (ignore-errors (delete-file tmp-fasl))))))
            (load fasl :verbose nil :print nil)))))

    (let ((prelude-sym (find-symbol "*EMBEDDED-PRELUDE-AXL*" "AXIOM.AXL"))
          (template-sym (find-symbol "*SYSTEM-TEMPLATE*" "AXIOM.HARNESS"))
          (registry-sym (find-symbol "*EMBEDDED-RUN-REGISTRY-EDN*" "AXIOM.ADAPTERS.RUNNER")))
      (unless (and prelude-sym template-sym registry-sym)
        (error "Missing expected Axiom embedded resource symbols"))
      (setf (symbol-value prelude-sym)
            (uiop:read-file-string (merge-pathnames #P"stdlib/prelude.axl" engine-dir)
                                   :external-format :utf-8))
      (setf (symbol-value template-sym)
            (uiop:read-file-string (merge-pathnames #P"examples/system-completeness/service.axl" engine-dir)
                                   :external-format :utf-8))
      (setf (symbol-value registry-sym)
            (uiop:read-file-string (merge-pathnames #P"resources/axiom/run-registry.edn" engine-dir)
                                   :external-format :utf-8)))

    (setf *homekv-axiom-loaded* t)))
