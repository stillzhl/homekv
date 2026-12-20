;;;; CLI entrypoint for running HomeKV bounded relation checks or unit tests.

(defparameter *check-here*
  (make-pathname :name nil :type nil :defaults *load-truename*))

(load (merge-pathnames #P"engine.lisp" *check-here*) :verbose nil :print nil)
(load (merge-pathnames #P"models.lisp" *check-here*) :verbose nil :print nil)

(defun run-check-cli (dir)
  (unless (and dir (plusp (length dir)))
    (error "Missing directory or 'test' argument"))
  (if (string= dir "test")
      (progn
        (load (merge-pathnames #P"tests/relation_test.lisp" *check-here*) :verbose nil :print nil)
        (multiple-value-bind (failures errors) (funcall (find-symbol "RUN-TESTS" "HKV-TEST"))
          (if (zerop (+ failures errors)) 0 2)))
      (let* ((report (hkv-models:report dir))
             (result (axv:ax-map-get-kw report "result")))
        (write-line (axc:edn-str report) *standard-output*)
        (cond
          ((axv:kw-is result nil "allow") 0)
          ((axv:kw-is result nil "deny") 2)
          ((axv:kw-is result nil "defer") 3)
          (t (error "Unexpected relation decision: ~A" (axc:edn-str result)))))))

(sb-ext:exit
 :code (handler-case
           (run-check-cli (second sb-ext:*posix-argv*))
         (error (e)
           (format *error-output* "~A~%" e)
           4)))
