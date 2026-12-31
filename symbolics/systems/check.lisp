;;;; Capture and replay use exactly the same controller and blob validation.
(defparameter *here* (make-pathname :name nil :type nil :defaults *load-truename*))
(load (merge-pathnames #P"../engine.lisp" *here*) :verbose nil :print nil)
(load (merge-pathnames #P"evaluate.lisp" *here*) :verbose nil :print nil)

(sb-ext:exit
 :code
 (handler-case
     (destructuring-bind (directory mode) (rest sb-ext:*posix-argv*)
       (unless (member mode '("capture" "replay") :test #'string=)
         (error "Expected capture or replay"))
       (let* ((decision (conditional-key-decision (uiop:ensure-directory-pathname directory)
                                                  :capture (string= mode "capture")))
              (result (axv:ax-map-get-kw decision "verdict")))
         (format *error-output* "Conditional key ~A · ~A~%" (axc:edn-str result)
                 (axc:edn-str (axv:ax-map-get-kw decision "decision/id")))
         (cond ((axv:kw-is result nil "allow") 0)
               ((axv:kw-is result nil "deny") 2)
               ((axv:kw-is result nil "defer") 3)
               (t 4))))
   (error (e) (format *error-output* "~A~%" e) 4)))
