;;;; Unit tests for HomeKV bounded relation checker (ported 1-to-1 from relation_test.clj).

(defpackage #:homekv.symbolics.tests
  (:nicknames #:hkv-test)
  (:use #:cl)
  (:export #:run-tests))

(in-package #:homekv.symbolics.tests)

(defparameter *tests* nil)
(defparameter *assertions* 0)
(defparameter *failures* 0)
(defparameter *errors* 0)

(defmacro deftest (name &body body)
  (let ((fn-name (intern (format nil "TEST-~A" name))))
    `(progn
       (defun ,fn-name () ,@body)
       (setf *tests* (append (remove ',name *tests* :key #'car)
                             (list (cons ',name #',fn-name)))))))

(defmacro is (expr)
  `(progn
     (incf *assertions*)
     (handler-case
         (let ((res ,expr))
           (unless (clj-truthy res)
             (incf *failures*)
             (format *error-output* "FAIL in ~A: ~S => ~S~%"
                     *current-test* ',expr res)))
       (error (e)
         (incf *errors*)
         (format *error-output* "ERROR in ~A: ~S => ~A~%"
                 *current-test* ',expr e)))))

(defparameter *current-test* nil)

(defun run-tests ()
  (setf *assertions* 0
        *failures* 0
        *errors* 0)
  (dolist (entry *tests*)
    (setf *current-test* (car entry))
    (handler-case
        (funcall (cdr entry))
      (error (e)
        (incf *errors*)
        (format *error-output* "ERROR in ~A: ~A~%" (car entry) e))))
  (format *standard-output*
          "Ran ~D tests containing ~D assertions. ~D failures, ~D errors.~%"
          (length *tests*) *assertions* *failures* *errors*)
  (values *failures* *errors*))

(defun clj-truthy (x)
  (and (not (null x))
       (not (axv:ax-nil-p x))
       (not (eq x axv:+false+))))

(defun clj-nil-p (x)
  (axv:ax-bool-of (or (null x) (axv:ax-nil-p x))))

(defun clj-boolean (x)
  (axv:ax-bool-of (clj-truthy x)))

(defun clj-not (x)
  (axv:ax-bool-of (not (clj-truthy x))))

(defun clj-and (&rest args)
  (dolist (a args (axv:ax-bool-of t))
    (unless (clj-truthy a)
      (return (axv:ax-bool-of nil)))))

(defun clj-or (&rest args)
  (dolist (a args (axv:ax-bool-of nil))
    (when (clj-truthy a)
      (return a))))

(defun clj-= (&rest args)
  (axv:ax-bool-of
   (let ((first (first args)))
     (every (lambda (x) (axv:ax-equal first x)) (rest args)))))

(defun clj-not= (a b)
  (axv:ax-bool-of (not (axv:ax-equal a b))))

(defun clj-< (a b)
  (axv:ax-bool-of (< (axv:ax-int-val a) (axv:ax-int-val b))))

(defun clj-<= (a b)
  (axv:ax-bool-of (<= (axv:ax-int-val a) (axv:ax-int-val b))))

(defun clj-inc (x)
  (axv:make-ax-int (1+ (axv:ax-int-val x))))

(defun clj-pos-p (x)
  (axv:ax-bool-of (plusp (axv:ax-int-val x))))

(defun to-cl-list (x)
  (cond
    ((null x) nil)
    ((axv:ax-nil-p x) nil)
    ((axv:ax-vec-p x) (coerce (axv:ax-vec-items x) 'list))
    ((axv:ax-list-p x) (coerce (axv:ax-list-items x) 'list))
    ((axv:ax-set-p x) (coerce (axv:ax-set-items x) 'list))
    ((axv:ax-map-p x) (coerce (axv:ax-map-entries x) 'list))
    ((listp x) x)
    (t (error "Cannot convert ~S to list" x))))

(defun clj-vec (x)
  (axv:seq->ax-vec (to-cl-list x)))

(defun clj-set (x)
  (axv:seq->ax-set (to-cl-list x)))

(defun clj-count (x)
  (axv:make-ax-int (length (to-cl-list x))))

(defun clj-first (x)
  (let ((lst (to-cl-list x)))
    (if lst (first lst) axv:+nil+)))

(defun clj-nth (x i)
  (let ((idx (axv:ax-int-val i)))
    (nth idx (to-cl-list x))))

(defun clj-pop (x)
  (let ((lst (to-cl-list x)))
    (axv:seq->ax-vec (butlast lst))))

(defun clj-range (n)
  (axv:seq->ax-vec
   (loop for i from 0 below (axv:ax-int-val n)
         collect (axv:make-ax-int i))))

(defun clj-repeat (v)
  (list :repeat v))

(defun clj-zipmap (ks vs)
  (let ((k-list (to-cl-list ks))
        (pairs nil))
    (if (and (consp vs) (eq (first vs) :repeat))
        (let ((val (second vs)))
          (dolist (k k-list)
            (push (cons k val) pairs)))
        (loop for k in k-list
              for v in (to-cl-list vs)
              do (push (cons k v) pairs)))
    (axv:pairs->ax-map (nreverse pairs))))

(defun clj-keys (m)
  (axv:seq->ax-vec (axv:ax-map-keys m)))

(defun clj-merge (&rest maps)
  (apply #'axv:ax-map-merge maps))

(defun clj-assoc (m &rest kvs)
  (let ((cur m))
    (loop for (k v) on kvs by #'cddr
          do (setf cur (axv:ax-map-assoc cur k v)))
    cur))

(defun clj-dissoc (m &rest ks)
  (let ((cur m))
    (dolist (k ks cur)
      (setf cur (axv:ax-map-dissoc cur k)))))

(defun clj-assoc-in (m keys v)
  (let ((k-list (to-cl-list keys)))
    (labels ((rec (cur ks)
               (if (null (rest ks))
                   (let ((k (first ks)))
                     (if (axv:ax-vec-p cur)
                         (let* ((items (copy-seq (axv:ax-vec-items cur)))
                                (idx (axv:ax-int-val k)))
                           (setf (svref items idx) v)
                           (axv:seq->ax-vec items))
                         (axv:ax-map-assoc cur k v)))
                   (let ((k (first ks)))
                     (if (axv:ax-vec-p cur)
                         (let* ((items (copy-seq (axv:ax-vec-items cur)))
                                (idx (axv:ax-int-val k)))
                           (setf (svref items idx) (rec (svref items idx) (rest ks)))
                           (axv:seq->ax-vec items))
                         (axv:ax-map-assoc cur k (rec (axv:ax-map-get cur k) (rest ks))))))))
      (rec m k-list))))

(defun clj-update-into (m k xs)
  (let* ((old (axv:ax-map-get m k))
         (combined (append (to-cl-list old) (to-cl-list xs))))
    (axv:ax-map-assoc m k (axv:seq->ax-vec combined))))

(defun clj-kw-get (k m)
  (if (axv:ax-map-p m)
      (axv:ax-map-get m k axv:+nil+)
      axv:+nil+))

(defun clj-get-in (m keys)
  (let ((cur m))
    (dolist (k (to-cl-list keys) cur)
      (if (axv:ax-map-p cur)
          (setf cur (axv:ax-map-get cur k axv:+nil+))
          (return axv:+nil+)))))

(defun clj-set-call (s x)
  (if (axv:ax-set-contains? s x) x axv:+nil+))

(defun clj-filter (pred coll)
  (axv:seq->ax-vec
   (remove-if-not (lambda (x) (clj-truthy (if (axv:ax-kw-p pred) (clj-kw-get pred x) (funcall pred x)))) (to-cl-list coll))))

(defun clj-remove (pred coll)
  (axv:seq->ax-vec
   (remove-if (lambda (x) (clj-truthy (if (axv:ax-kw-p pred) (clj-kw-get pred x) (funcall pred x)))) (to-cl-list coll))))

(defun clj-str (&rest args)
  (axv:make-ax-str
   (with-output-to-string (out)
     (dolist (a args)
       (cond
         ((axv:ax-str-p a) (write-string (axv:ax-str-val a) out))
         ((axv:ax-int-p a) (format out "~D" (axv:ax-int-val a)))
         ((axv:ax-bool-p a) (write-string (if (axv:ax-bool-val a) "true" "false") out))
         ((axv:ax-nil-p a) nil)
         (t (write-string (axc:edn-str a) out)))))))

(defun join-path (&rest parts)
  (let ((cur (first parts)))
    (dolist (p (rest parts) cur)
      (let* ((s (if (axv:ax-str-p p) (axv:ax-str-val p) (namestring p)))
             (dir (uiop:ensure-directory-pathname cur)))
        (setf cur (merge-pathnames s dir))))))

(defun invalid-p (spec rows)
  (axv:ax-bool-of
   (handler-case
       (progn (axrel:check spec rows) nil)
     (axv:axiom-error (e)
       (eq (axv:axiom-error-kind e) :invalid)))))


(defparameter *sample* (axv:ax-map-of (axv:kw "schema/version") (axv:make-ax-int 1) (axv:kw "id") (axv:make-ax-str "issuance") (axv:kw "domains") (axv:ax-map-of (axv:kw "ordinal") (axv:ax-vec-of (axv:make-ax-int 0) (axv:make-ax-int 1)) (axv:kw "enabled") (axv:ax-vec-of axv:+false+ axv:+true+)) (axv:kw "observations") (axv:ax-map-of (axv:kw "issued") (axv:kw "bool") (axv:kw "receipt") (axv:kw "text") (axv:kw "members") (axv:kw "ids")) (axv:kw "invariants") (axv:ax-vec-of (axv:ax-map-of (axv:kw "id") (axv:make-ax-str "safe") (axv:kw "assert") (axv:ax-vec-of (axv:kw "implies") (axv:kw "issued") (axv:ax-vec-of (axv:kw "and") (axv:kw "enabled") (axv:ax-vec-of (axv:kw "<=") (axv:make-ax-int 1) (axv:kw "ordinal")) (axv:ax-vec-of (axv:kw "member") (axv:kw "members") (axv:make-ax-int 1)) (axv:ax-vec-of (axv:kw "majority") (axv:ax-set-of (axv:make-ax-int 1) (axv:make-ax-int 2) (axv:make-ax-int 3)) (axv:kw "members")) (axv:ax-vec-of (axv:kw "or") (axv:ax-vec-of (axv:kw "=") (axv:kw "receipt") (axv:make-ax-str "ok")) (axv:ax-vec-of (axv:kw "not") (axv:kw "enabled")))))))))

(defparameter *cases* (clj-vec (mapcan (lambda (i) (mapcan (lambda (b) (list (axv:ax-map-of (axv:kw "ordinal") i (axv:kw "enabled") b (axv:kw "issued") (clj-and b (clj-= i (axv:make-ax-int 1))) (axv:kw "receipt") (axv:make-ax-str "ok") (axv:kw "members") (axv:ax-set-of (axv:make-ax-int 1) (axv:make-ax-int 2))))) (to-cl-list (axv:ax-vec-of axv:+true+ axv:+false+)))) (to-cl-list (axv:ax-vec-of (axv:make-ax-int 0) (axv:make-ax-int 1))))))

(deftest outcomes
  (let* ((pass (axrel:check *sample* *cases*))
         (incomplete (axrel:check *sample* (clj-pop *cases*)))
         (t-row (clj-assoc (clj-nth *cases* (axv:make-ax-int 2)) (axv:kw "members") (axv:ax-set-of (axv:make-ax-int 1) (axv:make-ax-int 4) (axv:make-ax-int 5))))
         (bad (axrel:check *sample* (axv:ax-vec-of t-row))))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") pass)))
    (is (clj-= (axv:make-ax-int 4) (clj-kw-get (axv:kw "expected") pass)))
    (is (clj-= (axv:kw "defer") (clj-kw-get (axv:kw "result") incomplete)))
    (is (clj-= (axv:kw "defer") (clj-kw-get (axv:kw "result") (axrel:check *sample* (axv:ax-vec-of)))))
    (is (clj-= (axv:kw "deny") (clj-kw-get (axv:kw "result") bad)))
    (is (clj-= (axv:ax-map-of (axv:kw "rule") (axv:make-ax-str "safe") (axv:kw "witness") t-row) (clj-kw-get (axv:kw "counterexample") bad)))
    (is (clj-= pass (axrel:check *sample* *cases*)))
    (is (clj-not= (clj-kw-get (axv:kw "rows-digest") pass) (clj-kw-get (axv:kw "rows-digest") incomplete)))
    (is (clj-not= (clj-kw-get (axv:kw "model-digest") pass) (clj-kw-get (axv:kw "model-digest") (axrel:check (clj-assoc *sample* (axv:kw "id") (axv:make-ax-str "other")) *cases*))))))

(deftest malformed-never-passes
  (dolist (expr (to-cl-list (axv:ax-vec-of (axv:ax-vec-of (axv:kw "unknown") axv:+true+) (axv:ax-vec-of (axv:kw "and") axv:+false+ (axv:ax-vec-of (axv:kw "not") (axv:kw "missing"))) (axv:ax-vec-of (axv:kw "not") (axv:make-ax-int 0)) (axv:ax-vec-of (axv:kw "implies") axv:+true+) (axv:ax-vec-of (axv:kw "=") (axv:kw "enabled") (axv:make-ax-int 1)) (axv:ax-vec-of (axv:kw "=") (axv:kw "enabled") (axv:ax-set-of)) (axv:ax-vec-of (axv:kw "majority") (axv:kw "ordinal") (axv:kw "members")) (axv:ax-vec-of (axv:kw "member") (axv:ax-set-of) axv:+true+) (axv:ax-vec-of (axv:kw "or") axv:+true+ (axv:ax-vec-of (axv:kw "eval") (axv:make-ax-str "anything"))) (axv:ax-vec-of (axv:kw "<") axv:+true+ axv:+false+)))) (progn (is (invalid-p (clj-assoc-in *sample* (axv:ax-vec-of (axv:kw "invariants") (axv:make-ax-int 0) (axv:kw "assert")) expr) (axv:ax-vec-of)))))
  (dolist (domains (to-cl-list (axv:ax-vec-of (axv:ax-map-of (axv:kw "ordinal") (axv:ax-vec-of)) (axv:ax-map-of (axv:kw "ordinal") (axv:ax-vec-of (axv:make-ax-int 1) (axv:make-ax-int 1))) (axv:ax-map-of (axv:kw "ordinal") (axv:ax-vec-of (axv:make-ax-int 1) axv:+true+)) (axv:ax-map-of (axv:kw "ordinal") (clj-vec (clj-range (axv:make-ax-int 4097))) (axv:kw "enabled") (axv:ax-vec-of axv:+false+ axv:+true+)) (axv:ax-map-of (axv:kw "ordinal") (axv:ax-vec-of (axv:make-ax-int 1)) (axv:kw "enabled") (axv:ax-vec-of axv:+true+) (axv:kw "receipt") (axv:ax-vec-of (axv:make-ax-int 1)))))) (progn (is (invalid-p (clj-assoc *sample* (axv:kw "domains") domains) (axv:ax-vec-of)))))
  (dolist (t-rows (to-cl-list (axv:ax-vec-of (axv:ax-vec-of (clj-first *cases*) (clj-first *cases*)) (axv:ax-vec-of (clj-assoc (clj-first *cases*) (axv:kw "ordinal") (axv:make-ax-int 3))) (axv:ax-vec-of (clj-assoc (clj-first *cases*) (axv:kw "issued") (axv:make-ax-str "true"))) (axv:ax-vec-of (clj-assoc (clj-first *cases*) (axv:kw "enabled") (axv:ax-set-of))) (axv:ax-vec-of (clj-assoc (clj-first *cases*) (axv:kw "extra") (axv:make-ax-int 1))) (axv:ax-vec-of (clj-dissoc (clj-first *cases*) (axv:kw "members")))))) (progn (is (invalid-p *sample* t-rows))))
  (is (invalid-p (clj-assoc *sample* (axv:kw "invariants") (axv:ax-vec-of)) (axv:ax-vec-of)))
  (is (invalid-p (clj-update-into *sample* (axv:kw "invariants") (clj-kw-get (axv:kw "invariants") *sample*)) (axv:ax-vec-of))))

(defun violated (file t-row)
  (let* ((rules (hkv-models:model (axv:ax-str-val file))))
    (clj-get-in (axrel:check rules (axv:ax-vec-of t-row)) (axv:ax-vec-of (axv:kw "counterexample") (axv:kw "rule")))))

(deftest architectural-shortcuts
  (is (clj-= (axv:make-ax-str "REQ-FAIL-001/no-gossip-authority") (violated (axv:make-ax-str "architecture") (axv:ax-map-of (axv:kw "component") (axv:make-ax-str "placement") (axv:kw "imports") (axv:ax-set-of (axv:make-ax-str "raft") (axv:make-ax-str "honey_bees"))))))
  (is (clj-= (axv:make-ax-str "REQ-M3-RAFT-003/no-wal-shortcut") (violated (axv:make-ax-str "architecture") (axv:ax-map-of (axv:kw "component") (axv:make-ax-str "raft_data_plane") (axv:kw "imports") (axv:ax-set-of (axv:make-ax-str "raft_storage"))))))
  (is (clj-= (axv:make-ax-str "REQ-DM-BASE-003/data-model-leaf") (violated (axv:make-ax-str "architecture") (axv:ax-map-of (axv:kw "component") (axv:make-ax-str "data_model") (axv:kw "imports") (axv:ax-set-of (axv:make-ax-str "raft"))))))
  (is (clj-= (axv:make-ax-str "design/deterministic-apply") (violated (axv:make-ax-str "architecture") (axv:ax-map-of (axv:kw "component") (axv:make-ax-str "raft") (axv:kw "imports") (axv:ax-set-of (axv:make-ax-str "placement") (axv:make-ax-str "openraft") (axv:make-ax-str "storage"))))))
  (is (clj-nil-p (violated (axv:make-ax-str "architecture") (axv:ax-map-of (axv:kw "component") (axv:make-ax-str "data_model") (axv:kw "imports") (axv:ax-set-of)))))
  (is (clj-nil-p (violated (axv:make-ax-str "architecture") (axv:ax-map-of (axv:kw "component") (axv:make-ax-str "raft") (axv:kw "imports") (axv:ax-set-of (axv:make-ax-str "placement") (axv:make-ax-str "openraft"))))))
  (is (clj-nil-p (violated (axv:make-ax-str "architecture") (axv:ax-map-of (axv:kw "component") (axv:make-ax-str "raft") (axv:kw "imports") (axv:ax-set-of (axv:make-ax-str "data_model") (axv:make-ax-str "placement") (axv:make-ax-str "openraft"))))))
  (is (clj-nil-p (violated (axv:make-ax-str "architecture") (axv:ax-map-of (axv:kw "component") (axv:make-ax-str "raft_data_plane") (axv:kw "imports") (axv:ax-set-of (axv:make-ax-str "data_model") (axv:make-ax-str "data_plane") (axv:make-ax-str "data_plane_runtime") (axv:make-ax-str "placement") (axv:make-ax-str "raft") (axv:make-ax-str "routing") (axv:make-ax-str "storage") (axv:make-ax-str "openraft"))))))
  (is (clj-nil-p (violated (axv:make-ax-str "architecture") (axv:ax-map-of (axv:kw "component") (axv:make-ax-str "raft_data_plane") (axv:kw "imports") (axv:ax-set-of (axv:make-ax-str "data_model") (axv:make-ax-str "data_plane") (axv:make-ax-str "data_plane_runtime") (axv:make-ax-str "placement") (axv:make-ax-str "placement_raft") (axv:make-ax-str "raft") (axv:make-ax-str "routing") (axv:make-ax-str "storage") (axv:make-ax-str "openraft"))))))
  (is (clj-= (axv:make-ax-str "design/replicated-ingress") (violated (axv:make-ax-str "architecture") (axv:ax-map-of (axv:kw "component") (axv:make-ax-str "raft_data_plane") (axv:kw "imports") (axv:ax-set-of (axv:make-ax-str "data_model") (axv:make-ax-str "data_plane") (axv:make-ax-str "data_plane_runtime") (axv:make-ax-str "movement") (axv:make-ax-str "placement") (axv:make-ax-str "raft") (axv:make-ax-str "routing") (axv:make-ax-str "storage") (axv:make-ax-str "openraft"))))))
  (is (clj-nil-p (violated (axv:make-ax-str "architecture") (axv:ax-map-of (axv:kw "component") (axv:make-ax-str "placement_node") (axv:kw "imports") (axv:ax-set-of (axv:make-ax-str "data_model") (axv:make-ax-str "data_plane") (axv:make-ax-str "data_plane_runtime") (axv:make-ax-str "movement") (axv:make-ax-str "movement_admission") (axv:make-ax-str "placement") (axv:make-ax-str "placement_raft") (axv:make-ax-str "raft") (axv:make-ax-str "raft_data_plane") (axv:make-ax-str "raft_network") (axv:make-ax-str "raft_observability") (axv:make-ax-str "raft_storage") (axv:make-ax-str "raft_transport") (axv:make-ax-str "routing") (axv:make-ax-str "openraft"))))))
  (is (clj-nil-p (violated (axv:make-ax-str "architecture") (axv:ax-map-of (axv:kw "component") (axv:make-ax-str "placement_node") (axv:kw "imports") (axv:ax-set-of (axv:make-ax-str "data_model") (axv:make-ax-str "data_plane") (axv:make-ax-str "data_plane_runtime") (axv:make-ax-str "movement") (axv:make-ax-str "movement_admission") (axv:make-ax-str "placement") (axv:make-ax-str "placement_raft") (axv:make-ax-str "raft") (axv:make-ax-str "raft_data_plane") (axv:make-ax-str "raft_network") (axv:make-ax-str "raft_observability") (axv:make-ax-str "raft_storage") (axv:make-ax-str "raft_transport") (axv:make-ax-str "routing") (axv:make-ax-str "storage") (axv:make-ax-str "openraft"))))))
  (is (clj-= (axv:make-ax-str "REQ-FAIL-001/no-gossip-authority") (violated (axv:make-ax-str "architecture") (axv:ax-map-of (axv:kw "component") (axv:make-ax-str "placement_node") (axv:kw "imports") (axv:ax-set-of (axv:make-ax-str "data_model") (axv:make-ax-str "data_plane") (axv:make-ax-str "data_plane_runtime") (axv:make-ax-str "honey_bees") (axv:make-ax-str "movement") (axv:make-ax-str "movement_admission") (axv:make-ax-str "placement") (axv:make-ax-str "placement_raft") (axv:make-ax-str "raft") (axv:make-ax-str "raft_data_plane") (axv:make-ax-str "raft_network") (axv:make-ax-str "raft_observability") (axv:make-ax-str "raft_storage") (axv:make-ax-str "raft_transport") (axv:make-ax-str "routing") (axv:make-ax-str "openraft"))))))
  (is (clj-= (axv:make-ax-str "design/composition-root") (violated (axv:make-ax-str "architecture") (axv:ax-map-of (axv:kw "component") (axv:make-ax-str "placement_node") (axv:kw "imports") (axv:ax-set-of (axv:make-ax-str "client") (axv:make-ax-str "data_model") (axv:make-ax-str "data_plane") (axv:make-ax-str "data_plane_runtime") (axv:make-ax-str "movement") (axv:make-ax-str "movement_admission") (axv:make-ax-str "placement") (axv:make-ax-str "placement_raft") (axv:make-ax-str "raft") (axv:make-ax-str "raft_data_plane") (axv:make-ax-str "raft_network") (axv:make-ax-str "raft_observability") (axv:make-ax-str "raft_storage") (axv:make-ax-str "raft_transport") (axv:make-ax-str "routing") (axv:make-ax-str "openraft"))))))
  (let* ((model (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/structure.edn"))))
         (t-row (clj-merge (clj-zipmap (clj-keys (clj-kw-get (axv:kw "observations") model)) (clj-repeat (axv:make-ax-int 0))) (axv:ax-map-of (axv:kw "method") (axv:make-ax-str "execute_get") (axv:kw "module") (axv:make-ax-str "raft_data_plane") (axv:kw "owner") (axv:make-ax-str "ReplicatedShardRequestHandler") (axv:kw "is_current_leader") (axv:make-ax-int 1) (axv:kw "get") (axv:make-ax-int 2)))))
    (is (clj-= (axv:make-ax-str "REQ-M3-READ-001/quorum-before-get") (violated (axv:make-ax-str "structure") t-row)))
    (is (clj-= (axv:make-ax-str "REQ-M3-READ-001/quorum-before-get") (violated (axv:make-ax-str "structure") (clj-assoc t-row (axv:kw "ensure_linearizable") (axv:make-ax-int 3)))))))

(deftest invalid-replies
  (let* ((valid (axv:ax-map-of (axv:kw "leader-target") axv:+true+ (axv:kw "reachable-count") (axv:make-ax-int 2) (axv:kw "correct-shard") axv:+true+ (axv:kw "target") (axv:make-ax-int 1) (axv:kw "leader") (axv:make-ax-int 1) (axv:kw "reachable") (axv:ax-set-of (axv:make-ax-int 1) (axv:make-ax-int 2)) (axv:kw "logged") (axv:ax-set-of (axv:make-ax-int 1) (axv:make-ax-int 2)) (axv:kw "ack") axv:+true+ (axv:kw "read-served") axv:+true+ (axv:kw "read-value") (axv:make-ax-str "committed") (axv:kw "applied-value") (axv:make-ax-str "committed") (axv:kw "write-wrong-shard") axv:+false+ (axv:kw "read-wrong-shard") axv:+false+)))
    (is (clj-= (axv:make-ax-str "REQ-CONS-005/minority") (violated (axv:make-ax-str "requests") (clj-assoc valid (axv:kw "reachable") (axv:ax-set-of (axv:make-ax-int 1)) (axv:kw "reachable-count") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-DUR-005/reopened-wal-quorum") (violated (axv:make-ax-str "requests") (clj-assoc valid (axv:kw "logged") (axv:ax-set-of (axv:make-ax-int 1) (axv:make-ax-int 7) (axv:make-ax-int 8))))))
    (is (clj-= (axv:make-ax-str "REQ-M3-WRITE-004/local-apply") (violated (axv:make-ax-str "requests") (clj-assoc valid (axv:kw "applied-value") (axv:make-ax-str "")))))
    (is (clj-= (axv:make-ax-str "REQ-CONS-001/read-after-write") (violated (axv:make-ax-str "requests") (clj-assoc valid (axv:kw "read-value") (axv:make-ax-str "old")))))
    (is (clj-= (axv:make-ax-str "REQ-M3-READ-003/authoritative") (violated (axv:make-ax-str "requests") (clj-assoc valid (axv:kw "ack") axv:+false+ (axv:kw "leader-target") axv:+false+ (axv:kw "leader") (axv:make-ax-int 2)))))))

(deftest snapshot-counterexamples
  (let* ((t-row (axv:ax-map-of (axv:kw "index") (axv:make-ax-int 5) (axv:kw "term") (axv:make-ax-int 3) (axv:kw "matching-meta") axv:+true+ (axv:kw "same-value") axv:+false+ (axv:kw "fits") axv:+true+ (axv:kw "live") (axv:make-ax-str "current") (axv:kw "previous") (axv:make-ax-str "prior") (axv:kw "proposed") (axv:make-ax-str "old") (axv:kw "after") (axv:make-ax-str "old") (axv:kw "reopened") (axv:make-ax-str "old") (axv:kw "installed") axv:+true+ (axv:kw "pointer-unchanged") axv:+false+)))
    (is (clj-= (axv:make-ax-str "REQ-M5-SNAP-003/monotonic") (violated (axv:make-ax-str "snapshot") t-row)))
    (is (clj-= (axv:make-ax-str "REQ-M5-SNAP-003/reject") (violated (axv:make-ax-str "snapshot") (clj-assoc t-row (axv:kw "installed") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-M5-SNAP-006/limit") (violated (axv:make-ax-str "snapshot") (clj-assoc t-row (axv:kw "fits") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DUR-003/installed-reopen") (violated (axv:make-ax-str "snapshot") (clj-assoc t-row (axv:kw "index") (axv:make-ax-int 7) (axv:kw "reopened") (axv:make-ax-str "different")))))))

(deftest append-paths
  (let* ((t-spec (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/structure.edn"))))
         (shared (clj-merge (clj-zipmap (clj-keys (clj-kw-get (axv:kw "observations") t-spec)) (clj-repeat (axv:make-ax-int 0))) (axv:ax-map-of (axv:kw "method") (axv:make-ax-str "append") (axv:kw "module") (axv:make-ax-str "raft_storage") (axv:kw "owner") (axv:make-ax-str "HomeKvRaftLogStore") (axv:kw "wal-write") (axv:make-ax-int 1) (axv:kw "wal-sync") (axv:make-ax-int 2) (axv:kw "wal-sync-next") (axv:make-ax-int 3) (axv:kw "wal-meta") (axv:make-ax-int 4) (axv:kw "meta-write") (axv:make-ax-int 2) (axv:kw "meta-sync") (axv:make-ax-int 3) (axv:kw "meta-rename") (axv:make-ax-int 4) (axv:kw "meta-dir-sync") (axv:make-ax-int 5))))
         (direct (clj-assoc shared (axv:kw "append_entries") (axv:make-ax-int 3) (axv:kw "last-success") (axv:make-ax-int 5)))
         (batch (clj-assoc shared (axv:kw "submit_append_async") (axv:make-ax-int 3) (axv:kw "deferred") (axv:make-ax-int 3) (axv:kw "enqueue") (axv:make-ax-int 1) (axv:kw "driver") (axv:make-ax-int 2) (axv:kw "run-loop") (axv:make-ax-int 1) (axv:kw "flush") (axv:make-ax-int 1) (axv:kw "batch-callback") (axv:make-ax-int 5) (axv:kw "batch-reply") (axv:make-ax-int 6))))
    (dolist (t-row (to-cl-list (axv:ax-vec-of direct batch))) (progn (is (clj-= (axv:kw "defer") (clj-kw-get (axv:kw "result") (axrel:check t-spec (axv:ax-vec-of t-row))))) (dolist (field (to-cl-list (axv:ax-vec-of (axv:kw "wal-write") (axv:kw "wal-sync") (axv:kw "wal-sync-next")))) (progn (is (clj-= (axv:make-ax-str "REQ-M5-BASE-002/flush-before-publication") (violated (axv:make-ax-str "structure") (clj-assoc t-row field (axv:make-ax-int 0))))))) (is (clj-= (axv:make-ax-str "REQ-M5-WAL-002/atomic-metadata") (violated (axv:make-ax-str "structure") (clj-assoc t-row (axv:kw "meta-dir-sync") (axv:make-ax-int 2)))))))
    (dolist (t-row (to-cl-list (axv:ax-vec-of (clj-assoc direct (axv:kw "last-success") (axv:make-ax-int 2)) (clj-assoc batch (axv:kw "batch-callback") (axv:make-ax-int 3)) (clj-assoc batch (axv:kw "batch-reply") (axv:make-ax-int 4)) (clj-assoc batch (axv:kw "last-success") (axv:make-ax-int 1)) (clj-assoc batch (axv:kw "driver") (axv:make-ax-int 0)) (clj-assoc batch (axv:kw "deferred") (axv:make-ax-int 0)) (clj-assoc batch (axv:kw "flush") (axv:make-ax-int 0))))) (progn (is (clj-= (axv:make-ax-str "REQ-M3-DUR-002/append-callback-sites") (violated (axv:make-ax-str "structure") t-row)))))))

(deftest wal-failure-atomicity
  (let* ((t-spec (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/wal.edn"))))
         (t-rows (clj-vec (mapcan (lambda (fault) (mapcan (lambda (width) (let* ((ok (clj-= (axv:make-ax-str "none") fault)) (after (if (clj-truthy ok) (axv:make-ax-str "ab") (axv:make-ax-str "a")))) (list (axv:ax-map-of (axv:kw "fault") fault (axv:kw "width") width (axv:kw "prior") (axv:make-ax-str "a") (axv:kw "before") (axv:make-ax-str "a") (axv:kw "proposed") (axv:make-ax-str "ab") (axv:kw "accepted") ok (axv:kw "live") after (axv:kw "reopened") after (axv:kw "failed-tail-visible") axv:+false+)))) (to-cl-list (axv:ax-vec-of (axv:make-ax-int 1) (axv:make-ax-int 3))))) (to-cl-list (axv:ax-vec-of (axv:make-ax-str "none") (axv:make-ax-str "write") (axv:make-ax-str "sync") (axv:make-ax-str "metadata")))))))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:make-ax-str "REQ-M5-WAL-005/retry-after-rollback")
               (violated (axv:make-ax-str "wal")
                         (clj-assoc (clj-first t-rows) (axv:kw "failed-tail-visible") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/persisted-prefix") (violated (axv:make-ax-str "wal") (clj-assoc (clj-first t-rows) (axv:kw "before") (axv:make-ax-str "")))))
    (is (clj-= (axv:make-ax-str "REQ-M5-WAL-004/complete-append") (violated (axv:make-ax-str "wal") (clj-assoc (clj-first t-rows) (axv:kw "reopened") (axv:make-ax-str "a")))))
    (dolist (t-row (to-cl-list (clj-remove (axv:kw "accepted") t-rows))) (progn (is (clj-= (axv:make-ax-str "REQ-M3-DUR-002/append-outcome") (violated (axv:make-ax-str "wal") (clj-assoc t-row (axv:kw "accepted") axv:+true+)))) (dolist (field (to-cl-list (axv:ax-vec-of (axv:kw "live") (axv:kw "reopened")))) (progn (is (clj-= (axv:make-ax-str "REQ-M5-WAL-005/no-unacknowledged-suffix") (violated (axv:make-ax-str "wal") (clj-assoc t-row field (axv:make-ax-str "ab")))))))))))

(deftest snapshot-structure-and-lifecycle
  (let* ((zero-structure (axv:ax-map-of (axv:kw "method") (axv:make-ax-str "build_snapshot") (axv:kw "module") (axv:make-ax-str "raft") (axv:kw "owner") (axv:make-ax-str "HomeKvSnapshotBuilder") (axv:kw "is_current_leader") (axv:make-ax-int 0) (axv:kw "ensure_linearizable") (axv:make-ax-int 0) (axv:kw "get") (axv:make-ax-int 0) (axv:kw "client_write") (axv:make-ax-int 0) (axv:kw "apply") (axv:make-ax-int 0) (axv:kw "append_entries") (axv:make-ax-int 0) (axv:kw "submit_append_async") (axv:make-ax-int 0) (axv:kw "decode_snapshot") (axv:make-ax-int 0) (axv:kw "cross_check_snapshot") (axv:make-ax-int 0) (axv:kw "persist_snapshot") (axv:make-ax-int 0) (axv:kw "write_all") (axv:make-ax-int 0) (axv:kw "sync_all") (axv:make-ax-int 0) (axv:kw "rename") (axv:make-ax-int 0) (axv:kw "last-sync_all") (axv:make-ax-int 0) (axv:kw "last-decode_snapshot") (axv:make-ax-int 0) (axv:kw "last-success") (axv:make-ax-int 0) (axv:kw "deferred") (axv:make-ax-int 0) (axv:kw "enqueue") (axv:make-ax-int 0) (axv:kw "driver") (axv:make-ax-int 0) (axv:kw "run-loop") (axv:make-ax-int 0) (axv:kw "flush") (axv:make-ax-int 0) (axv:kw "wal-write") (axv:make-ax-int 0) (axv:kw "wal-sync") (axv:make-ax-int 0) (axv:kw "wal-sync-next") (axv:make-ax-int 0) (axv:kw "wal-meta") (axv:make-ax-int 0) (axv:kw "batch-callback") (axv:make-ax-int 0) (axv:kw "batch-reply") (axv:make-ax-int 0) (axv:kw "meta-write") (axv:make-ax-int 0) (axv:kw "meta-sync") (axv:make-ax-int 0) (axv:kw "meta-rename") (axv:make-ax-int 0) (axv:kw "meta-dir-sync") (axv:make-ax-int 0)))
         (persist-ok (clj-assoc zero-structure (axv:kw "method") (axv:make-ax-str "persist_snapshot") (axv:kw "owner") (axv:make-ax-str "HomeKvStateMachine") (axv:kw "write_all") (axv:make-ax-int 10) (axv:kw "sync_all") (axv:make-ax-int 20) (axv:kw "last-decode_snapshot") (axv:make-ax-int 30) (axv:kw "rename") (axv:make-ax-int 40) (axv:kw "last-sync_all") (axv:make-ax-int 50)))
         (t-spec (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/snapshot_lifecycle.edn"))))
         (t-rows (clj-vec (mapcan (lambda (op) (mapcan (lambda (fault) (let* ((ok (clj-= (axv:make-ax-str "none") fault)) (before-live (if (clj-truthy (clj-= op (axv:make-ax-str "build"))) (axv:make-ax-str "2:v2") (axv:make-ax-str "1:v1"))) (live-snap (if (clj-truthy ok) (axv:make-ax-str "2:v2") (axv:make-ax-str "1:v1"))) (live-applied (if (clj-truthy ok) (axv:make-ax-str "2:v2") before-live)) (reopened (if (clj-truthy (clj-or ok (clj-= fault (axv:make-ax-str "after-rename")))) (axv:make-ax-str "2:v2") (axv:make-ax-str "1:v1")))) (list (axv:ax-map-of (axv:kw "op") op (axv:kw "fault") fault (axv:kw "prior") (axv:make-ax-str "1:v1") (axv:kw "before-live") before-live (axv:kw "target") (axv:make-ax-str "2:v2") (axv:kw "accepted") ok (axv:kw "live-snap") live-snap (axv:kw "live-applied") live-applied (axv:kw "reopened-snap") reopened (axv:kw "reopened-applied") reopened)))) (to-cl-list (axv:ax-vec-of (axv:make-ax-str "none") (axv:make-ax-str "stage-write") (axv:make-ax-str "before-rename") (axv:make-ax-str "staged-corrupt") (axv:make-ax-str "after-rename"))))) (to-cl-list (axv:ax-vec-of (axv:make-ax-str "build") (axv:make-ax-str "install"))))))
         (build-err (clj-nth t-rows (axv:make-ax-int 1)))
         (install-err (clj-nth t-rows (axv:make-ax-int 6)))
         (build-after (clj-nth t-rows (axv:make-ax-int 4))))
    (is (clj-= (axv:make-ax-str "REQ-M5-SNAP-001/builder") (violated (axv:make-ax-str "structure") (clj-assoc zero-structure (axv:kw "persist_snapshot") (axv:make-ax-int 8)))))
    (is (clj-= (axv:make-ax-str "REQ-M5-SNAP-001/persistence-order") (violated (axv:make-ax-str "structure") (clj-assoc persist-ok (axv:kw "last-decode_snapshot") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-M5-SNAP-001/persistence-order") (violated (axv:make-ax-str "structure") (clj-assoc persist-ok (axv:kw "last-decode_snapshot") (axv:make-ax-int 45)))))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:make-ax-str "control/distinct-states") (violated (axv:make-ax-str "snapshot_lifecycle") (clj-assoc (clj-first t-rows) (axv:kw "target") (axv:make-ax-str "1:v1")))))
    (is (clj-= (axv:make-ax-str "REQ-M5-SNAP-001/crash-outcome") (violated (axv:make-ax-str "snapshot_lifecycle") (clj-assoc build-err (axv:kw "accepted") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-M5-SNAP-001/complete-advance") (violated (axv:make-ax-str "snapshot_lifecycle") (clj-assoc (clj-first t-rows) (axv:kw "reopened-snap") (axv:make-ax-str "1:v1")))))
    (is (clj-= (axv:make-ax-str "REQ-M5-SNAP-001/no-pointer-advance-on-error") (violated (axv:make-ax-str "snapshot_lifecycle") (clj-assoc build-after (axv:kw "live-snap") (axv:make-ax-str "2:v2")))))
    (is (clj-= (axv:make-ax-str "REQ-M5-SNAP-001/no-pointer-advance-on-error") (violated (axv:make-ax-str "snapshot_lifecycle") (clj-assoc install-err (axv:kw "live-applied") (axv:make-ax-str "2:v2")))))
    (is (clj-= (axv:make-ax-str "REQ-M5-SNAP-001/pre-rename-preserves-prior") (violated (axv:make-ax-str "snapshot_lifecycle") (clj-assoc build-err (axv:kw "reopened-snap") (axv:make-ax-str "2:v2")))))
    (is (clj-= (axv:make-ax-str "REQ-M5-SNAP-001/no-torn-state-after-rename") (violated (axv:make-ax-str "snapshot_lifecycle") (clj-assoc build-after (axv:kw "reopened-applied") (axv:make-ax-str "2:v1")))))))

(deftest corruption-discrimination-and-isolation
  (let* ((t-spec (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/corruption.edn"))))
         (t-rows (clj-vec (mapcan (lambda (surface) (mapcan (lambda (fault) (let* ((expected (if (clj-truthy (clj-= surface (axv:make-ax-str "snapshot"))) (axv:make-ax-str "2:v1,v2") (axv:make-ax-str "1..14"))) (torn-p (clj-and (clj-= surface (axv:make-ax-str "wal-newest")) (clj-= fault (axv:make-ax-str "torn-tail")))) (opened (clj-or (clj-= fault (axv:make-ax-str "none")) torn-p)) (recovered (if (clj-truthy opened) expected (axv:make-ax-str "error")))) (list (axv:ax-map-of (axv:kw "surface") surface (axv:kw "fault") fault (axv:kw "expected") expected (axv:kw "opened") opened (axv:kw "truncated") torn-p (axv:kw "recovered") recovered (axv:kw "sibling-ok") axv:+true+)))) (to-cl-list (axv:ax-vec-of (axv:make-ax-str "none") (axv:make-ax-str "bitflip") (axv:make-ax-str "trunc-acked") (axv:make-ax-str "structural") (axv:make-ax-str "torn-tail"))))) (to-cl-list (axv:ax-vec-of (axv:make-ax-str "wal-sealed") (axv:make-ax-str "wal-newest") (axv:make-ax-str "meta") (axv:make-ax-str "snapshot"))))))
         (healthy (clj-first t-rows))
         (sealed-torn (clj-nth t-rows (axv:make-ax-int 4)))
         (newest-torn (clj-nth t-rows (axv:make-ax-int 9))))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:make-ax-str "control/nonempty-fixture") (violated (axv:make-ax-str "corruption") (clj-assoc healthy (axv:kw "expected") (axv:make-ax-str "")))))
    (is (clj-= (axv:make-ax-str "REQ-M5-COR-003/truncatable-only-at-newest-wal-tail") (violated (axv:make-ax-str "corruption") (clj-assoc sealed-torn (axv:kw "opened") axv:+true+ (axv:kw "recovered") (axv:make-ax-str "1..14")))))
    (is (clj-= (axv:make-ax-str "REQ-M5-WAL-005/torn-tail-truncation-recorded") (violated (axv:make-ax-str "corruption") (clj-assoc newest-torn (axv:kw "truncated") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-M5-COR-002/fail-closed-no-partial-state") (violated (axv:make-ax-str "corruption") (clj-assoc sealed-torn (axv:kw "recovered") (axv:make-ax-str "12..14")))))
    (is (clj-= (axv:make-ax-str "REQ-M5-REC-003/exact-prefix-recovery") (violated (axv:make-ax-str "corruption") (clj-assoc newest-torn (axv:kw "recovered") (axv:make-ax-str "1..13")))))
    (is (clj-= (axv:make-ax-str "REQ-M5-COR-002/sibling-isolation") (violated (axv:make-ax-str "corruption") (clj-assoc healthy (axv:kw "sibling-ok") axv:+false+))))))

(deftest recovery-ops-read-only-and-classification
  (let* ((t-spec (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/recovery_ops.edn"))))
         (scenarios (axv:ax-vec-of (axv:make-ax-str "healthy") (axv:make-ax-str "orphan-staging") (axv:make-ax-str "torn-tail") (axv:make-ax-str "trunc-acked") (axv:make-ax-str "bitflip-sealed") (axv:make-ax-str "missing-segment") (axv:make-ax-str "corrupt-meta")))
         (t-rows (clj-vec (mapcan (lambda (purge) (mapcan (lambda (scenario) (let* ((expected (if (clj-truthy (clj-= purge (axv:make-ax-str "purged"))) (axv:make-ax-int 18) (axv:make-ax-int 24))) (status (let ((case-val scenario)) (cond ((or (axv:ax-equal case-val (axv:make-ax-str "healthy")) (axv:ax-equal case-val (axv:make-ax-str "orphan-staging"))) (axv:make-ax-str "ok")) ((axv:ax-equal case-val (axv:make-ax-str "torn-tail")) (axv:make-ax-str "torn_tail")) (t (axv:make-ax-str "corrupt"))))) (opened (clj-not= status (axv:make-ax-str "corrupt"))) (recovered (if (clj-truthy opened) expected (axv:make-ax-int 0)))) (list (axv:ax-map-of (axv:kw "purge") purge (axv:kw "scenario") scenario (axv:kw "read-only") axv:+true+ (axv:kw "inspect-status") status (axv:kw "has-torn-candidate") (clj-= scenario (axv:make-ax-str "torn-tail")) (axv:kw "has-corrupt-finding") (clj-= status (axv:make-ax-str "corrupt")) (axv:kw "orphan-reported") (clj-= scenario (axv:make-ax-str "orphan-staging")) (axv:kw "opened") opened (axv:kw "expected-records") expected (axv:kw "recovered-records") recovered (axv:kw "exact-prefix") opened (axv:kw "metrics-fixed") axv:+true+)))) (to-cl-list scenarios))) (to-cl-list (axv:ax-vec-of (axv:make-ax-str "none") (axv:make-ax-str "purged"))))))
         (healthy (clj-first t-rows))
         (orphan (clj-nth t-rows (axv:make-ax-int 1)))
         (torn (clj-nth t-rows (axv:make-ax-int 2)))
         (bitflip-sealed (clj-nth t-rows (axv:make-ax-int 4)))
         (missing (clj-nth t-rows (axv:make-ax-int 5)))
         (corrupt-meta (clj-nth t-rows (axv:make-ax-int 6))))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:make-ax-str "control/nonempty-fixture") (violated (axv:make-ax-str "recovery_ops") (clj-assoc healthy (axv:kw "expected-records") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-M5-OPS-001/inspect-never-mutates-disk") (violated (axv:make-ax-str "recovery_ops") (clj-assoc healthy (axv:kw "read-only") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-M5-OPS-002/status-classification") (violated (axv:make-ax-str "recovery_ops") (clj-assoc healthy (axv:kw "inspect-status") (axv:make-ax-str "corrupt")))))
    (is (clj-= (axv:make-ax-str "REQ-M5-OPS-002/status-classification") (violated (axv:make-ax-str "recovery_ops") (clj-assoc torn (axv:kw "inspect-status") (axv:make-ax-str "ok")))))
    (is (clj-= (axv:make-ax-str "REQ-M5-OPS-002/status-classification") (violated (axv:make-ax-str "recovery_ops") (clj-assoc bitflip-sealed (axv:kw "inspect-status") (axv:make-ax-str "torn_tail")))))
    (is (clj-= (axv:make-ax-str "REQ-M5-OPS-002/torn-tail-distinct-from-corruption") (violated (axv:make-ax-str "recovery_ops") (clj-assoc torn (axv:kw "has-torn-candidate") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-M5-OPS-002/torn-tail-distinct-from-corruption") (violated (axv:make-ax-str "recovery_ops") (clj-assoc corrupt-meta (axv:kw "has-corrupt-finding") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-M5-OPS-001/orphan-and-staging-reported") (violated (axv:make-ax-str "recovery_ops") (clj-assoc orphan (axv:kw "orphan-reported") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-M5-OPS-002/verify-matches-open-admission") (violated (axv:make-ax-str "recovery_ops") (clj-assoc missing (axv:kw "opened") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-M5-REC-001/bounded-post-purge-replay") (violated (axv:make-ax-str "recovery_ops") (clj-assoc healthy (axv:kw "recovered-records") (axv:make-ax-int 19)))))
    (is (clj-= (axv:make-ax-str "REQ-M5-REC-001/bounded-post-purge-replay") (violated (axv:make-ax-str "recovery_ops") (clj-assoc healthy (axv:kw "exact-prefix") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-M5-OPS-003/bounded-metrics-cardinality") (violated (axv:make-ax-str "recovery_ops") (clj-assoc healthy (axv:kw "metrics-fixed") axv:+false+))))))

(deftest data-model-contracts
  (let* ((t-spec (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/data_model.edn"))))
         (initials (axv:ax-vec-of (axv:make-ax-str "absent") (axv:make-ax-str "bytes-text") (axv:make-ax-str "bytes-int") (axv:make-ax-str "int64") (axv:make-ax-str "hash") (axv:make-ax-str "zset")))
         (ops (axv:ax-vec-of (axv:make-ax-str "set-nx") (axv:make-ax-str "cas-ver-mismatch") (axv:make-ax-str "incr") (axv:make-ax-str "hset") (axv:make-ax-str "zadd-gt-ch") (axv:make-ax-str "dedup-retry")))
         (t-rows (clj-vec (mapcan (lambda (initial) (mapcan (lambda (op) (let* ((before-live (clj-not= initial (axv:make-ax-str "absent"))) (before-version (if (clj-truthy before-live) (axv:make-ax-int 1) (axv:make-ax-int 0))) (before-digest (clj-str (axv:make-ax-str "init-") initial)) (status (let ((case-val op)) (cond ((axv:ax-equal case-val (axv:make-ax-str "set-nx")) (if (clj-truthy (clj-= initial (axv:make-ax-str "absent"))) (axv:make-ax-str "applied") (axv:make-ax-str "cas-rejected"))) ((axv:ax-equal case-val (axv:make-ax-str "cas-ver-mismatch")) (axv:make-ax-str "cas-rejected")) ((axv:ax-equal case-val (axv:make-ax-str "incr")) (if (clj-truthy (clj-set-call (axv:ax-set-of (axv:make-ax-str "absent") (axv:make-ax-str "bytes-int") (axv:make-ax-str "int64")) initial)) (axv:make-ax-str "applied") (axv:make-ax-str "wrong-type"))) ((axv:ax-equal case-val (axv:make-ax-str "hset")) (if (clj-truthy (clj-set-call (axv:ax-set-of (axv:make-ax-str "absent") (axv:make-ax-str "hash")) initial)) (axv:make-ax-str "applied") (axv:make-ax-str "wrong-type"))) ((axv:ax-equal case-val (axv:make-ax-str "zadd-gt-ch")) (if (clj-truthy (clj-set-call (axv:ax-set-of (axv:make-ax-str "absent") (axv:make-ax-str "zset")) initial)) (axv:make-ax-str "applied") (axv:make-ax-str "wrong-type"))) ((axv:ax-equal case-val (axv:make-ax-str "dedup-retry")) (axv:make-ax-str "applied")) (t (error "No matching case clause"))))) (applied-p (clj-= status (axv:make-ax-str "applied"))) (after-live (clj-or before-live applied-p)) (after-version (if (clj-truthy applied-p) (clj-inc before-version) before-version)) (after-digest (if (clj-truthy applied-p) (clj-str (axv:make-ax-str "after-") initial (axv:make-ax-str "-") op) before-digest)) (retry-p (clj-= op (axv:make-ax-str "dedup-retry"))) (outcome (clj-str (axv:make-ax-str "res-") initial (axv:make-ax-str "-") op)) (bytes (let ((case-val initial)) (cond ((axv:ax-equal case-val (axv:make-ax-str "absent")) (axv:make-ax-int 0)) ((axv:ax-equal case-val (axv:make-ax-str "bytes-text")) (axv:make-ax-int 6)) ((axv:ax-equal case-val (axv:make-ax-str "bytes-int")) (axv:make-ax-int 3)) ((axv:ax-equal case-val (axv:make-ax-str "int64")) (axv:make-ax-int 9)) ((axv:ax-equal case-val (axv:make-ax-str "hash")) (axv:make-ax-int 5)) ((axv:ax-equal case-val (axv:make-ax-str "zset")) (axv:make-ax-int 21)) (t (error "No matching case clause")))))) (list (axv:ax-map-of (axv:kw "initial") initial (axv:kw "op") op (axv:kw "before-live") before-live (axv:kw "before-version") before-version (axv:kw "before-digest") before-digest (axv:kw "status") status (axv:kw "outcome") outcome (axv:kw "after-live") after-live (axv:kw "after-version") after-version (axv:kw "after-digest") after-digest (axv:kw "retry-outcome") (if (clj-truthy retry-p) outcome (axv:make-ax-str "none")) (axv:kw "retry-version") after-version (axv:kw "retry-digest") (if (clj-truthy retry-p) after-digest (axv:make-ax-str "none")) (axv:kw "final-digest") after-digest (axv:kw "replay-digest") after-digest (axv:kw "dedup-hits") (if (clj-truthy retry-p) (axv:make-ax-int 1) (axv:make-ax-int 0)) (axv:kw "logical-bytes") bytes (axv:kw "metrics-logical-bytes") bytes (axv:kw "expected-bytes") bytes (axv:kw "structural-ok") axv:+true+)))) (to-cl-list ops))) (to-cl-list initials))))
         (t-find-row (lambda (initial op) (clj-first (clj-filter (lambda (%) (clj-and (clj-= (clj-kw-get (axv:kw "initial") %) initial) (clj-= (clj-kw-get (axv:kw "op") %) op))) t-rows))))
         (absent-set-nx (funcall t-find-row (axv:make-ax-str "absent") (axv:make-ax-str "set-nx")))
         (int64-set-nx (funcall t-find-row (axv:make-ax-str "int64") (axv:make-ax-str "set-nx")))
         (int64-cas-mismatch (funcall t-find-row (axv:make-ax-str "int64") (axv:make-ax-str "cas-ver-mismatch")))
         (bytes-int-incr (funcall t-find-row (axv:make-ax-str "bytes-int") (axv:make-ax-str "incr")))
         (int64-incr (funcall t-find-row (axv:make-ax-str "int64") (axv:make-ax-str "incr")))
         (hash-incr (funcall t-find-row (axv:make-ax-str "hash") (axv:make-ax-str "incr")))
         (dedup-hash (funcall t-find-row (axv:make-ax-str "hash") (axv:make-ax-str "dedup-retry"))))
    (is (clj-= (axv:make-ax-int 36) (clj-count t-rows)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:make-ax-str "control/initial-fixture") (violated (axv:make-ax-str "data_model") (clj-assoc int64-incr (axv:kw "before-version") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-001/live-version") (violated (axv:make-ax-str "data_model") (clj-assoc absent-set-nx (axv:kw "after-version") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-001/live-version") (violated (axv:make-ax-str "data_model") (clj-assoc int64-incr (axv:kw "after-version") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-001/live-version") (violated (axv:make-ax-str "data_model") (clj-assoc int64-incr (axv:kw "after-digest") (clj-kw-get (axv:kw "before-digest") int64-incr)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-001/failed-op-preservation") (violated (axv:make-ax-str "data_model") (clj-assoc int64-cas-mismatch (axv:kw "after-version") (axv:make-ax-int 2)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-001/failed-op-preservation") (violated (axv:make-ax-str "data_model") (clj-assoc hash-incr (axv:kw "after-digest") (axv:make-ax-str "mutated")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-CAS-004/precondition-outcome") (violated (axv:make-ax-str "data_model") (clj-assoc int64-set-nx (axv:kw "status") (axv:make-ax-str "applied") (axv:kw "after-version") (axv:make-ax-int 2) (axv:kw "after-digest") (axv:make-ax-str "mutated")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-CAS-004/precondition-outcome") (violated (axv:make-ax-str "data_model") (clj-assoc int64-cas-mismatch (axv:kw "status") (axv:make-ax-str "applied") (axv:kw "after-version") (axv:make-ax-int 2) (axv:kw "after-digest") (axv:make-ax-str "mutated")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-002/wrong-type-isolation") (violated (axv:make-ax-str "data_model") (clj-assoc hash-incr (axv:kw "status") (axv:make-ax-str "applied") (axv:kw "after-version") (axv:make-ax-int 2) (axv:kw "after-digest") (axv:make-ax-str "mutated")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-002/wrong-type-isolation") (violated (axv:make-ax-str "data_model") (clj-assoc bytes-int-incr (axv:kw "status") (axv:make-ax-str "wrong-type") (axv:kw "after-version") (axv:make-ax-int 1) (axv:kw "after-digest") (clj-kw-get (axv:kw "before-digest") bytes-int-incr)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-002/wrong-type-isolation") (violated (axv:make-ax-str "data_model") (clj-assoc dedup-hash (axv:kw "status") (axv:make-ax-str "wrong-type") (axv:kw "after-version") (axv:make-ax-int 1) (axv:kw "after-digest") (clj-kw-get (axv:kw "before-digest") dedup-hash)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-005/logical-bytes-and-structural") (violated (axv:make-ax-str "data_model") (clj-assoc int64-incr (axv:kw "structural-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-005/logical-bytes-and-structural") (violated (axv:make-ax-str "data_model") (clj-assoc int64-incr (axv:kw "logical-bytes") (axv:make-ax-int 999)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-005/logical-bytes-and-structural") (violated (axv:make-ax-str "data_model") (clj-assoc int64-incr (axv:kw "metrics-logical-bytes") (axv:make-ax-int 999)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-006/deterministic-replay") (violated (axv:make-ax-str "data_model") (clj-assoc int64-incr (axv:kw "replay-digest") (axv:make-ax-str "diverged")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-003/duplicate-token-replay") (violated (axv:make-ax-str "data_model") (clj-assoc dedup-hash (axv:kw "retry-outcome") (axv:make-ax-str "different")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-003/duplicate-token-replay") (violated (axv:make-ax-str "data_model") (clj-assoc dedup-hash (axv:kw "retry-digest") (axv:make-ax-str "changed")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-003/duplicate-token-replay") (violated (axv:make-ax-str "data_model") (clj-assoc dedup-hash (axv:kw "dedup-hits") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-003/duplicate-token-replay") (violated (axv:make-ax-str "data_model") (clj-assoc int64-incr (axv:kw "dedup-hits") (axv:make-ax-int 1)))))))

(deftest local-shard-contracts
  (let* ((t-spec (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/shard_engine.edn"))))
         (routes (axv:ax-vec-of (axv:make-ax-str "owned") (axv:make-ax-str "wrong-shard")))
         (ops (axv:ax-vec-of (axv:make-ax-str "put-get-legacy") (axv:make-ax-str "cas-if-absent") (axv:make-ax-str "incr") (axv:make-ax-str "hset-hdel-empty") (axv:make-ax-str "ttl-expire-simclock") (axv:make-ax-str "dedup-retry")))
         (t-rows (clj-vec (mapcan (lambda (route) (mapcan (lambda (op) (let* ((owned-p (clj-= route (axv:make-ax-str "owned"))) (before-mut (if (clj-truthy owned-p) (axv:make-ax-int 0) (axv:make-ax-int 1))) (after-mut (if (clj-truthy owned-p) (if (clj-truthy (clj-= op (axv:make-ax-str "hset-hdel-empty"))) (axv:make-ax-int 2) (axv:make-ax-int 1)) (axv:make-ax-int 1))) (before-dig (clj-str (axv:make-ax-str "before-") route (axv:make-ax-str "-") op)) (after-dig (if (clj-truthy owned-p) (clj-str (axv:make-ax-str "after-") op) before-dig)) (secondary (if (clj-truthy owned-p) (let ((case-val op)) (cond ((axv:ax-equal case-val (axv:make-ax-str "put-get-legacy")) (axv:make-ax-str "found")) ((axv:ax-equal case-val (axv:make-ax-str "hset-hdel-empty")) (axv:make-ax-str "emptied")) ((axv:ax-equal case-val (axv:make-ax-str "ttl-expire-simclock")) (axv:make-ax-str "expired")) ((axv:ax-equal case-val (axv:make-ax-str "dedup-retry")) (axv:make-ax-str "replayed")) (t (axv:make-ax-str "none")))) (if (clj-truthy (clj-set-call (axv:ax-set-of (axv:make-ax-str "cas-if-absent") (axv:make-ax-str "incr")) op)) (axv:make-ax-str "none") (axv:make-ax-str "wrong-shard")))) (empty-end-p (clj-and owned-p (clj-set-call (axv:ax-set-of (axv:make-ax-str "hset-hdel-empty") (axv:make-ax-str "ttl-expire-simclock")) op))) (keys-count (if (clj-truthy empty-end-p) (axv:make-ax-int 0) (axv:make-ax-int 1))) (bytes (if (clj-truthy empty-end-p) (axv:make-ax-int 0) (axv:make-ax-int 24)))) (list (axv:ax-map-of (axv:kw "route") route (axv:kw "op") op (axv:kw "status") (if (clj-truthy owned-p) (axv:make-ax-str "applied") (axv:make-ax-str "wrong-shard")) (axv:kw "secondary-status") secondary (axv:kw "wrong-shard-rejected") (clj-not owned-p) (axv:kw "before-mutations") before-mut (axv:kw "after-mutations") after-mut (axv:kw "before-digest") before-dig (axv:kw "after-digest") after-dig (axv:kw "replay-digest") after-dig (axv:kw "shard-key-count") keys-count (axv:kw "v2-type-sum") keys-count (axv:kw "shard-logical-bytes") bytes (axv:kw "v2-logical-bytes") bytes (axv:kw "expected-bytes") bytes (axv:kw "empty-metrics-keys") (axv:make-ax-int 22) (axv:kw "after-metrics-keys") (axv:make-ax-int 22) (axv:kw "metrics-keys-match") axv:+true+ (axv:kw "cas-succeeded") (if (clj-truthy (clj-and owned-p (clj-= op (axv:make-ax-str "cas-if-absent")))) (axv:make-ax-int 1) (axv:make-ax-int 0)) (axv:kw "active-expirations") (if (clj-truthy (clj-and owned-p (clj-= op (axv:make-ax-str "ttl-expire-simclock")))) (axv:make-ax-int 1) (axv:make-ax-int 0)) (axv:kw "dedup-hits") (if (clj-truthy (clj-and owned-p (clj-= op (axv:make-ax-str "dedup-retry")))) (axv:make-ax-int 1) (axv:make-ax-int 0)))))) (to-cl-list ops))) (to-cl-list routes))))
         (t-find-row (lambda (route op) (clj-first (clj-filter (lambda (%) (clj-and (clj-= (clj-kw-get (axv:kw "route") %) route) (clj-= (clj-kw-get (axv:kw "op") %) op))) t-rows))))
         (owned-legacy (funcall t-find-row (axv:make-ax-str "owned") (axv:make-ax-str "put-get-legacy")))
         (owned-cas (funcall t-find-row (axv:make-ax-str "owned") (axv:make-ax-str "cas-if-absent")))
         (owned-incr (funcall t-find-row (axv:make-ax-str "owned") (axv:make-ax-str "incr")))
         (owned-hdel (funcall t-find-row (axv:make-ax-str "owned") (axv:make-ax-str "hset-hdel-empty")))
         (owned-ttl (funcall t-find-row (axv:make-ax-str "owned") (axv:make-ax-str "ttl-expire-simclock")))
         (owned-dedup (funcall t-find-row (axv:make-ax-str "owned") (axv:make-ax-str "dedup-retry")))
         (wrong-incr (funcall t-find-row (axv:make-ax-str "wrong-shard") (axv:make-ax-str "incr")))
         (wrong-ttl (funcall t-find-row (axv:make-ax-str "wrong-shard") (axv:make-ax-str "ttl-expire-simclock"))))
    (is (clj-= (axv:make-ax-int 12) (clj-count t-rows)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-002/wrong-shard-isolation") (violated (axv:make-ax-str "shard_engine") (clj-assoc wrong-incr (axv:kw "wrong-shard-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-002/wrong-shard-isolation") (violated (axv:make-ax-str "shard_engine") (clj-assoc wrong-incr (axv:kw "status") (axv:make-ax-str "applied")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-002/wrong-shard-isolation") (violated (axv:make-ax-str "shard_engine") (clj-assoc wrong-incr (axv:kw "after-mutations") (axv:make-ax-int 2)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-002/wrong-shard-isolation") (violated (axv:make-ax-str "shard_engine") (clj-assoc wrong-incr (axv:kw "after-digest") (axv:make-ax-str "mutated")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-009/inline-logical-bytes") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-incr (axv:kw "v2-logical-bytes") (axv:make-ax-int 999)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-009/inline-logical-bytes") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-incr (axv:kw "shard-logical-bytes") (axv:make-ax-int 999) (axv:kw "v2-logical-bytes") (axv:make-ax-int 999)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-009/inline-logical-bytes") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-incr (axv:kw "v2-type-sum") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-006/dst-clock-determinism") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-ttl (axv:kw "replay-digest") (axv:make-ax-str "diverged")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-006/dst-clock-determinism") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-incr (axv:kw "before-digest") (axv:make-ax-str "")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-OPS-001/fixed-metrics-keys") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-incr (axv:kw "empty-metrics-keys") (axv:make-ax-int 21)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-OPS-001/fixed-metrics-keys") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-hdel (axv:kw "after-metrics-keys") (axv:make-ax-int 23)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-OPS-001/fixed-metrics-keys") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-incr (axv:kw "metrics-keys-match") axv:+false+))))
    (is (clj-= (axv:make-ax-str "control/route-completeness") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-incr (axv:kw "status") (axv:make-ax-str "error")))))
    (is (clj-= (axv:make-ax-str "control/route-completeness") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-incr (axv:kw "after-mutations") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "control/route-completeness") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-incr (axv:kw "after-digest") (clj-kw-get (axv:kw "before-digest") owned-incr) (axv:kw "replay-digest") (clj-kw-get (axv:kw "before-digest") owned-incr)))))
    (is (clj-= (axv:make-ax-str "control/route-completeness") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-legacy (axv:kw "secondary-status") (axv:make-ax-str "missing")))))
    (is (clj-= (axv:make-ax-str "control/route-completeness") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-cas (axv:kw "cas-succeeded") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "control/route-completeness") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-hdel (axv:kw "secondary-status") (axv:make-ax-str "nonempty") (axv:kw "shard-key-count") (axv:make-ax-int 1) (axv:kw "v2-type-sum") (axv:make-ax-int 1) (axv:kw "shard-logical-bytes") (axv:make-ax-int 10) (axv:kw "v2-logical-bytes") (axv:make-ax-int 10) (axv:kw "expected-bytes") (axv:make-ax-int 10)))))
    (is (clj-= (axv:make-ax-str "control/route-completeness") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-ttl (axv:kw "active-expirations") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "control/route-completeness") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-dedup (axv:kw "after-mutations") (axv:make-ax-int 2)))))
    (is (clj-= (axv:make-ax-str "control/route-completeness") (violated (axv:make-ax-str "shard_engine") (clj-assoc owned-dedup (axv:kw "dedup-hits") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "control/route-completeness") (violated (axv:make-ax-str "shard_engine") (clj-assoc wrong-ttl (axv:kw "secondary-status") (axv:make-ax-str "not-expired")))))))

(deftest replicated-data-contracts
  (let* ((t-spec (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/replicated_data.edn"))))
         (paths (axv:ax-vec-of (axv:make-ax-str "wal-replay") (axv:make-ax-str "snapshot-v2-tail")))
         (scenarios (axv:ax-vec-of (axv:make-ax-str "rich-types") (axv:make-ax-str "cas-version") (axv:make-ax-str "wrong-type-isolation") (axv:make-ax-str "v1-snapshot-upgrade") (axv:make-ax-str "corrupt-v2-reject") (axv:make-ax-str "expire-batch-parity")))
         (t-rows (clj-vec (mapcan (lambda (path) (mapcan (lambda (scenario) (let* ((snap-p (clj-= path (axv:make-ax-str "snapshot-v2-tail"))) (init-dig (clj-str (axv:make-ax-str "init-") scenario)) (final-dig (clj-str (axv:make-ax-str "final-") scenario)) (applied (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "rich-types")) (axv:make-ax-int 9)) ((axv:ax-equal case-val (axv:make-ax-str "cas-version")) (axv:make-ax-int 7)) ((axv:ax-equal case-val (axv:make-ax-str "wrong-type-isolation")) (axv:make-ax-int 7)) ((axv:ax-equal case-val (axv:make-ax-str "v1-snapshot-upgrade")) (axv:make-ax-int 5)) ((axv:ax-equal case-val (axv:make-ax-str "corrupt-v2-reject")) (axv:make-ax-int 5)) ((axv:ax-equal case-val (axv:make-ax-str "expire-batch-parity")) (axv:make-ax-int 7)) (t (error "No matching case clause"))))) (key-count (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "rich-types")) (axv:make-ax-int 6)) ((axv:ax-equal case-val (axv:make-ax-str "cas-version")) (axv:make-ax-int 1)) ((axv:ax-equal case-val (axv:make-ax-str "wrong-type-isolation")) (axv:make-ax-int 3)) ((axv:ax-equal case-val (axv:make-ax-str "v1-snapshot-upgrade")) (axv:make-ax-int 3)) ((axv:ax-equal case-val (axv:make-ax-str "corrupt-v2-reject")) (axv:make-ax-int 4)) ((axv:ax-equal case-val (axv:make-ax-str "expire-batch-parity")) (axv:make-ax-int 2)) (t (error "No matching case clause"))))) (clock-ms (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "rich-types")) (axv:make-ax-int 108)) ((axv:ax-equal case-val (axv:make-ax-str "cas-version")) (axv:make-ax-int 206)) ((axv:ax-equal case-val (axv:make-ax-str "wrong-type-isolation")) (axv:make-ax-int 320)) ((axv:ax-equal case-val (axv:make-ax-str "v1-snapshot-upgrade")) (axv:make-ax-int 600)) ((axv:ax-equal case-val (axv:make-ax-str "corrupt-v2-reject")) (axv:make-ax-int 130)) ((axv:ax-equal case-val (axv:make-ax-str "expire-batch-parity")) (axv:make-ax-int 1500)) (t (error "No matching case clause"))))) (bytes (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "rich-types")) (axv:make-ax-int 85)) ((axv:ax-equal case-val (axv:make-ax-str "cas-version")) (axv:make-ax-int 7)) ((axv:ax-equal case-val (axv:make-ax-str "wrong-type-isolation")) (axv:make-ax-int 34)) ((axv:ax-equal case-val (axv:make-ax-str "v1-snapshot-upgrade")) (axv:make-ax-int 29)) ((axv:ax-equal case-val (axv:make-ax-str "corrupt-v2-reject")) (axv:make-ax-int 47)) ((axv:ax-equal case-val (axv:make-ax-str "expire-batch-parity")) (axv:make-ax-int 24)) (t (error "No matching case clause"))))) (status (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "rich-types")) (axv:make-ax-str "converged")) ((axv:ax-equal case-val (axv:make-ax-str "cas-version")) (axv:make-ax-str "cas-converged")) ((axv:ax-equal case-val (axv:make-ax-str "wrong-type-isolation")) (axv:make-ax-str "wrong-type")) ((axv:ax-equal case-val (axv:make-ax-str "v1-snapshot-upgrade")) (axv:make-ax-str "upgraded")) ((axv:ax-equal case-val (axv:make-ax-str "corrupt-v2-reject")) (axv:make-ax-str "rejected")) ((axv:ax-equal case-val (axv:make-ax-str "expire-batch-parity")) (axv:make-ax-str "expired")) (t (error "No matching case clause"))))) (wt-p (clj-= scenario (axv:make-ax-str "wrong-type-isolation"))) (v1-p (clj-= scenario (axv:make-ax-str "v1-snapshot-upgrade"))) (corrupt-p (clj-= scenario (axv:make-ax-str "corrupt-v2-reject"))) (exp-p (clj-= scenario (axv:make-ax-str "expire-batch-parity")))) (list (axv:ax-map-of (axv:kw "path") path (axv:kw "scenario") scenario (axv:kw "status") status (axv:kw "initial-digest") init-dig (axv:kw "leader-digest") final-dig (axv:kw "follower-a-digest") final-dig (axv:kw "follower-b-digest") final-dig (axv:kw "recovery-digest") final-dig (axv:kw "wal-parity-digest") final-dig (axv:kw "leader-applied") applied (axv:kw "follower-a-applied") applied (axv:kw "follower-b-applied") applied (axv:kw "recovery-applied") applied (axv:kw "key-count") key-count (axv:kw "logical-bytes") bytes (axv:kw "expected-bytes") bytes (axv:kw "structural-ok") axv:+true+ (axv:kw "snapshot-version") (if (clj-truthy snap-p) (axv:make-ax-int 2) (axv:make-ax-int 0)) (axv:kw "cas-final-version") (if (clj-truthy (clj-= scenario (axv:make-ax-str "cas-version"))) (axv:make-ax-int 3) (axv:make-ax-int 0)) (axv:kw "wrong-type-rejected") wt-p (axv:kw "pre-wt-digest") (if (clj-truthy wt-p) final-dig (axv:make-ax-str "none")) (axv:kw "pre-wt-version") (if (clj-truthy wt-p) (axv:make-ax-int 1) (axv:make-ax-int 0)) (axv:kw "post-wt-version") (if (clj-truthy wt-p) (axv:make-ax-int 1) (axv:make-ax-int 0)) (axv:kw "pre-wt-bytes") (if (clj-truthy wt-p) bytes (axv:make-ax-int 0)) (axv:kw "v1-upgraded-version") (if (clj-truthy v1-p) (axv:make-ax-int 1) (axv:make-ax-int 0)) (axv:kw "v1-upgraded-expires-none") v1-p (axv:kw "v1-upgraded-clock-ms") (axv:make-ax-int 0) (axv:kw "v1-upgraded-structural-ok") v1-p (axv:kw "corrupt-rejected") corrupt-p (axv:kw "prior-digest") (if (clj-truthy corrupt-p) final-dig (axv:make-ax-str "none")) (axv:kw "after-corrupt-digest") (if (clj-truthy corrupt-p) final-dig (axv:make-ax-str "none")) (axv:kw "prior-applied") (if (clj-truthy corrupt-p) applied (axv:make-ax-int 0)) (axv:kw "after-corrupt-applied") (if (clj-truthy corrupt-p) applied (axv:make-ax-int 0)) (axv:kw "expired-count") (if (clj-truthy exp-p) (axv:make-ax-int 2) (axv:make-ax-int 0)) (axv:kw "kept-key-live") exp-p (axv:kw "logical-clock-ms") clock-ms)))) (to-cl-list scenarios))) (to-cl-list paths))))
         (t-find-row (lambda (path scenario) (clj-first (clj-filter (lambda (%) (clj-and (clj-= (clj-kw-get (axv:kw "path") %) path) (clj-= (clj-kw-get (axv:kw "scenario") %) scenario))) t-rows))))
         (rich-wal (funcall t-find-row (axv:make-ax-str "wal-replay") (axv:make-ax-str "rich-types")))
         (rich-snap (funcall t-find-row (axv:make-ax-str "snapshot-v2-tail") (axv:make-ax-str "rich-types")))
         (cas-snap (funcall t-find-row (axv:make-ax-str "snapshot-v2-tail") (axv:make-ax-str "cas-version")))
         (wt-wal (funcall t-find-row (axv:make-ax-str "wal-replay") (axv:make-ax-str "wrong-type-isolation")))
         (v1-wal (funcall t-find-row (axv:make-ax-str "wal-replay") (axv:make-ax-str "v1-snapshot-upgrade")))
         (corrupt-snap (funcall t-find-row (axv:make-ax-str "snapshot-v2-tail") (axv:make-ax-str "corrupt-v2-reject")))
         (exp-snap (funcall t-find-row (axv:make-ax-str "snapshot-v2-tail") (axv:make-ax-str "expire-batch-parity"))))
    (is (clj-= (axv:make-ax-int 12) (clj-count t-rows)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-001/replica-digest-agreement") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-wal (axv:kw "follower-a-digest") (axv:make-ax-str "diverged")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-001/replica-digest-agreement") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-wal (axv:kw "follower-b-digest") (axv:make-ax-str "diverged")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-001/replica-digest-agreement") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-wal (axv:kw "follower-b-applied") (axv:make-ax-int 8)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-001/replica-digest-agreement") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-wal (axv:kw "leader-digest") (axv:make-ax-str "")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-SNAP-001/wal-vs-snapshot-v2-parity") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-snap (axv:kw "recovery-digest") (axv:make-ax-str "diverged")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-SNAP-001/wal-vs-snapshot-v2-parity") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-snap (axv:kw "wal-parity-digest") (axv:make-ax-str "diverged")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-SNAP-001/wal-vs-snapshot-v2-parity") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-snap (axv:kw "recovery-applied") (axv:make-ax-int 8)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-SNAP-001/wal-vs-snapshot-v2-parity") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-snap (axv:kw "logical-bytes") (axv:make-ax-int 999)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-SNAP-001/wal-vs-snapshot-v2-parity") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-snap (axv:kw "structural-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-SNAP-001/wal-vs-snapshot-v2-parity") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-snap (axv:kw "snapshot-version") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard") (violated (axv:make-ax-str "replicated_data") (clj-assoc v1-wal (axv:kw "v1-upgraded-version") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard") (violated (axv:make-ax-str "replicated_data") (clj-assoc v1-wal (axv:kw "v1-upgraded-expires-none") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard") (violated (axv:make-ax-str "replicated_data") (clj-assoc v1-wal (axv:kw "v1-upgraded-clock-ms") (axv:make-ax-int 50)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard") (violated (axv:make-ax-str "replicated_data") (clj-assoc v1-wal (axv:kw "v1-upgraded-structural-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard") (violated (axv:make-ax-str "replicated_data") (clj-assoc corrupt-snap (axv:kw "corrupt-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard") (violated (axv:make-ax-str "replicated_data") (clj-assoc corrupt-snap (axv:kw "after-corrupt-digest") (axv:make-ax-str "mutated")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard") (violated (axv:make-ax-str "replicated_data") (clj-assoc corrupt-snap (axv:kw "after-corrupt-applied") (axv:make-ax-int 10)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-SNAP-002/v1-upgrade-and-structural-guard") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-wal (axv:kw "corrupt-rejected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-002/replicated-wrong-type-isolation") (violated (axv:make-ax-str "replicated_data") (clj-assoc wt-wal (axv:kw "wrong-type-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-002/replicated-wrong-type-isolation") (violated (axv:make-ax-str "replicated_data") (clj-assoc wt-wal (axv:kw "pre-wt-digest") (axv:make-ax-str "changed")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-002/replicated-wrong-type-isolation") (violated (axv:make-ax-str "replicated_data") (clj-assoc wt-wal (axv:kw "post-wt-version") (axv:make-ax-int 2)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-002/replicated-wrong-type-isolation") (violated (axv:make-ax-str "replicated_data") (clj-assoc wt-wal (axv:kw "pre-wt-bytes") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TYPE-002/replicated-wrong-type-isolation") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-wal (axv:kw "wrong-type-rejected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/scenario-completeness") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-wal (axv:kw "snapshot-version") (axv:make-ax-int 2)))))
    (is (clj-= (axv:make-ax-str "control/scenario-completeness") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-wal (axv:kw "key-count") (axv:make-ax-int 5)))))
    (is (clj-= (axv:make-ax-str "control/scenario-completeness") (violated (axv:make-ax-str "replicated_data") (clj-assoc cas-snap (axv:kw "cas-final-version") (axv:make-ax-int 2)))))
    (is (clj-= (axv:make-ax-str "control/scenario-completeness") (violated (axv:make-ax-str "replicated_data") (clj-assoc exp-snap (axv:kw "expired-count") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "control/scenario-completeness") (violated (axv:make-ax-str "replicated_data") (clj-assoc exp-snap (axv:kw "kept-key-live") axv:+false+))))
    (is (clj-= (axv:make-ax-str "control/scenario-completeness") (violated (axv:make-ax-str "replicated_data") (clj-assoc wt-wal (axv:kw "status") (axv:make-ax-str "converged")))))
    (is (clj-= (axv:make-ax-str "control/scenario-completeness") (violated (axv:make-ax-str "replicated_data") (clj-assoc rich-wal (axv:kw "leader-digest") (clj-kw-get (axv:kw "initial-digest") rich-wal) (axv:kw "follower-a-digest") (clj-kw-get (axv:kw "initial-digest") rich-wal) (axv:kw "follower-b-digest") (clj-kw-get (axv:kw "initial-digest") rich-wal) (axv:kw "recovery-digest") (clj-kw-get (axv:kw "initial-digest") rich-wal) (axv:kw "wal-parity-digest") (clj-kw-get (axv:kw "initial-digest") rich-wal)))))))

(deftest deterministic-ttl-contracts
  (let* ((t-spec (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/deterministic_ttl.edn"))))
         (modes (axv:ax-vec-of (axv:make-ax-str "direct-cluster") (axv:make-ax-str "snapshot-v2-failover")))
         (scenarios (axv:ax-vec-of (axv:make-ax-str "clock-skew-monotonic") (axv:make-ax-str "read-barrier-no-zombie") (axv:make-ax-str "ttl-command-matrix") (axv:make-ax-str "cas-post-expiry") (axv:make-ax-str "sweep-refresh-race") (axv:make-ax-str "dst-seed-parity")))
         (t-rows (clj-vec (mapcan (lambda (mode) (mapcan (lambda (scenario) (let* ((snap-p (clj-= mode (axv:make-ax-str "snapshot-v2-failover"))) (init-dig (clj-str (axv:make-ax-str "init-") scenario)) (final-dig (clj-str (axv:make-ax-str "final-") scenario)) (init-clk (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "clock-skew-monotonic")) (axv:make-ax-int 100000000)) ((axv:ax-equal case-val (axv:make-ax-str "read-barrier-no-zombie")) (axv:make-ax-int 10000)) ((axv:ax-equal case-val (axv:make-ax-str "ttl-command-matrix")) (axv:make-ax-int 100000)) ((axv:ax-equal case-val (axv:make-ax-str "cas-post-expiry")) (axv:make-ax-int 10000)) ((axv:ax-equal case-val (axv:make-ax-str "sweep-refresh-race")) (axv:make-ax-int 1000)) ((axv:ax-equal case-val (axv:make-ax-str "dst-seed-parity")) (axv:make-ax-int 10000)) (t (error "No matching case clause"))))) (cmd-ts (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "clock-skew-monotonic")) (axv:make-ax-int 100001000)) ((axv:ax-equal case-val (axv:make-ax-str "read-barrier-no-zombie")) (axv:make-ax-int 11500)) ((axv:ax-equal case-val (axv:make-ax-str "ttl-command-matrix")) (axv:make-ax-int 106000)) ((axv:ax-equal case-val (axv:make-ax-str "cas-post-expiry")) (axv:make-ax-int 10600)) ((axv:ax-equal case-val (axv:make-ax-str "sweep-refresh-race")) (axv:make-ax-int 2500)) ((axv:ax-equal case-val (axv:make-ax-str "dst-seed-parity")) (axv:make-ax-int 20000)) (t (error "No matching case clause"))))) (status (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "clock-skew-monotonic")) (axv:make-ax-str "monotonic-converged")) ((axv:ax-equal case-val (axv:make-ax-str "read-barrier-no-zombie")) (axv:make-ax-str "barrier-committed")) ((axv:ax-equal case-val (axv:make-ax-str "ttl-command-matrix")) (axv:make-ax-str "ttl-matrix-ok")) ((axv:ax-equal case-val (axv:make-ax-str "cas-post-expiry")) (axv:make-ax-str "cas-post-expiry-ok")) ((axv:ax-equal case-val (axv:make-ax-str "sweep-refresh-race")) (axv:make-ax-str "sweep-preserved-refresh")) ((axv:ax-equal case-val (axv:make-ax-str "dst-seed-parity")) (axv:make-ax-str "dst-parity-ok")) (t (error "No matching case clause"))))) (key-count (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "clock-skew-monotonic")) (axv:make-ax-int 5)) ((axv:ax-equal case-val (axv:make-ax-str "read-barrier-no-zombie")) (axv:make-ax-int 1)) ((axv:ax-equal case-val (axv:make-ax-str "ttl-command-matrix")) (axv:make-ax-int 2)) ((axv:ax-equal case-val (axv:make-ax-str "cas-post-expiry")) (axv:make-ax-int 1)) ((axv:ax-equal case-val (axv:make-ax-str "sweep-refresh-race")) (axv:make-ax-int 1)) ((axv:ax-equal case-val (axv:make-ax-str "dst-seed-parity")) (axv:make-ax-int 4)) (t (error "No matching case clause"))))) (bytes (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "clock-skew-monotonic")) (axv:make-ax-int 50)) ((axv:ax-equal case-val (axv:make-ax-str "read-barrier-no-zombie")) (axv:make-ax-int 11)) ((axv:ax-equal case-val (axv:make-ax-str "ttl-command-matrix")) (axv:make-ax-int 17)) ((axv:ax-equal case-val (axv:make-ax-str "cas-post-expiry")) (axv:make-ax-int 18)) ((axv:ax-equal case-val (axv:make-ax-str "sweep-refresh-race")) (axv:make-ax-int 11)) ((axv:ax-equal case-val (axv:make-ax-str "dst-seed-parity")) (axv:make-ax-int 60)) (t (error "No matching case clause"))))) (barrier-p (clj-= scenario (axv:make-ax-str "read-barrier-no-zombie"))) (cas-p (clj-= scenario (axv:make-ax-str "cas-post-expiry"))) (sweep-p (clj-= scenario (axv:make-ax-str "sweep-refresh-race"))) (dst-p (clj-= scenario (axv:make-ax-str "dst-seed-parity")))) (list (axv:ax-map-of (axv:kw "mode") mode (axv:kw "scenario") scenario (axv:kw "status") status (axv:kw "initial-digest") init-dig (axv:kw "leader-digest") final-dig (axv:kw "follower-a-digest") final-dig (axv:kw "follower-b-digest") final-dig (axv:kw "dst-replay-digest") final-dig (axv:kw "initial-clock-ms") init-clk (axv:kw "command-ts-ms") cmd-ts (axv:kw "logical-clock-ms") cmd-ts (axv:kw "leader-clock-monotonic") axv:+true+ (axv:kw "snapshot-version") (if (clj-truthy snap-p) (axv:make-ax-int 2) (axv:make-ax-int 0)) (axv:kw "key-count") key-count (axv:kw "logical-bytes") bytes (axv:kw "expected-bytes") bytes (axv:kw "read-barrier-committed") barrier-p (axv:kw "key-live") axv:+false+ (axv:kw "zombie-resurrected") axv:+false+ (axv:kw "cas-stale-applied") axv:+false+ (axv:kw "cas-absent-applied") cas-p (axv:kw "cas-final-version") (if (clj-truthy cas-p) (axv:make-ax-int 2) (axv:make-ax-int 0)) (axv:kw "lazy-expirations") (if (clj-truthy cas-p) (axv:make-ax-int 4) (axv:make-ax-int 0)) (axv:kw "active-expirations") (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "read-barrier-no-zombie")) (axv:make-ax-int 1)) ((axv:ax-equal case-val (axv:make-ax-str "sweep-refresh-race")) (axv:make-ax-int 6)) ((axv:ax-equal case-val (axv:make-ax-str "dst-seed-parity")) (axv:make-ax-int 7)) (t (axv:make-ax-int 0)))) (axv:kw "kept-key-live") sweep-p (axv:kw "dst-seed-diverged") dst-p)))) (to-cl-list scenarios))) (to-cl-list modes))))
         (t-find-row (lambda (mode scenario) (clj-first (clj-filter (lambda (%) (clj-and (clj-= (clj-kw-get (axv:kw "mode") %) mode) (clj-= (clj-kw-get (axv:kw "scenario") %) scenario))) t-rows))))
         (skew-direct (funcall t-find-row (axv:make-ax-str "direct-cluster") (axv:make-ax-str "clock-skew-monotonic")))
         (zombie-snap (funcall t-find-row (axv:make-ax-str "snapshot-v2-failover") (axv:make-ax-str "read-barrier-no-zombie")))
         (ttl-direct (funcall t-find-row (axv:make-ax-str "direct-cluster") (axv:make-ax-str "ttl-command-matrix")))
         (cas-direct (funcall t-find-row (axv:make-ax-str "direct-cluster") (axv:make-ax-str "cas-post-expiry")))
         (sweep-snap (funcall t-find-row (axv:make-ax-str "snapshot-v2-failover") (axv:make-ax-str "sweep-refresh-race")))
         (dst-direct (funcall t-find-row (axv:make-ax-str "direct-cluster") (axv:make-ax-str "dst-seed-parity")))
         (dst-snap (funcall t-find-row (axv:make-ax-str "snapshot-v2-failover") (axv:make-ax-str "dst-seed-parity"))))
    (is (clj-= (axv:make-ax-int 12) (clj-count t-rows)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TTL-001/monotonic-proposal-clock") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc skew-direct (axv:kw "leader-clock-monotonic") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TTL-001/monotonic-proposal-clock") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc skew-direct (axv:kw "command-ts-ms") (axv:make-ax-int 99000000)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TTL-001/monotonic-proposal-clock") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc skew-direct (axv:kw "logical-clock-ms") (axv:make-ax-int 100000500)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TTL-001/monotonic-proposal-clock") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc skew-direct (axv:kw "follower-a-digest") (axv:make-ax-str "diverged")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TTL-001/monotonic-proposal-clock") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc skew-direct (axv:kw "follower-b-digest") (axv:make-ax-str "diverged")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TTL-001/monotonic-proposal-clock") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc skew-direct (axv:kw "leader-digest") (axv:make-ax-str "")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TTL-002/no-zombie-resurrection") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc zombie-snap (axv:kw "read-barrier-committed") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TTL-002/no-zombie-resurrection") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc zombie-snap (axv:kw "key-live") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TTL-002/no-zombie-resurrection") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc zombie-snap (axv:kw "zombie-resurrected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TTL-002/no-zombie-resurrection") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc zombie-snap (axv:kw "active-expirations") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-CAS-003/post-expiry-precondition") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc cas-direct (axv:kw "cas-stale-applied") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-CAS-003/post-expiry-precondition") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc cas-direct (axv:kw "cas-absent-applied") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-CAS-003/post-expiry-precondition") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc cas-direct (axv:kw "cas-final-version") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-CAS-003/post-expiry-precondition") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc cas-direct (axv:kw "lazy-expirations") (axv:make-ax-int 3)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-CAS-003/post-expiry-precondition") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc cas-direct (axv:kw "logical-bytes") (axv:make-ax-int 999)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-CAS-003/post-expiry-precondition") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc skew-direct (axv:kw "cas-stale-applied") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-CAS-003/post-expiry-precondition") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc skew-direct (axv:kw "cas-absent-applied") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-CAS-003/post-expiry-precondition") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc skew-direct (axv:kw "cas-final-version") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TTL-005/sweep-refresh-safety") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc sweep-snap (axv:kw "kept-key-live") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TTL-005/sweep-refresh-safety") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc sweep-snap (axv:kw "active-expirations") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-TTL-005/sweep-refresh-safety") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc ttl-direct (axv:kw "kept-key-live") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-006/dst-replay-and-snapshot-parity") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc dst-direct (axv:kw "dst-replay-digest") (axv:make-ax-str "diverged")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-006/dst-replay-and-snapshot-parity") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc dst-direct (axv:kw "initial-digest") (axv:make-ax-str "")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-006/dst-replay-and-snapshot-parity") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc dst-direct (axv:kw "logical-bytes") (axv:make-ax-int 999)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-006/dst-replay-and-snapshot-parity") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc dst-snap (axv:kw "snapshot-version") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-BASE-006/dst-replay-and-snapshot-parity") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc dst-direct (axv:kw "dst-seed-diverged") axv:+false+))))
    (is (clj-= (axv:make-ax-str "control/ttl-matrix-completeness") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc skew-direct (axv:kw "snapshot-version") (axv:make-ax-int 2)))))
    (is (clj-= (axv:make-ax-str "control/ttl-matrix-completeness") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc skew-direct (axv:kw "key-count") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "control/ttl-matrix-completeness") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc skew-direct (axv:kw "logical-bytes") (axv:make-ax-int 0) (axv:kw "expected-bytes") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "control/ttl-matrix-completeness") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc ttl-direct (axv:kw "status") (axv:make-ax-str "error")))))
    (is (clj-= (axv:make-ax-str "control/ttl-matrix-completeness") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc cas-direct (axv:kw "cas-final-version") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "control/ttl-matrix-completeness") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc sweep-snap (axv:kw "active-expirations") (axv:make-ax-int 4)))))
    (is (clj-= (axv:make-ax-str "control/ttl-matrix-completeness") (violated (axv:make-ax-str "deterministic_ttl") (clj-assoc dst-direct (axv:kw "leader-digest") (clj-kw-get (axv:kw "initial-digest") dst-direct) (axv:kw "follower-a-digest") (clj-kw-get (axv:kw "initial-digest") dst-direct) (axv:kw "follower-b-digest") (clj-kw-get (axv:kw "initial-digest") dst-direct) (axv:kw "dst-replay-digest") (clj-kw-get (axv:kw "initial-digest") dst-direct)))))))

(deftest replicated-dedup-and-metrics
  (let* ((t-spec (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/idempotency_and_metrics.edn"))))
         (paths (axv:ax-vec-of (axv:make-ax-str "wal-failover") (axv:make-ax-str "snapshot-v2-install")))
         (scenarios (axv:ax-vec-of (axv:make-ax-str "non-idempotent-retry") (axv:make-ax-str "cached-rejection-retry") (axv:make-ax-str "payload-conflict") (axv:make-ax-str "entry-window-eviction") (axv:make-ax-str "byte-and-client-cap") (axv:make-ax-str "fixed-metrics-series")))
         (t-rows (clj-vec (mapcan (lambda (path) (mapcan (lambda (scenario) (let* ((snap-p (clj-= path (axv:make-ax-str "snapshot-v2-install"))) (init-dig (clj-str (axv:make-ax-str "init-") scenario)) (final-dig (clj-str (axv:make-ax-str "final-") scenario)) (status (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "non-idempotent-retry")) (axv:make-ax-str "session-retry-ok")) ((axv:ax-equal case-val (axv:make-ax-str "cached-rejection-retry")) (axv:make-ax-str "rejection-cached-ok")) ((axv:ax-equal case-val (axv:make-ax-str "payload-conflict")) (axv:make-ax-str "conflict-rejected-ok")) ((axv:ax-equal case-val (axv:make-ax-str "entry-window-eviction")) (axv:make-ax-str "window-eviction-ok")) ((axv:ax-equal case-val (axv:make-ax-str "byte-and-client-cap")) (axv:make-ax-str "caps-enforced-ok")) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-str "metrics-cardinality-ok")) (t (error "No matching case clause"))))) (key-count (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "non-idempotent-retry")) (axv:make-ax-int 11)) ((axv:ax-equal case-val (axv:make-ax-str "cached-rejection-retry")) (axv:make-ax-int 4)) ((axv:ax-equal case-val (axv:make-ax-str "payload-conflict")) (axv:make-ax-int 2)) ((axv:ax-equal case-val (axv:make-ax-str "entry-window-eviction")) (axv:make-ax-int 1)) ((axv:ax-equal case-val (axv:make-ax-str "byte-and-client-cap")) (axv:make-ax-int 3)) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-int 209)) (t (error "No matching case clause"))))) (bytes (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "non-idempotent-retry")) (axv:make-ax-int 160)) ((axv:ax-equal case-val (axv:make-ax-str "cached-rejection-retry")) (axv:make-ax-int 64)) ((axv:ax-equal case-val (axv:make-ax-str "payload-conflict")) (axv:make-ax-int 28)) ((axv:ax-equal case-val (axv:make-ax-str "entry-window-eviction")) (axv:make-ax-int 14)) ((axv:ax-equal case-val (axv:make-ax-str "byte-and-client-cap")) (axv:make-ax-int 720)) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-int 3200)) (t (error "No matching case clause"))))) (ver (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "non-idempotent-retry")) (axv:make-ax-int 2)) ((axv:ax-equal case-val (axv:make-ax-str "cached-rejection-retry")) (axv:make-ax-int 1)) ((axv:ax-equal case-val (axv:make-ax-str "payload-conflict")) (axv:make-ax-int 1)) ((axv:ax-equal case-val (axv:make-ax-str "entry-window-eviction")) (axv:make-ax-int 8)) ((axv:ax-equal case-val (axv:make-ax-str "byte-and-client-cap")) (axv:make-ax-int 20)) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-int 30)) (t (error "No matching case clause"))))) (hits (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "non-idempotent-retry")) (axv:make-ax-int 12)) ((axv:ax-equal case-val (axv:make-ax-str "cached-rejection-retry")) (axv:make-ax-int 4)) ((axv:ax-equal case-val (axv:make-ax-str "payload-conflict")) (axv:make-ax-int 1)) ((axv:ax-equal case-val (axv:make-ax-str "entry-window-eviction")) (axv:make-ax-int 2)) ((axv:ax-equal case-val (axv:make-ax-str "byte-and-client-cap")) (axv:make-ax-int 1)) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-int 1)) (t (error "No matching case clause"))))) (conflicts (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "payload-conflict")) (axv:make-ax-int 2)) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-int 1)) (t (axv:make-ax-int 0))))) (win-exp (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "entry-window-eviction")) (axv:make-ax-int 4)) ((axv:ax-equal case-val (axv:make-ax-str "byte-and-client-cap")) (axv:make-ax-int 3)) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-int 1)) (t (axv:make-ax-int 0))))) (evicts (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "entry-window-eviction")) (axv:make-ax-int 4)) ((axv:ax-equal case-val (axv:make-ax-str "byte-and-client-cap")) (axv:make-ax-int 16)) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-int 22)) (t (axv:make-ax-int 0))))) (entries (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "non-idempotent-retry")) (axv:make-ax-int 12)) ((axv:ax-equal case-val (axv:make-ax-str "cached-rejection-retry")) (axv:make-ax-int 4)) ((axv:ax-equal case-val (axv:make-ax-str "payload-conflict")) (axv:make-ax-int 1)) ((axv:ax-equal case-val (axv:make-ax-str "entry-window-eviction")) (axv:make-ax-int 4)) ((axv:ax-equal case-val (axv:make-ax-str "byte-and-client-cap")) (axv:make-ax-int 6)) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-int 8)) (t (error "No matching case clause"))))) (max-entries (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "entry-window-eviction")) (axv:make-ax-int 4)) ((axv:ax-equal case-val (axv:make-ax-str "byte-and-client-cap")) (axv:make-ax-int 6)) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-int 8)) (t (axv:make-ax-int 16))))) (dedup-bytes (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "non-idempotent-retry")) (axv:make-ax-int 256)) ((axv:ax-equal case-val (axv:make-ax-str "cached-rejection-retry")) (axv:make-ax-int 128)) ((axv:ax-equal case-val (axv:make-ax-str "payload-conflict")) (axv:make-ax-int 16)) ((axv:ax-equal case-val (axv:make-ax-str "entry-window-eviction")) (axv:make-ax-int 64)) ((axv:ax-equal case-val (axv:make-ax-str "byte-and-client-cap")) (axv:make-ax-int 96)) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-int 128)) (t (error "No matching case clause"))))) (max-bytes (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "non-idempotent-retry")) (axv:make-ax-int 16384)) ((axv:ax-equal case-val (axv:make-ax-str "cached-rejection-retry")) (axv:make-ax-int 8192)) ((axv:ax-equal case-val (axv:make-ax-str "payload-conflict")) (axv:make-ax-int 8192)) ((axv:ax-equal case-val (axv:make-ax-str "entry-window-eviction")) (axv:make-ax-int 16384)) ((axv:ax-equal case-val (axv:make-ax-str "byte-and-client-cap")) (axv:make-ax-int 256)) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-int 4096)) (t (error "No matching case clause"))))) (watermarks (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "entry-window-eviction")) (axv:make-ax-int 2)) ((axv:ax-equal case-val (axv:make-ax-str "byte-and-client-cap")) (axv:make-ax-int 8)) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-int 16)) (t (axv:make-ax-int 0))))) (max-clients (if (clj-truthy (clj-= scenario (axv:make-ax-str "byte-and-client-cap"))) (axv:make-ax-int 8) (axv:make-ax-int 16)))) (list (axv:ax-map-of (axv:kw "path") path (axv:kw "scenario") scenario (axv:kw "status") status (axv:kw "initial-digest") init-dig (axv:kw "before-retry-digest") final-dig (axv:kw "leader-digest") final-dig (axv:kw "follower-a-digest") final-dig (axv:kw "follower-b-digest") final-dig (axv:kw "recovery-digest") final-dig (axv:kw "snapshot-version") (if (clj-truthy snap-p) (axv:make-ax-int 2) (axv:make-ax-int 0)) (axv:kw "key-count") key-count (axv:kw "logical-bytes") bytes (axv:kw "expected-bytes") bytes (axv:kw "version-before") ver (axv:kw "version-after") ver (axv:kw "dedup-hits") hits (axv:kw "dedup-conflicts") conflicts (axv:kw "dedup-window-expired") win-exp (axv:kw "dedup-evictions") evicts (axv:kw "dedup-entries") entries (axv:kw "max-dedup-entries") max-entries (axv:kw "dedup-bytes") dedup-bytes (axv:kw "max-dedup-bytes") max-bytes (axv:kw "watermark-clients") watermarks (axv:kw "max-dedup-clients") max-clients (axv:kw "recovery-active-entries") entries (axv:kw "recovery-watermark-count") watermarks (axv:kw "retry-response-matched") axv:+true+ (axv:kw "conflict-rejected") (clj-pos-p conflicts) (axv:kw "window-expired-rejected") (clj-pos-p win-exp) (axv:kw "rejection-no-double-count") (clj-= scenario (axv:make-ax-str "cached-rejection-retry")) (axv:kw "session-seq-untokenized-ok") (clj-= scenario (axv:make-ax-str "non-idempotent-retry")) (axv:kw "series-count") (axv:make-ax-int 22) (axv:kw "json-key-count") (axv:make-ax-int 22) (axv:kw "metrics-keys-match") axv:+true+)))) (to-cl-list scenarios))) (to-cl-list paths))))
         (t-find-row (lambda (path scenario) (clj-first (clj-filter (lambda (%) (clj-and (clj-= (clj-kw-get (axv:kw "path") %) path) (clj-= (clj-kw-get (axv:kw "scenario") %) scenario))) t-rows))))
         (retry-wal (funcall t-find-row (axv:make-ax-str "wal-failover") (axv:make-ax-str "non-idempotent-retry")))
         (rej-snap (funcall t-find-row (axv:make-ax-str "snapshot-v2-install") (axv:make-ax-str "cached-rejection-retry")))
         (conf-wal (funcall t-find-row (axv:make-ax-str "wal-failover") (axv:make-ax-str "payload-conflict")))
         (evict-snap (funcall t-find-row (axv:make-ax-str "snapshot-v2-install") (axv:make-ax-str "entry-window-eviction")))
         (caps-snap (funcall t-find-row (axv:make-ax-str "snapshot-v2-install") (axv:make-ax-str "byte-and-client-cap")))
         (metrics-wal (funcall t-find-row (axv:make-ax-str "wal-failover") (axv:make-ax-str "fixed-metrics-series"))))
    (is (clj-= (axv:make-ax-int 12) (clj-count t-rows)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-003/at-most-once-and-conflict") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc retry-wal (axv:kw "dedup-hits") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-003/at-most-once-and-conflict") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc retry-wal (axv:kw "retry-response-matched") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-003/at-most-once-and-conflict") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc retry-wal (axv:kw "leader-digest") (axv:make-ax-str "mutated")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-003/at-most-once-and-conflict") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc retry-wal (axv:kw "version-after") (axv:make-ax-int 3)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-003/at-most-once-and-conflict") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc retry-wal (axv:kw "session-seq-untokenized-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-003/at-most-once-and-conflict") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc rej-snap (axv:kw "rejection-no-double-count") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-003/at-most-once-and-conflict") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc conf-wal (axv:kw "conflict-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-003/at-most-once-and-conflict") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc conf-wal (axv:kw "dedup-conflicts") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-003/at-most-once-and-conflict") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc retry-wal (axv:kw "conflict-rejected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-004/failover-and-snapshot-parity") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc retry-wal (axv:kw "follower-a-digest") (axv:make-ax-str "diverged")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-004/failover-and-snapshot-parity") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc retry-wal (axv:kw "follower-b-digest") (axv:make-ax-str "diverged")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-004/failover-and-snapshot-parity") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc evict-snap (axv:kw "recovery-digest") (axv:make-ax-str "diverged")))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-004/failover-and-snapshot-parity") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc evict-snap (axv:kw "recovery-active-entries") (axv:make-ax-int 99)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-004/failover-and-snapshot-parity") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc evict-snap (axv:kw "recovery-watermark-count") (axv:make-ax-int 99)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-004/failover-and-snapshot-parity") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc evict-snap (axv:kw "snapshot-version") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-005/bounded-window-and-watermarks") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc evict-snap (axv:kw "max-dedup-entries") (axv:make-ax-int 2)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-005/bounded-window-and-watermarks") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc caps-snap (axv:kw "dedup-bytes") (axv:make-ax-int 257)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-005/bounded-window-and-watermarks") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc caps-snap (axv:kw "max-dedup-clients") (axv:make-ax-int 4)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-005/bounded-window-and-watermarks") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc evict-snap (axv:kw "window-expired-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-005/bounded-window-and-watermarks") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc evict-snap (axv:kw "dedup-window-expired") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-DEDUP-005/bounded-window-and-watermarks") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc retry-wal (axv:kw "window-expired-rejected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-DM-OPS-002/fixed-22-series-cardinality") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc metrics-wal (axv:kw "series-count") (axv:make-ax-int 21)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-OPS-002/fixed-22-series-cardinality") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc metrics-wal (axv:kw "json-key-count") (axv:make-ax-int 23)))))
    (is (clj-= (axv:make-ax-str "REQ-DM-OPS-002/fixed-22-series-cardinality") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc metrics-wal (axv:kw "metrics-keys-match") axv:+false+))))
    (is (clj-= (axv:make-ax-str "control/dedup-matrix-completeness") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc retry-wal (axv:kw "snapshot-version") (axv:make-ax-int 2)))))
    (is (clj-= (axv:make-ax-str "control/dedup-matrix-completeness") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc retry-wal (axv:kw "key-count") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "control/dedup-matrix-completeness") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc retry-wal (axv:kw "logical-bytes") (axv:make-ax-int 999)))))
    (is (clj-= (axv:make-ax-str "control/dedup-matrix-completeness") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc retry-wal (axv:kw "status") (axv:make-ax-str "error")))))
    (is (clj-= (axv:make-ax-str "control/dedup-matrix-completeness") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc retry-wal (axv:kw "dedup-hits") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "control/dedup-matrix-completeness") (violated (axv:make-ax-str "idempotency_and_metrics") (clj-assoc metrics-wal (axv:kw "before-retry-digest") (clj-kw-get (axv:kw "initial-digest") metrics-wal) (axv:kw "leader-digest") (clj-kw-get (axv:kw "initial-digest") metrics-wal) (axv:kw "follower-a-digest") (clj-kw-get (axv:kw "initial-digest") metrics-wal) (axv:kw "follower-b-digest") (clj-kw-get (axv:kw "initial-digest") metrics-wal) (axv:kw "recovery-digest") (clj-kw-get (axv:kw "initial-digest") metrics-wal)))))))

(deftest protocol-v2-wire-contracts
  (let* ((t-spec (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/protocol_v2_wire.edn"))))
         (versions (axv:ax-vec-of (axv:make-ax-str "v2") (axv:make-ax-str "v1-strict")))
         (*cases* (axv:ax-vec-of (axv:make-ax-str "rich-data-and-token") (axv:make-ax-str "topology-snapshot") (axv:make-ax-str "redirect-and-domain-err") (axv:make-ax-str "prealloc-cap-reject") (axv:make-ax-str "nonfinite-zset-reject") (axv:make-ax-str "truncated-and-trailing")))
         (t-rows (clj-vec (mapcan (lambda (version) (mapcan (lambda (case-name) (let* ((v2-p (clj-= version (axv:make-ax-str "v2"))) (status (if (clj-truthy v2-p) (let ((case-val case-name)) (cond ((axv:ax-equal case-val (axv:make-ax-str "rich-data-and-token")) (axv:make-ax-str "v2-rich-roundtrip-ok")) ((axv:ax-equal case-val (axv:make-ax-str "topology-snapshot")) (axv:make-ax-str "v2-topology-ok")) ((axv:ax-equal case-val (axv:make-ax-str "redirect-and-domain-err")) (axv:make-ax-str "v2-redirect-domain-ok")) ((axv:ax-equal case-val (axv:make-ax-str "prealloc-cap-reject")) (axv:make-ax-str "v2-prealloc-rejected-ok")) ((axv:ax-equal case-val (axv:make-ax-str "nonfinite-zset-reject")) (axv:make-ax-str "v2-nonfinite-canonical-ok")) ((axv:ax-equal case-val (axv:make-ax-str "truncated-and-trailing")) (axv:make-ax-str "v2-trunc-trailing-ok")) (t (error "No matching case clause")))) (let ((case-val case-name)) (cond ((axv:ax-equal case-val (axv:make-ax-str "rich-data-and-token")) (axv:make-ax-str "v1-binary-roundtrip-ok")) ((axv:ax-equal case-val (axv:make-ax-str "topology-snapshot")) (axv:make-ax-str "v1-rejected-topology")) ((axv:ax-equal case-val (axv:make-ax-str "redirect-and-domain-err")) (axv:make-ax-str "v1-redirect-ok-domain-rejected")) ((axv:ax-equal case-val (axv:make-ax-str "prealloc-cap-reject")) (axv:make-ax-str "v1-prealloc-rejected-ok")) ((axv:ax-equal case-val (axv:make-ax-str "nonfinite-zset-reject")) (axv:make-ax-str "v1-rejected-zset")) ((axv:ax-equal case-val (axv:make-ax-str "truncated-and-trailing")) (axv:make-ax-str "v1-trunc-trailing-ok")) (t (error "No matching case clause")))))) (roundtrip-p (clj-boolean (clj-or (clj-and v2-p (clj-set-call (axv:ax-set-of (axv:make-ax-str "rich-data-and-token") (axv:make-ax-str "topology-snapshot") (axv:make-ax-str "redirect-and-domain-err")) case-name)) (clj-and (clj-not v2-p) (clj-set-call (axv:ax-set-of (axv:make-ax-str "rich-data-and-token") (axv:make-ax-str "redirect-and-domain-err")) case-name))))) (prealloc-p (clj-= case-name (axv:make-ax-str "prealloc-cap-reject"))) (trunc-p (clj-= case-name (axv:make-ax-str "truncated-and-trailing"))) (nonfinite-p (clj-boolean (clj-and v2-p (clj-= case-name (axv:make-ax-str "nonfinite-zset-reject")))))) (list (axv:ax-map-of (axv:kw "version") version (axv:kw "case") case-name (axv:kw "status") status (axv:kw "wire-version") (if (clj-truthy v2-p) (axv:make-ax-int 2) (axv:make-ax-int 1)) (axv:kw "dual-version-ok") axv:+true+ (axv:kw "v1-rejected-v2") axv:+true+ (axv:kw "roundtrip-exact") roundtrip-p (axv:kw "token-roundtrip-exact") (clj-boolean (clj-and v2-p (clj-= case-name (axv:make-ax-str "rich-data-and-token")))) (axv:kw "topo-query-guarded") (clj-boolean (clj-and v2-p (clj-= case-name (axv:make-ax-str "topology-snapshot")))) (axv:kw "status-payload-checked") (clj-boolean (clj-and v2-p (clj-set-call (axv:ax-set-of (axv:make-ax-str "topology-snapshot") (axv:make-ax-str "redirect-and-domain-err")) case-name))) (axv:kw "prealloc-rejected") prealloc-p (axv:kw "u32-max-count-rejected") (clj-boolean (clj-and v2-p prealloc-p)) (axv:kw "trunc-trailing-rejected") trunc-p (axv:kw "nonfinite-rejected") nonfinite-p (axv:kw "neg-zero-normalized") nonfinite-p)))) (to-cl-list *cases*))) (to-cl-list versions))))
         (t-find-row (lambda (version case-name) (clj-first (clj-filter (lambda (%) (clj-and (clj-= (clj-kw-get (axv:kw "version") %) version) (clj-= (clj-kw-get (axv:kw "case") %) case-name))) t-rows))))
         (v2-rich (funcall t-find-row (axv:make-ax-str "v2") (axv:make-ax-str "rich-data-and-token")))
         (v1-rich (funcall t-find-row (axv:make-ax-str "v1-strict") (axv:make-ax-str "rich-data-and-token")))
         (v2-topo (funcall t-find-row (axv:make-ax-str "v2") (axv:make-ax-str "topology-snapshot")))
         (v1-topo (funcall t-find-row (axv:make-ax-str "v1-strict") (axv:make-ax-str "topology-snapshot")))
         (v2-redir (funcall t-find-row (axv:make-ax-str "v2") (axv:make-ax-str "redirect-and-domain-err")))
         (v1-redir (funcall t-find-row (axv:make-ax-str "v1-strict") (axv:make-ax-str "redirect-and-domain-err")))
         (v2-prealloc (funcall t-find-row (axv:make-ax-str "v2") (axv:make-ax-str "prealloc-cap-reject")))
         (v1-prealloc (funcall t-find-row (axv:make-ax-str "v1-strict") (axv:make-ax-str "prealloc-cap-reject")))
         (v2-nonfin (funcall t-find-row (axv:make-ax-str "v2") (axv:make-ax-str "nonfinite-zset-reject")))
         (v1-nonfin (funcall t-find-row (axv:make-ax-str "v1-strict") (axv:make-ax-str "nonfinite-zset-reject")))
         (v2-trunc (funcall t-find-row (axv:make-ax-str "v2") (axv:make-ax-str "truncated-and-trailing")))
         (v1-trunc (funcall t-find-row (axv:make-ax-str "v1-strict") (axv:make-ax-str "truncated-and-trailing"))))
    (is (clj-= (axv:make-ax-int 12) (clj-count t-rows)))
    (is (clj-<= (axv:make-ax-int 14) (clj-count hkv-models:*models*)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-001/dual-version-coexistence") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-rich (axv:kw "dual-version-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-001/dual-version-coexistence") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v1-rich (axv:kw "v1-rejected-v2") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-001/dual-version-coexistence") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-rich (axv:kw "wire-version") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-001/dual-version-coexistence") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v1-rich (axv:kw "wire-version") (axv:make-ax-int 2)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-002/lossless-data-and-token-roundtrip") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-rich (axv:kw "roundtrip-exact") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-002/lossless-data-and-token-roundtrip") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-rich (axv:kw "token-roundtrip-exact") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-002/lossless-data-and-token-roundtrip") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v1-rich (axv:kw "roundtrip-exact") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-002/lossless-data-and-token-roundtrip") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v1-rich (axv:kw "token-roundtrip-exact") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-003/topology-and-domain-error-framing") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-topo (axv:kw "roundtrip-exact") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-003/topology-and-domain-error-framing") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-topo (axv:kw "topo-query-guarded") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-003/topology-and-domain-error-framing") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-topo (axv:kw "status-payload-checked") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-003/topology-and-domain-error-framing") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-redir (axv:kw "roundtrip-exact") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-003/topology-and-domain-error-framing") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-redir (axv:kw "status-payload-checked") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-003/topology-and-domain-error-framing") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v1-topo (axv:kw "roundtrip-exact") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-003/topology-and-domain-error-framing") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v1-redir (axv:kw "roundtrip-exact") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-004/prealloc-bounds-fail-closed") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-prealloc (axv:kw "prealloc-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-004/prealloc-bounds-fail-closed") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-prealloc (axv:kw "u32-max-count-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-004/prealloc-bounds-fail-closed") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v1-prealloc (axv:kw "prealloc-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-004/prealloc-bounds-fail-closed") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v1-prealloc (axv:kw "u32-max-count-rejected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-004/prealloc-bounds-fail-closed") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-trunc (axv:kw "trunc-trailing-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-004/prealloc-bounds-fail-closed") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v1-trunc (axv:kw "trunc-trailing-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-005/nonfinite-float-canonical") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-nonfin (axv:kw "nonfinite-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-005/nonfinite-float-canonical") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-nonfin (axv:kw "neg-zero-normalized") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-005/nonfinite-float-canonical") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v1-nonfin (axv:kw "nonfinite-rejected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/wire-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-rich (axv:kw "status") (axv:make-ax-str "wrong-status")))))
    (is (clj-= (axv:make-ax-str "control/wire-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-topo (axv:kw "token-roundtrip-exact") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/wire-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-rich (axv:kw "topo-query-guarded") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/wire-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-rich (axv:kw "status-payload-checked") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/wire-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-rich (axv:kw "prealloc-rejected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/wire-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-rich (axv:kw "trunc-trailing-rejected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/wire-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-rich (axv:kw "nonfinite-rejected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/wire-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v2-prealloc (axv:kw "roundtrip-exact") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/wire-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_wire") (clj-assoc v1-nonfin (axv:kw "status") (axv:make-ax-str "error")))))))

(deftest protocol-v2-ingress-contracts
  (let* ((t-spec (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/protocol_v2_ingress.edn"))))
         (ingresses (axv:ax-vec-of (axv:make-ax-str "local-adapter") (axv:make-ax-str "placement-multi-group")))
         (scenarios (axv:ax-vec-of (axv:make-ax-str "v1-v2-mux") (axv:make-ax-str "wrong-shard-first") (axv:make-ax-str "not-owner-or-leader-redirect") (axv:make-ax-str "ttl-barrier-and-dedup") (axv:make-ax-str "topology-pending-isolation") (axv:make-ax-str "fixed-metrics-series")))
         (t-rows (clj-vec (mapcan (lambda (ingress) (mapcan (lambda (scenario) (let* ((place-p (clj-= ingress (axv:make-ax-str "placement-multi-group"))) (mux-p (clj-= scenario (axv:make-ax-str "v1-v2-mux"))) (wrong-p (clj-= scenario (axv:make-ax-str "wrong-shard-first"))) (redir-p (clj-= scenario (axv:make-ax-str "not-owner-or-leader-redirect"))) (ttl-p (clj-= scenario (axv:make-ax-str "ttl-barrier-and-dedup"))) (topo-p (clj-= scenario (axv:make-ax-str "topology-pending-isolation"))) (status (if (clj-truthy place-p) (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "v1-v2-mux")) (axv:make-ax-str "placement-v1-v2-mux-ok")) ((axv:ax-equal case-val (axv:make-ax-str "wrong-shard-first")) (axv:make-ax-str "placement-wrong-shard-first-ok")) ((axv:ax-equal case-val (axv:make-ax-str "not-owner-or-leader-redirect")) (axv:make-ax-str "placement-voter-and-leader-redirect-ok")) ((axv:ax-equal case-val (axv:make-ax-str "ttl-barrier-and-dedup")) (axv:make-ax-str "placement-ttl-barrier-and-dedup-ok")) ((axv:ax-equal case-val (axv:make-ax-str "topology-pending-isolation")) (axv:make-ax-str "placement-topology-pending-isolated-ok")) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-str "placement-fixed-metrics-24-ok")) (t (error "No matching case clause")))) (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "v1-v2-mux")) (axv:make-ax-str "local-v1-v2-mux-ok")) ((axv:ax-equal case-val (axv:make-ax-str "wrong-shard-first")) (axv:make-ax-str "local-wrong-shard-first-ok")) ((axv:ax-equal case-val (axv:make-ax-str "not-owner-or-leader-redirect")) (axv:make-ax-str "local-not-voter-redirect-ok")) ((axv:ax-equal case-val (axv:make-ax-str "ttl-barrier-and-dedup")) (axv:make-ax-str "local-ttl-and-dedup-ok")) ((axv:ax-equal case-val (axv:make-ax-str "topology-pending-isolation")) (axv:make-ax-str "local-topology-pending-isolated-ok")) ((axv:ax-equal case-val (axv:make-ax-str "fixed-metrics-series")) (axv:make-ax-str "local-fixed-metrics-24-ok")) (t (error "No matching case clause"))))))) (list (axv:ax-map-of (axv:kw "ingress") ingress (axv:kw "scenario") scenario (axv:kw "status") status (axv:kw "v1-ok") mux-p (axv:kw "v2-ok") mux-p (axv:kw "v1-strict-rejected-v2") mux-p (axv:kw "wrong-shard-rejected") wrong-p (axv:kw "state-unmutated") (clj-boolean (clj-or wrong-p redir-p)) (axv:kw "catalog-counters-unmutated") wrong-p (axv:kw "redirect-status-ok") redir-p (axv:kw "not-voter-redirected") redir-p (axv:kw "not-leader-redirected") (clj-boolean (clj-and place-p redir-p)) (axv:kw "leader-hint") (if (clj-truthy redir-p) (axv:make-ax-int 1) (axv:make-ax-int 0)) (axv:kw "endpoint-hint") (if (clj-truthy redir-p) (axv:make-ax-str "127.0.0.1:38001") (axv:make-ax-str "")) (axv:kw "route-epoch") (if (clj-truthy redir-p) (axv:make-ax-int 1) (axv:make-ax-int 0)) (axv:kw "follow-redirect-ok") redir-p (axv:kw "ttl-expired-absent") ttl-p (axv:kw "zombie-resurrected") axv:+false+ (axv:kw "expire-batch-committed") (clj-boolean (clj-and place-p ttl-p)) (axv:kw "dedup-hits") (if (clj-truthy ttl-p) (axv:make-ax-int 1) (axv:make-ax-int 0)) (axv:kw "dedup-replay-exact") ttl-p (axv:kw "topo-query-ok") topo-p (axv:kw "topo-bad-shard-rejected") topo-p (axv:kw "pending-exposed") axv:+false+ (axv:kw "v2-series-count") (axv:make-ax-int 24) (axv:kw "v2-json-key-count") (axv:make-ax-int 24) (axv:kw "v2-metrics-keys-match") axv:+true+)))) (to-cl-list scenarios))) (to-cl-list ingresses))))
         (t-find-row (lambda (ingress scenario) (clj-first (clj-filter (lambda (%) (clj-and (clj-= (clj-kw-get (axv:kw "ingress") %) ingress) (clj-= (clj-kw-get (axv:kw "scenario") %) scenario))) t-rows))))
         (local-mux (funcall t-find-row (axv:make-ax-str "local-adapter") (axv:make-ax-str "v1-v2-mux")))
         (place-mux (funcall t-find-row (axv:make-ax-str "placement-multi-group") (axv:make-ax-str "v1-v2-mux")))
         (local-wrong (funcall t-find-row (axv:make-ax-str "local-adapter") (axv:make-ax-str "wrong-shard-first")))
         (place-wrong (funcall t-find-row (axv:make-ax-str "placement-multi-group") (axv:make-ax-str "wrong-shard-first")))
         (local-redir (funcall t-find-row (axv:make-ax-str "local-adapter") (axv:make-ax-str "not-owner-or-leader-redirect")))
         (place-redir (funcall t-find-row (axv:make-ax-str "placement-multi-group") (axv:make-ax-str "not-owner-or-leader-redirect")))
         (local-ttl (funcall t-find-row (axv:make-ax-str "local-adapter") (axv:make-ax-str "ttl-barrier-and-dedup")))
         (place-ttl (funcall t-find-row (axv:make-ax-str "placement-multi-group") (axv:make-ax-str "ttl-barrier-and-dedup")))
         (local-topo (funcall t-find-row (axv:make-ax-str "local-adapter") (axv:make-ax-str "topology-pending-isolation")))
         (place-topo (funcall t-find-row (axv:make-ax-str "placement-multi-group") (axv:make-ax-str "topology-pending-isolation")))
         (local-metrics (funcall t-find-row (axv:make-ax-str "local-adapter") (axv:make-ax-str "fixed-metrics-series")))
         (place-metrics (funcall t-find-row (axv:make-ax-str "placement-multi-group") (axv:make-ax-str "fixed-metrics-series"))))
    (is (clj-= (axv:make-ax-int 12) (clj-count t-rows)))
    (is (clj-<= (axv:make-ax-int 17) (clj-count hkv-models:*models*)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-001/v1-v2-stream-multiplexing") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-mux (axv:kw "v1-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-001/v1-v2-stream-multiplexing") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-mux (axv:kw "v2-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-WIRE-001/v1-v2-stream-multiplexing") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-mux (axv:kw "v1-strict-rejected-v2") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-001/wrong-shard-before-routing") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-wrong (axv:kw "wrong-shard-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-001/wrong-shard-before-routing") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-wrong (axv:kw "state-unmutated") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-001/wrong-shard-before-routing") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-wrong (axv:kw "catalog-counters-unmutated") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-001/wrong-shard-before-routing") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-wrong (axv:kw "redirect-status-ok") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-003/redirect-and-leader-hints") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-redir (axv:kw "redirect-status-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-003/redirect-and-leader-hints") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-redir (axv:kw "not-voter-redirected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-003/redirect-and-leader-hints") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-redir (axv:kw "not-leader-redirected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-003/redirect-and-leader-hints") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-redir (axv:kw "not-leader-redirected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-003/redirect-and-leader-hints") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-redir (axv:kw "state-unmutated") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-003/redirect-and-leader-hints") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-redir (axv:kw "leader-hint") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-003/redirect-and-leader-hints") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-redir (axv:kw "endpoint-hint") (axv:make-ax-str "")))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-003/redirect-and-leader-hints") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-redir (axv:kw "route-epoch") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-003/redirect-and-leader-hints") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-redir (axv:kw "follow-redirect-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-BASE-001/ttl-barrier-and-dedup") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-ttl (axv:kw "zombie-resurrected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-BASE-001/ttl-barrier-and-dedup") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-mux (axv:kw "zombie-resurrected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-BASE-001/ttl-barrier-and-dedup") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-ttl (axv:kw "ttl-expired-absent") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-BASE-001/ttl-barrier-and-dedup") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-ttl (axv:kw "dedup-hits") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-BASE-001/ttl-barrier-and-dedup") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-ttl (axv:kw "dedup-replay-exact") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-BASE-001/ttl-barrier-and-dedup") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-ttl (axv:kw "expire-batch-committed") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-BASE-001/ttl-barrier-and-dedup") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-ttl (axv:kw "expire-batch-committed") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-004/topology-pending-isolation") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-topo (axv:kw "pending-exposed") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-004/topology-pending-isolation") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-mux (axv:kw "pending-exposed") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-004/topology-pending-isolation") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-topo (axv:kw "topo-query-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-INGRESS-004/topology-pending-isolation") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-topo (axv:kw "topo-bad-shard-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-OPS-002/fixed-v2-metrics-cardinality") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-metrics (axv:kw "v2-series-count") (axv:make-ax-int 23)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-OPS-002/fixed-v2-metrics-cardinality") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-metrics (axv:kw "v2-json-key-count") (axv:make-ax-int 25)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-OPS-002/fixed-v2-metrics-cardinality") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-metrics (axv:kw "v2-metrics-keys-match") axv:+false+))))
    (is (clj-= (axv:make-ax-str "control/ingress-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-mux (axv:kw "status") (axv:make-ax-str "wrong-status")))))
    (is (clj-= (axv:make-ax-str "control/ingress-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc place-metrics (axv:kw "status") (axv:make-ax-str "wrong-status")))))
    (is (clj-= (axv:make-ax-str "control/ingress-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-wrong (axv:kw "v1-ok") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/ingress-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-mux (axv:kw "wrong-shard-rejected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/ingress-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-mux (axv:kw "state-unmutated") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/ingress-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-mux (axv:kw "redirect-status-ok") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/ingress-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-mux (axv:kw "dedup-hits") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "control/ingress-matrix-completeness") (violated (axv:make-ax-str "protocol_v2_ingress") (clj-assoc local-mux (axv:kw "topo-query-ok") axv:+true+))))))

(deftest client-sdk-contracts
  (let* ((t-spec (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/client_sdk.edn"))))
         (transports (axv:ax-vec-of (axv:make-ax-str "sim-transport") (axv:make-ax-str "tcp-loopback")))
         (scenarios (axv:ax-vec-of (axv:make-ax-str "pipelined-cancel-safety") (axv:make-ax-str "monotonic-route-convergence") (axv:make-ax-str "default-dedup-retry-once") (axv:make-ax-str "untokenized-ambiguous-fail-closed") (axv:make-ax-str "domain-error-fast-fail") (axv:make-ax-str "dst-purity-and-fixed-metrics")))
         (t-rows (clj-vec (mapcan (lambda (transport) (mapcan (lambda (scenario) (let* ((sim-p (clj-= transport (axv:make-ax-str "sim-transport"))) (pipe-p (clj-= scenario (axv:make-ax-str "pipelined-cancel-safety"))) (route-p (clj-= scenario (axv:make-ax-str "monotonic-route-convergence"))) (dedup-p (clj-= scenario (axv:make-ax-str "default-dedup-retry-once"))) (ambig-p (clj-= scenario (axv:make-ax-str "untokenized-ambiguous-fail-closed"))) (domerr-p (clj-= scenario (axv:make-ax-str "domain-error-fast-fail"))) (dst-p (clj-= scenario (axv:make-ax-str "dst-purity-and-fixed-metrics"))) (status (if (clj-truthy sim-p) (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "pipelined-cancel-safety")) (axv:make-ax-str "sim-pipelined-cancel-ok")) ((axv:ax-equal case-val (axv:make-ax-str "monotonic-route-convergence")) (axv:make-ax-str "sim-monotonic-route-ok")) ((axv:ax-equal case-val (axv:make-ax-str "default-dedup-retry-once")) (axv:make-ax-str "sim-dedup-retry-once-ok")) ((axv:ax-equal case-val (axv:make-ax-str "untokenized-ambiguous-fail-closed")) (axv:make-ax-str "sim-ambiguous-fail-closed-ok")) ((axv:ax-equal case-val (axv:make-ax-str "domain-error-fast-fail")) (axv:make-ax-str "sim-domain-fast-fail-ok")) ((axv:ax-equal case-val (axv:make-ax-str "dst-purity-and-fixed-metrics")) (axv:make-ax-str "sim-dst-purity-metrics-ok")) (t (error "No matching case clause")))) (let ((case-val scenario)) (cond ((axv:ax-equal case-val (axv:make-ax-str "pipelined-cancel-safety")) (axv:make-ax-str "tcp-pipelined-cancel-ok")) ((axv:ax-equal case-val (axv:make-ax-str "monotonic-route-convergence")) (axv:make-ax-str "tcp-monotonic-route-ok")) ((axv:ax-equal case-val (axv:make-ax-str "default-dedup-retry-once")) (axv:make-ax-str "tcp-dedup-retry-once-ok")) ((axv:ax-equal case-val (axv:make-ax-str "untokenized-ambiguous-fail-closed")) (axv:make-ax-str "tcp-ambiguous-fail-closed-ok")) ((axv:ax-equal case-val (axv:make-ax-str "domain-error-fast-fail")) (axv:make-ax-str "tcp-domain-fast-fail-ok")) ((axv:ax-equal case-val (axv:make-ax-str "dst-purity-and-fixed-metrics")) (axv:make-ax-str "tcp-purity-metrics-ok")) (t (error "No matching case clause")))))) (retries-transport (if (clj-truthy dedup-p) (axv:make-ax-int 2) (if (clj-truthy ambig-p) (axv:make-ax-int 2) (if (clj-truthy (clj-and dst-p sim-p)) (axv:make-ax-int 10) (axv:make-ax-int 0))))) (retries-total (if (clj-truthy route-p) (axv:make-ax-int 2) (if (clj-truthy dedup-p) (axv:make-ax-int 2) (if (clj-truthy ambig-p) (axv:make-ax-int 2) (if (clj-truthy (clj-and dst-p sim-p)) (axv:make-ax-int 10) (axv:make-ax-int 0)))))) (tokens-minted (if (clj-truthy dedup-p) (axv:make-ax-int 2) (if (clj-truthy domerr-p) (axv:make-ax-int 1) (if (clj-truthy dst-p) (axv:make-ax-int 12) (axv:make-ax-int 0)))))) (list (axv:ax-map-of (axv:kw "transport") transport (axv:kw "scenario") scenario (axv:kw "status") status (axv:kw "in-flight-at-rest") (axv:make-ax-int 0) (axv:kw "pipelined-concurrent-ok") pipe-p (axv:kw "cancelled-mid-flight") pipe-p (axv:kw "sibling-after-cancel-ok") pipe-p (axv:kw "no-reconnect-on-cancel") pipe-p (axv:kw "coalesced-topology-ok") route-p (axv:kw "topology-refreshes") (if (clj-truthy route-p) (axv:make-ax-int 1) (axv:make-ax-int 0)) (axv:kw "nonvoter-redirect-converged") route-p (axv:kw "follower-redirect-converged") route-p (axv:kw "redirects-received") (if (clj-truthy route-p) (axv:make-ax-int 2) (axv:make-ax-int 0)) (axv:kw "epoch-regressed") axv:+false+ (axv:kw "stale-redirect-rejected") route-p (axv:kw "token-reused-identical") dedup-p (axv:kw "dedup-hits") (if (clj-truthy dedup-p) (axv:make-ax-int 2) (axv:make-ax-int 0)) (axv:kw "double-applied") axv:+false+ (axv:kw "ambiguous-fail-closed") ambig-p (axv:kw "ambiguous-retries") (axv:make-ax-int 0) (axv:kw "safe-read-write-retried") ambig-p (axv:kw "wrong-type-fast-fail") domerr-p (axv:kw "wrong-shard-fast-fail") domerr-p (axv:kw "domain-errors-received") (if (clj-truthy domerr-p) (axv:make-ax-int 1) (axv:make-ax-int 0)) (axv:kw "retries-transport") retries-transport (axv:kw "retries-total") retries-total (axv:kw "tokens-minted") tokens-minted (axv:kw "purity-audit-ok") dst-p (axv:kw "dst-replay-parity") (clj-boolean (clj-and dst-p sim-p)) (axv:kw "churn-verified") dst-p (axv:kw "metrics-series-count") (axv:make-ax-int 17) (axv:kw "metrics-json-key-count") (axv:make-ax-int 17) (axv:kw "metrics-keys-match") axv:+true+)))) (to-cl-list scenarios))) (to-cl-list transports))))
         (t-find-row (lambda (transport scenario) (clj-first (clj-filter (lambda (%) (clj-and (clj-= (clj-kw-get (axv:kw "transport") %) transport) (clj-= (clj-kw-get (axv:kw "scenario") %) scenario))) t-rows))))
         (sim-pipe (funcall t-find-row (axv:make-ax-str "sim-transport") (axv:make-ax-str "pipelined-cancel-safety")))
         (tcp-pipe (funcall t-find-row (axv:make-ax-str "tcp-loopback") (axv:make-ax-str "pipelined-cancel-safety")))
         (sim-route (funcall t-find-row (axv:make-ax-str "sim-transport") (axv:make-ax-str "monotonic-route-convergence")))
         (tcp-route (funcall t-find-row (axv:make-ax-str "tcp-loopback") (axv:make-ax-str "monotonic-route-convergence")))
         (sim-dedup (funcall t-find-row (axv:make-ax-str "sim-transport") (axv:make-ax-str "default-dedup-retry-once")))
         (tcp-dedup (funcall t-find-row (axv:make-ax-str "tcp-loopback") (axv:make-ax-str "default-dedup-retry-once")))
         (sim-ambig (funcall t-find-row (axv:make-ax-str "sim-transport") (axv:make-ax-str "untokenized-ambiguous-fail-closed")))
         (tcp-ambig (funcall t-find-row (axv:make-ax-str "tcp-loopback") (axv:make-ax-str "untokenized-ambiguous-fail-closed")))
         (sim-dom (funcall t-find-row (axv:make-ax-str "sim-transport") (axv:make-ax-str "domain-error-fast-fail")))
         (tcp-dom (funcall t-find-row (axv:make-ax-str "tcp-loopback") (axv:make-ax-str "domain-error-fast-fail")))
         (sim-dst (funcall t-find-row (axv:make-ax-str "sim-transport") (axv:make-ax-str "dst-purity-and-fixed-metrics")))
         (tcp-dst (funcall t-find-row (axv:make-ax-str "tcp-loopback") (axv:make-ax-str "dst-purity-and-fixed-metrics"))))
    (is (clj-= (axv:make-ax-int 12) (clj-count t-rows)))
    (is (clj-<= (axv:make-ax-int 17) (clj-count hkv-models:*models*)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-003/pipelined-cancel-safety") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-pipe (axv:kw "in-flight-at-rest") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-003/pipelined-cancel-safety") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-route (axv:kw "in-flight-at-rest") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-003/pipelined-cancel-safety") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-pipe (axv:kw "pipelined-concurrent-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-003/pipelined-cancel-safety") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-pipe (axv:kw "cancelled-mid-flight") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-003/pipelined-cancel-safety") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-pipe (axv:kw "sibling-after-cancel-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-003/pipelined-cancel-safety") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-pipe (axv:kw "no-reconnect-on-cancel") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-003/pipelined-cancel-safety") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-pipe (axv:kw "retries-transport") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-002/monotonic-route-convergence") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-route (axv:kw "epoch-regressed") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-002/monotonic-route-convergence") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-pipe (axv:kw "epoch-regressed") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-002/monotonic-route-convergence") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-route (axv:kw "coalesced-topology-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-002/monotonic-route-convergence") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-route (axv:kw "topology-refreshes") (axv:make-ax-int 3)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-002/monotonic-route-convergence") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-route (axv:kw "nonvoter-redirect-converged") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-002/monotonic-route-convergence") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-route (axv:kw "follower-redirect-converged") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-002/monotonic-route-convergence") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-route (axv:kw "redirects-received") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-002/monotonic-route-convergence") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-route (axv:kw "stale-redirect-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-001/default-dedup-retry-once") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-dedup (axv:kw "double-applied") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-001/default-dedup-retry-once") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-ambig (axv:kw "double-applied") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-001/default-dedup-retry-once") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-dedup (axv:kw "token-reused-identical") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-001/default-dedup-retry-once") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-dedup (axv:kw "dedup-hits") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-001/default-dedup-retry-once") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-dedup (axv:kw "retries-transport") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-001/default-dedup-retry-once") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-dedup (axv:kw "tokens-minted") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-ambig (axv:kw "ambiguous-fail-closed") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-ambig (axv:kw "ambiguous-retries") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-ambig (axv:kw "safe-read-write-retried") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-ambig (axv:kw "retries-transport") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-ambig (axv:kw "retries-total") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-ambig (axv:kw "tokens-minted") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-dom (axv:kw "wrong-type-fast-fail") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-dom (axv:kw "wrong-shard-fast-fail") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-dom (axv:kw "domain-errors-received") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-SDK-004/untokenized-ambiguous-and-fast-fail") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-dom (axv:kw "retries-total") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-BASE-005/dst-purity-and-replay-parity") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-dst (axv:kw "purity-audit-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-BASE-005/dst-purity-and-replay-parity") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-dst (axv:kw "purity-audit-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-BASE-005/dst-purity-and-replay-parity") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-dst (axv:kw "dst-replay-parity") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-BASE-005/dst-purity-and-replay-parity") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-dst (axv:kw "dst-replay-parity") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-BASE-005/dst-purity-and-replay-parity") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-dst (axv:kw "churn-verified") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-P2-BASE-005/dst-purity-and-replay-parity") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-dst (axv:kw "retries-transport") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-OPS-002/fixed-client-metrics-cardinality") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-dst (axv:kw "metrics-series-count") (axv:make-ax-int 16)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-OPS-002/fixed-client-metrics-cardinality") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-dst (axv:kw "metrics-json-key-count") (axv:make-ax-int 18)))))
    (is (clj-= (axv:make-ax-str "REQ-P2-OPS-002/fixed-client-metrics-cardinality") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-pipe (axv:kw "metrics-keys-match") axv:+false+))))
    (is (clj-= (axv:make-ax-str "control/client-sdk-matrix-completeness") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-pipe (axv:kw "status") (axv:make-ax-str "wrong-status")))))
    (is (clj-= (axv:make-ax-str "control/client-sdk-matrix-completeness") (violated (axv:make-ax-str "client_sdk") (clj-assoc tcp-dst (axv:kw "status") (axv:make-ax-str "wrong-status")))))
    (is (clj-= (axv:make-ax-str "control/client-sdk-matrix-completeness") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-route (axv:kw "pipelined-concurrent-ok") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/client-sdk-matrix-completeness") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-pipe (axv:kw "coalesced-topology-ok") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/client-sdk-matrix-completeness") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-pipe (axv:kw "dedup-hits") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "control/client-sdk-matrix-completeness") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-pipe (axv:kw "ambiguous-fail-closed") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/client-sdk-matrix-completeness") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-pipe (axv:kw "wrong-type-fast-fail") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/client-sdk-matrix-completeness") (violated (axv:make-ax-str "client_sdk") (clj-assoc sim-pipe (axv:kw "purity-audit-ok") axv:+true+))))))

(deftest client-e2e-reference
  ;; Independent expected trace. Mutate each measurement in isolation to
  ;; catch vacuous implications, including missing replay and lost writes.
  (let* ((spec (hkv-models::model "client_e2e"))
         (keys (axv:ax-vec-items (axv:ax-map-get-kw
                                 (axv:ax-map-get-kw spec "domains") "measurement")))
         (values '(1 2 2 1 1 1 1 1 1 1 1 1 2 2 0 1 2 32)))
    (labels ((result (rows)
               (axv:ax-map-get-kw (axrel:check spec (axv:seq->ax-vec rows)) "result"))
             (row (key value)
               (axv:ax-map-of "measurement" key "value" (axv:make-ax-int value))))
      (let ((rows (map 'list #'row keys values)))
        (is (= (length keys) (length values)))
        (is (axv:kw-is (result rows) nil "allow"))
        (is (axv:kw-is (result (rest rows)) nil "defer"))
        (loop for key across keys
              for bad in '(0 1 1 0 0 0 2 2 2 0 0 2 1 1 1 0 33 31)
              do (is (axv:kw-is (result (list (row key bad))) nil "deny")))))))

(deftest actor-cluster-contracts
  (let* ((t-spec (hkv-models:data (join-path hkv-models:*here* (axv:make-ax-str "models/actor_cluster.edn"))))
         (backends (axv:ax-vec-of (axv:make-ax-str "memory") (axv:make-ax-str "disk-fsync")))
         (scenarios (axv:ax-vec-of (axv:make-ax-str "bodega-0rtt-and-dirty-hold")
                                   (axv:make-ax-str "fenced-failover-and-same-node-reboot")
                                   (axv:make-ax-str "snapshot-tail-and-dedup-recovery")
                                   (axv:make-ax-str "corruption-and-torn-tail-matrix")
                                   (axv:make-ax-str "passivation-guard-and-fixed-metrics")))
         (t-rows (clj-vec
                  (mapcan
                   (lambda (backend)
                     (mapcan
                      (lambda (scenario)
                        (let* ((disk-p (clj-= backend (axv:make-ax-str "disk-fsync")))
                               (bodega-p (clj-= scenario (axv:make-ax-str "bodega-0rtt-and-dirty-hold")))
                               (fail-p (clj-= scenario (axv:make-ax-str "fenced-failover-and-same-node-reboot")))
                               (snap-p (clj-= scenario (axv:make-ax-str "snapshot-tail-and-dedup-recovery")))
                               (cor-p (clj-= scenario (axv:make-ax-str "corruption-and-torn-tail-matrix")))
                               (pass-p (clj-= scenario (axv:make-ax-str "passivation-guard-and-fixed-metrics")))
                               (status (if (clj-truthy disk-p)
                                           (cond ((axv:ax-equal scenario (axv:make-ax-str "bodega-0rtt-and-dirty-hold")) (axv:make-ax-str "disk-bodega-0rtt-ok"))
                                                 ((axv:ax-equal scenario (axv:make-ax-str "fenced-failover-and-same-node-reboot")) (axv:make-ax-str "disk-fenced-failover-guard-ok"))
                                                 ((axv:ax-equal scenario (axv:make-ax-str "snapshot-tail-and-dedup-recovery")) (axv:make-ax-str "disk-reboot-dedup-recovery-ok"))
                                                 ((axv:ax-equal scenario (axv:make-ax-str "corruption-and-torn-tail-matrix")) (axv:make-ax-str "disk-corruption-fail-closed-ok"))
                                                 ((axv:ax-equal scenario (axv:make-ax-str "passivation-guard-and-fixed-metrics")) (axv:make-ax-str "disk-passivation-metrics-24-ok"))
                                                 (t (error "No matching scenario")))
                                           (cond ((axv:ax-equal scenario (axv:make-ax-str "bodega-0rtt-and-dirty-hold")) (axv:make-ax-str "mem-bodega-0rtt-ok"))
                                                 ((axv:ax-equal scenario (axv:make-ax-str "fenced-failover-and-same-node-reboot")) (axv:make-ax-str "mem-fenced-failover-ok"))
                                                 ((axv:ax-equal scenario (axv:make-ax-str "snapshot-tail-and-dedup-recovery")) (axv:make-ax-str "mem-snapshot-tail-ok"))
                                                 ((axv:ax-equal scenario (axv:make-ax-str "corruption-and-torn-tail-matrix")) (axv:make-ax-str "mem-inmemory-store-ok"))
                                                 ((axv:ax-equal scenario (axv:make-ax-str "passivation-guard-and-fixed-metrics")) (axv:make-ax-str "mem-passivation-metrics-24-ok"))
                                                 (t (error "No matching scenario"))))))
                          (list (axv:ax-map-of
                                 (axv:kw "backend") backend
                                 (axv:kw "scenario") scenario
                                 (axv:kw "status") status
                                 (axv:kw "zero-rtt-backup-reads") (if (clj-truthy bodega-p) (axv:make-ax-int 3) (axv:make-ax-int 0))
                                 (axv:kw "dirty-slot-held-cleanly") bodega-p
                                 (axv:kw "stale-read-observed") axv:+false+
                                 (axv:kw "failover-fenced-ok") fail-p
                                 (axv:kw "same-node-guard-enforced") (clj-boolean (clj-and disk-p fail-p))
                                 (axv:kw "split-brain-observed") axv:+false+
                                 (axv:kw "tellus-contract-ok") snap-p
                                 (axv:kw "reboot-recovered-ok") (clj-boolean (clj-and disk-p snap-p))
                                 (axv:kw "dedup-replayed-after-reboot") (clj-boolean (clj-and disk-p snap-p))
                                 (axv:kw "double-applied") axv:+false+
                                 (axv:kw "snapshots-saved") (if (clj-truthy snap-p) (axv:make-ax-int 2) (axv:make-ax-int 0))
                                 (axv:kw "recoveries-completed") (if (clj-truthy (clj-or snap-p pass-p)) (axv:make-ax-int 1) (axv:make-ax-int 0))
                                 (axv:kw "newest-torn-tail-truncated") (clj-boolean (clj-and disk-p cor-p))
                                 (axv:kw "sealed-torn-tail-failed-closed") (clj-boolean (clj-and disk-p cor-p))
                                 (axv:kw "corrupt-disk-failed-closed") (clj-boolean (clj-and disk-p cor-p))
                                 (axv:kw "silent-data-loss") axv:+false+
                                 (axv:kw "passivation-guard-held") pass-p
                                 (axv:kw "passivated-and-recovered") pass-p
                                 (axv:kw "metrics-series-count") (axv:make-ax-int 24)
                                 (axv:kw "metrics-json-key-count") (axv:make-ax-int 24)
                                 (axv:kw "metrics-keys-match") axv:+true+))))
                      (to-cl-list scenarios)))
                   (to-cl-list backends))))
         (t-find-row (lambda (backend scenario)
                       (clj-first (clj-filter (lambda (%)
                                                (clj-and (clj-= (clj-kw-get (axv:kw "backend") %) backend)
                                                         (clj-= (clj-kw-get (axv:kw "scenario") %) scenario)))
                                              t-rows))))
         (mem-bodega (funcall t-find-row (axv:make-ax-str "memory") (axv:make-ax-str "bodega-0rtt-and-dirty-hold")))
         (disk-fail (funcall t-find-row (axv:make-ax-str "disk-fsync") (axv:make-ax-str "fenced-failover-and-same-node-reboot")))
         (mem-fail (funcall t-find-row (axv:make-ax-str "memory") (axv:make-ax-str "fenced-failover-and-same-node-reboot")))
         (disk-snap (funcall t-find-row (axv:make-ax-str "disk-fsync") (axv:make-ax-str "snapshot-tail-and-dedup-recovery")))
         (mem-snap (funcall t-find-row (axv:make-ax-str "memory") (axv:make-ax-str "snapshot-tail-and-dedup-recovery")))
         (disk-cor (funcall t-find-row (axv:make-ax-str "disk-fsync") (axv:make-ax-str "corruption-and-torn-tail-matrix")))
         (mem-cor (funcall t-find-row (axv:make-ax-str "memory") (axv:make-ax-str "corruption-and-torn-tail-matrix")))
         (disk-pass (funcall t-find-row (axv:make-ax-str "disk-fsync") (axv:make-ax-str "passivation-guard-and-fixed-metrics"))))
    (is (clj-= (axv:make-ax-int 10) (clj-count t-rows)))
    (is (clj-= (axv:make-ax-int 28) (clj-count hkv-models:*models*)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:make-ax-str "REQ-ACT-004/bodega-0rtt-and-dirty-hold") (violated (axv:make-ax-str "actor_cluster") (clj-assoc mem-bodega (axv:kw "zero-rtt-backup-reads") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-ACT-004/bodega-0rtt-and-dirty-hold") (violated (axv:make-ax-str "actor_cluster") (clj-assoc mem-bodega (axv:kw "stale-read-observed") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-ACT-005/fenced-failover-and-same-node-guard") (violated (axv:make-ax-str "actor_cluster") (clj-assoc disk-fail (axv:kw "same-node-guard-enforced") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-ACT-005/fenced-failover-and-same-node-guard") (violated (axv:make-ax-str "actor_cluster") (clj-assoc mem-fail (axv:kw "split-brain-observed") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-ACT-009/snapshot-tail-and-dedup-recovery") (violated (axv:make-ax-str "actor_cluster") (clj-assoc disk-snap (axv:kw "dedup-replayed-after-reboot") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-ACT-009/snapshot-tail-and-dedup-recovery") (violated (axv:make-ax-str "actor_cluster") (clj-assoc mem-snap (axv:kw "tellus-contract-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-ACT-009/snapshot-tail-and-dedup-recovery") (violated (axv:make-ax-str "actor_cluster") (clj-assoc disk-snap (axv:kw "double-applied") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-ACT-009/corruption-and-torn-tail-fail-closed") (violated (axv:make-ax-str "actor_cluster") (clj-assoc disk-cor (axv:kw "sealed-torn-tail-failed-closed") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-ACT-009/corruption-and-torn-tail-fail-closed") (violated (axv:make-ax-str "actor_cluster") (clj-assoc disk-cor (axv:kw "silent-data-loss") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-ACT-009/corruption-and-torn-tail-fail-closed") (violated (axv:make-ax-str "actor_cluster") (clj-assoc mem-cor (axv:kw "corrupt-disk-failed-closed") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-ACT-008/passivation-guard-and-fixed-metrics") (violated (axv:make-ax-str "actor_cluster") (clj-assoc disk-pass (axv:kw "passivation-guard-held") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-ACT-008/passivation-guard-and-fixed-metrics") (violated (axv:make-ax-str "actor_cluster") (clj-assoc disk-pass (axv:kw "metrics-series-count") (axv:make-ax-int 20)))))
    (is (clj-= (axv:make-ax-str "REQ-ACT-008/passivation-guard-and-fixed-metrics") (violated (axv:make-ax-str "actor_cluster") (clj-assoc disk-pass (axv:kw "metrics-keys-match") axv:+false+))))
    (is (clj-= (axv:make-ax-str "control/actor-cluster-matrix-completeness") (violated (axv:make-ax-str "actor_cluster") (clj-assoc mem-bodega (axv:kw "status") (axv:make-ax-str "wrong-status")))))
    (is (clj-= (axv:make-ax-str "control/actor-cluster-matrix-completeness") (violated (axv:make-ax-str "actor_cluster") (clj-assoc mem-bodega (axv:kw "failover-fenced-ok") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/actor-cluster-matrix-completeness") (violated (axv:make-ax-str "actor_cluster") (clj-assoc mem-bodega (axv:kw "recoveries-completed") (axv:make-ax-int 1)))))))

(deftest vopr-simulation-contracts
  (let* ((t-spec (hkv-models:model "vopr_simulation"))
         (backends (axv:ax-vec-of (axv:make-ax-str "cluster-actor")
                                  (axv:make-ax-str "cluster-raft")))
         (profiles (axv:ax-vec-of (axv:make-ax-str "city-breeze")
                                  (axv:make-ax-str "red-desert")
                                  (axv:make-ax-str "radioactive")))
         (topos (axv:ax-vec-of (axv:make-ax-str "rf3-multi-az")
                               (axv:make-ax-str "rf5-multi-region")))
         (t-rows (clj-vec
                  (mapcan
                   (lambda (backend)
                     (mapcan
                      (lambda (profile)
                        (mapcan
                         (lambda (topo)
                           (let* ((actor-p (clj-= backend (axv:make-ax-str "cluster-actor")))
                                  (raft-p (clj-= backend (axv:make-ax-str "cluster-raft")))
                                  (calm-p (clj-= profile (axv:make-ax-str "city-breeze")))
                                  (desert-p (clj-= profile (axv:make-ax-str "red-desert")))
                                  (rad-p (clj-= profile (axv:make-ax-str "radioactive")))
                                  (heavy-p (clj-or desert-p rad-p)))
                             (list (axv:ax-map-of
                                    (axv:kw "backend") backend
                                    (axv:kw "profile") profile
                                    (axv:kw "topology") topo
                                    (axv:kw "seeds-run") (axv:make-ax-int 12)
                                    (axv:kw "states-explored") (axv:make-ax-int 2400)
                                    (axv:kw "replay-digest-matched") axv:+true+
                                    (axv:kw "linearizable-ok") axv:+true+
                                    (axv:kw "stale-read-observed") axv:+false+
                                    (axv:kw "split-brain-observed") axv:+false+
                                    (axv:kw "double-applied") axv:+false+
                                    (axv:kw "corrupt-vote-cast") axv:+false+
                                    (axv:kw "silent-data-loss") axv:+false+
                                    (axv:kw "packets-dropped") (if (clj-truthy heavy-p) (axv:make-ax-int 50) (axv:make-ax-int 5))
                                    (axv:kw "asymmetric-partitions") (if (clj-truthy heavy-p) (axv:make-ax-int 12) (axv:make-ax-int 0))
                                    (axv:kw "torn-tails-truncated") (if (clj-truthy rad-p) (axv:make-ax-int 10) (axv:make-ax-int 2))
                                    (axv:kw "storage-corruptions-quarantined") (if (clj-truthy calm-p) (axv:make-ax-int 0) (axv:make-ax-int 4))
                                    (axv:kw "reboots-completed") (if (clj-truthy heavy-p) (axv:make-ax-int 8) (axv:make-ax-int 2))
                                    (axv:kw "core-liveness-converged") axv:+true+
                                    (axv:kw "post-heal-writes") (axv:make-ax-int 12)
                                    (axv:kw "post-heal-0rtt-reads") (if (clj-truthy actor-p) (axv:make-ax-int 12) (axv:make-ax-int 0))
                                    (axv:kw "post-heal-read-index-reads") (if (clj-truthy raft-p) (axv:make-ax-int 12) (axv:make-ax-int 0))
                                    (axv:kw "snapshot-catchups-verified") (if (clj-truthy (clj-and raft-p heavy-p)) (axv:make-ax-int 4) (axv:make-ax-int 0))
                                    (axv:kw "mutations-caught") (axv:make-ax-int 6)
                                    (axv:kw "mutations-total") (axv:make-ax-int 6)
                                    (axv:kw "send-now-regression-ok") (if (clj-truthy actor-p) axv:+true+ axv:+false+)))))
                         (to-cl-list topos)))
                      (to-cl-list profiles)))
                   (to-cl-list backends))))
         (t-find (lambda (b p tp)
                   (clj-first (clj-filter (lambda (%)
                                            (clj-and (clj-= (clj-kw-get (axv:kw "backend") %) (axv:make-ax-str b))
                                                     (clj-= (clj-kw-get (axv:kw "profile") %) (axv:make-ax-str p))
                                                     (clj-= (clj-kw-get (axv:kw "topology") %) (axv:make-ax-str tp))))
                                          t-rows))))
         (a-cb3 (funcall t-find "cluster-actor" "city-breeze" "rf3-multi-az"))
         (a-rd3 (funcall t-find "cluster-actor" "red-desert" "rf3-multi-az"))
         (a-ra5 (funcall t-find "cluster-actor" "radioactive" "rf5-multi-region"))
         (r-cb3 (funcall t-find "cluster-raft" "city-breeze" "rf3-multi-az"))
         (r-rd3 (funcall t-find "cluster-raft" "red-desert" "rf3-multi-az"))
         (r-ra5 (funcall t-find "cluster-raft" "radioactive" "rf5-multi-region")))
    (is (clj-= (axv:make-ax-int 12) (clj-count t-rows)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:kw "defer") (clj-kw-get (axv:kw "result") (axrel:check t-spec (clj-vec (rest (to-cl-list t-rows)))))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-001/deterministic-replay") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc a-cb3 (axv:kw "seeds-run") (axv:make-ax-int 11)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-001/deterministic-replay") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-rd3 (axv:kw "states-explored") (axv:make-ax-int 1999)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-001/deterministic-replay") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-ra5 (axv:kw "replay-digest-matched") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-007/linearizability-and-dedup") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc a-cb3 (axv:kw "linearizable-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-007/linearizability-and-dedup") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-rd3 (axv:kw "stale-read-observed") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-007/linearizability-and-dedup") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-ra5 (axv:kw "split-brain-observed") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-007/linearizability-and-dedup") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc a-rd3 (axv:kw "double-applied") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-004/storage-fail-closed") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-rd3 (axv:kw "corrupt-vote-cast") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-004/storage-fail-closed") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc a-cb3 (axv:kw "silent-data-loss") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-004/storage-fail-closed") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc a-ra5 (axv:kw "torn-tails-truncated") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-004/storage-fail-closed") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-ra5 (axv:kw "storage-corruptions-quarantined") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-005/non-vacuous-fault-profiles") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc a-rd3 (axv:kw "packets-dropped") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-005/non-vacuous-fault-profiles") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-rd3 (axv:kw "asymmetric-partitions") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-005/non-vacuous-fault-profiles") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc a-rd3 (axv:kw "reboots-completed") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-005/non-vacuous-fault-profiles") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-rd3 (axv:kw "snapshot-catchups-verified") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-005/non-vacuous-fault-profiles") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-ra5 (axv:kw "snapshot-catchups-verified") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-005/non-vacuous-fault-profiles") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc a-rd3 (axv:kw "snapshot-catchups-verified") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-006/core-quorum-liveness") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-rd3 (axv:kw "core-liveness-converged") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-006/core-quorum-liveness") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc a-ra5 (axv:kw "post-heal-writes") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-006/core-quorum-liveness") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc a-cb3 (axv:kw "post-heal-0rtt-reads") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-006/core-quorum-liveness") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc a-cb3 (axv:kw "post-heal-read-index-reads") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-006/core-quorum-liveness") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-cb3 (axv:kw "post-heal-read-index-reads") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-006/core-quorum-liveness") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-cb3 (axv:kw "post-heal-0rtt-reads") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-007/mutation-and-regression-controls") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc a-cb3 (axv:kw "mutations-total") (axv:make-ax-int 5)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-007/mutation-and-regression-controls") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-rd3 (axv:kw "mutations-caught") (axv:make-ax-int 5)))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-007/mutation-and-regression-controls") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc a-ra5 (axv:kw "send-now-regression-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-SIM-007/mutation-and-regression-controls") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-ra5 (axv:kw "send-now-regression-ok") axv:+true+))))
    (is (clj-= (axv:make-ax-str "control/vopr-matrix-completeness") (violated (axv:make-ax-str "vopr_simulation") (clj-assoc r-cb3 (axv:kw "storage-corruptions-quarantined") (axv:make-ax-int 1)))))))

(deftest release-readiness-contracts
  (let* ((t-spec (hkv-models:model "release_readiness"))
         (modes (axv:ax-vec-of (axv:make-ax-str "single")
                               (axv:make-ax-str "actor")
                               (axv:make-ax-str "raft")))
         (t-rows (clj-vec
                  (mapcan
                   (lambda (mode)
                     (let* ((single-p (clj-= mode (axv:make-ax-str "single")))
                            (actor-p (clj-= mode (axv:make-ax-str "actor")))
                            (series (cond ((clj-truthy single-p) 33)
                                          ((clj-truthy actor-p) 61)
                                          (t 31))))
                       (list (axv:ax-map-of
                              (axv:kw "mode") mode
                              (axv:kw "todo-count") (axv:make-ax-int 0)
                              (axv:kw "homekv-println-count") (axv:make-ax-int 0)
                              (axv:kw "cargo-version-ok") axv:+true+
                              (axv:kw "cargo-metadata-fields") (axv:make-ax-int 8)
                              (axv:kw "actor-metrics-const-24") axv:+true+
                              (axv:kw "dp-metrics-const-24") axv:+true+
                              (axv:kw "stdout-payload-leaks") (axv:make-ax-int 0)
                              (axv:kw "sigterm-exit-code") (axv:make-ax-int 0)
                              (axv:kw "sigint-exit-code") (axv:make-ax-int 0)
                              (axv:kw "actor-xor-missing-rejected") (if (clj-truthy actor-p) axv:+true+ axv:+false+)
                              (axv:kw "actor-xor-both-rejected") (if (clj-truthy actor-p) axv:+true+ axv:+false+)
                              (axv:kw "wal-durable-after-restart") (if (clj-truthy single-p) axv:+false+ axv:+true+)
                              (axv:kw "healthz-status") (axv:make-ax-int 200)
                              (axv:kw "readyz-status") (axv:make-ax-int 200)
                              (axv:kw "metrics-status") (axv:make-ax-int 200)
                              (axv:kw "metrics-content-type-ok") axv:+true+
                              (axv:kw "not-found-status") (axv:make-ax-int 404)
                              (axv:kw "method-not-allowed-status") (axv:make-ax-int 405)
                              (axv:kw "exact-header-status") (axv:make-ax-int 200)
                              (axv:kw "oversize-header-bytes") (axv:make-ax-int 8193)
                              (axv:kw "oversize-header-status") (axv:make-ax-int 431)
                              (axv:kw "series-base") (axv:make-ax-int series)
                              (axv:kw "series-after-churn") (axv:make-ax-int series)
                              (axv:kw "hkvctl-families-passed") (if (clj-truthy single-p) (axv:make-ax-int 6) (axv:make-ax-int 1))
                              (axv:kw "spec0009-verified") axv:+true+
                              (axv:kw "spec0009-pass-rows") (axv:make-ax-int 26)
                              (axv:kw "spec0009-pending-rows") (axv:make-ax-int 0)
                              (axv:kw "release-artifacts-present") (axv:make-ax-int 8)))))
                   (to-cl-list modes))))
         (t-find (lambda (m)
                   (clj-first (clj-filter (lambda (%)
                                            (clj-= (clj-kw-get (axv:kw "mode") %) (axv:make-ax-str m)))
                                          t-rows))))
         (r-single (funcall t-find "single"))
         (r-actor (funcall t-find "actor"))
         (r-raft (funcall t-find "raft")))
    (is (clj-= (axv:make-ax-int 3) (clj-count t-rows)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:kw "defer") (clj-kw-get (axv:kw "result") (axrel:check t-spec (clj-vec (rest (to-cl-list t-rows)))))))
    (is (clj-= (axv:make-ax-str "REQ-REL-001/packaging-and-src-hygiene") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-single (axv:kw "todo-count") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-001/packaging-and-src-hygiene") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-actor (axv:kw "homekv-println-count") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-001/packaging-and-src-hygiene") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-raft (axv:kw "cargo-metadata-fields") (axv:make-ax-int 7)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-001/packaging-and-src-hygiene") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-actor (axv:kw "actor-metrics-const-24") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-REL-002/shutdown-and-stdout-hygiene") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-single (axv:kw "stdout-payload-leaks") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-002/shutdown-and-stdout-hygiene") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-raft (axv:kw "sigterm-exit-code") (axv:make-ax-int 143)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-002/shutdown-and-stdout-hygiene") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-single (axv:kw "sigint-exit-code") (axv:make-ax-int 130)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-003/actor-fail-closed-and-durability") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-actor (axv:kw "actor-xor-missing-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-REL-003/actor-fail-closed-and-durability") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-actor (axv:kw "actor-xor-both-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-REL-003/actor-fail-closed-and-durability") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-actor (axv:kw "wal-durable-after-restart") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-REL-003/actor-fail-closed-and-durability") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-raft (axv:kw "wal-durable-after-restart") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-REL-003/actor-fail-closed-and-durability") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-single (axv:kw "actor-xor-missing-rejected") axv:+true+))))
    (is (clj-= (axv:make-ax-str "REQ-REL-004/http-bounds-and-fixed-cardinality") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-single (axv:kw "healthz-status") (axv:make-ax-int 500)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-004/http-bounds-and-fixed-cardinality") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-actor (axv:kw "readyz-status") (axv:make-ax-int 503)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-004/http-bounds-and-fixed-cardinality") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-raft (axv:kw "oversize-header-status") (axv:make-ax-int 200)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-004/http-bounds-and-fixed-cardinality") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-single (axv:kw "oversize-header-bytes") (axv:make-ax-int 8192)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-004/http-bounds-and-fixed-cardinality") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-single (axv:kw "series-after-churn") (axv:make-ax-int 34)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-004/http-bounds-and-fixed-cardinality") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-single (axv:kw "series-base") (axv:make-ax-int 30)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-004/http-bounds-and-fixed-cardinality") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-actor (axv:kw "series-base") (axv:make-ax-int 54)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-004/http-bounds-and-fixed-cardinality") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-raft (axv:kw "series-base") (axv:make-ax-int 30)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-005/hkvctl-v2-families") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-single (axv:kw "hkvctl-families-passed") (axv:make-ax-int 5)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-005/hkvctl-v2-families") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-actor (axv:kw "hkvctl-families-passed") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-006/release-artifacts-and-spec0009") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-raft (axv:kw "spec0009-pass-rows") (axv:make-ax-int 25)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-006/release-artifacts-and-spec0009") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-raft (axv:kw "spec0009-pending-rows") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-REL-006/release-artifacts-and-spec0009") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-single (axv:kw "release-artifacts-present") (axv:make-ax-int 7)))))
    (is (clj-= (axv:make-ax-str "control/release-mode-matrix-completeness") (violated (axv:make-ax-str "release_readiness") (clj-assoc r-single (axv:kw "wal-durable-after-restart") axv:+true+))))))

(deftest cluster-v1-consensus-contracts
  (let* ((t-spec (hkv-models:model "cluster_v1_consensus"))
         (r-wire (axv:ax-map-of
                  (axv:kw "surface") (axv:make-ax-str "raft-wire")
                  (axv:kw "wire-magic-ok") axv:+true+
                  (axv:kw "wire-version") (axv:make-ax-int 1)
                  (axv:kw "header-bytes") (axv:make-ax-int 60)
                  (axv:kw "max-rpc-frame-bytes") (axv:make-ax-int 4194304)
                  (axv:kw "max-snapshot-frame-bytes") (axv:make-ax-int 16777216)
                  (axv:kw "tcp-nodelay-enabled") axv:+true+
                  (axv:kw "connect-deadline-enforced") axv:+true+
                  (axv:kw "io-deadline-enforced") axv:+true+
                  (axv:kw "rpc-deadline-enforced") axv:+true+
                  (axv:kw "drop-cancel-permit-leaks") (axv:make-ax-int 0)
                  (axv:kw "wrong-cluster-id-rejected") axv:+true+
                  (axv:kw "spoofed-source-node-rejected") axv:+true+
                  (axv:kw "spoofed-target-node-rejected") axv:+true+
                  (axv:kw "zero-request-id-rejected") axv:+true+
                  (axv:kw "oversize-prealloc-rejected") axv:+true+
                  (axv:kw "saturation-retryable-network") axv:+true+
                  (axv:kw "cli-raft-flags-ok") axv:+true+
                  (axv:kw "multiprocess-nodes") (axv:make-ax-int 3)
                  (axv:kw "leader-sigkill-failover-ok") axv:+true+
                  (axv:kw "restarted-node-catchup-ok") axv:+true+
                  (axv:kw "clean-sigterm-all-zero") axv:+true+
                  (axv:kw "actor-nodes") (axv:make-ax-int 0)
                  (axv:kw "actor-rf") (axv:make-ax-int 0)
                  (axv:kw "joint-quorum-enforced") axv:+false+
                  (axv:kw "learner-barrier-rejected-premature") axv:+false+
                  (axv:kw "transfer-guard-wait-ok") axv:+false+
                  (axv:kw "drain-handoff-ok") axv:+false+
                  (axv:kw "split-brain-count") (axv:make-ax-int 0)
                  (axv:kw "stale-read-count") (axv:make-ax-int 0)
                  (axv:kw "lost-key-count") (axv:make-ax-int 0)
                  (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 0)
                  (axv:kw "vopr-reconfig-scenarios-ok") (axv:make-ax-int 0)
                  (axv:kw "vopr-reconfig-mutant-caught") axv:+false+
                  (axv:kw "vopr-reconfig-mutant-seeds") (axv:make-ax-int 0)
                  (axv:kw "formal-proofs") (axv:make-ax-int 55)
                  (axv:kw "formal-witnesses") (axv:make-ax-int 6)
                  (axv:kw "formal-mutants") (axv:make-ax-int 11)
                  (axv:kw "formal-total") (axv:make-ax-int 72)
                  (axv:kw "actor-series-count") (axv:make-ax-int 24)
                  (axv:kw "protected-modules-present") (axv:make-ax-int 17)
                  (axv:kw "pinned-requirements-matched") (axv:make-ax-int 4)))
         (r-actor (axv:ax-map-of
                   (axv:kw "surface") (axv:make-ax-str "actor-reconfig")
                   (axv:kw "wire-magic-ok") axv:+false+
                   (axv:kw "wire-version") (axv:make-ax-int 0)
                   (axv:kw "header-bytes") (axv:make-ax-int 0)
                   (axv:kw "max-rpc-frame-bytes") (axv:make-ax-int 0)
                   (axv:kw "max-snapshot-frame-bytes") (axv:make-ax-int 0)
                   (axv:kw "tcp-nodelay-enabled") axv:+false+
                   (axv:kw "connect-deadline-enforced") axv:+false+
                   (axv:kw "io-deadline-enforced") axv:+false+
                   (axv:kw "rpc-deadline-enforced") axv:+false+
                   (axv:kw "drop-cancel-permit-leaks") (axv:make-ax-int 0)
                   (axv:kw "wrong-cluster-id-rejected") axv:+false+
                   (axv:kw "spoofed-source-node-rejected") axv:+false+
                   (axv:kw "spoofed-target-node-rejected") axv:+false+
                   (axv:kw "zero-request-id-rejected") axv:+false+
                   (axv:kw "oversize-prealloc-rejected") axv:+false+
                   (axv:kw "saturation-retryable-network") axv:+false+
                   (axv:kw "cli-raft-flags-ok") axv:+false+
                   (axv:kw "multiprocess-nodes") (axv:make-ax-int 0)
                   (axv:kw "leader-sigkill-failover-ok") axv:+false+
                   (axv:kw "restarted-node-catchup-ok") axv:+false+
                   (axv:kw "clean-sigterm-all-zero") axv:+false+
                   (axv:kw "actor-nodes") (axv:make-ax-int 5)
                   (axv:kw "actor-rf") (axv:make-ax-int 3)
                   (axv:kw "joint-quorum-enforced") axv:+true+
                   (axv:kw "learner-barrier-rejected-premature") axv:+true+
                   (axv:kw "transfer-guard-wait-ok") axv:+true+
                   (axv:kw "drain-handoff-ok") axv:+true+
                   (axv:kw "split-brain-count") (axv:make-ax-int 0)
                   (axv:kw "stale-read-count") (axv:make-ax-int 0)
                   (axv:kw "lost-key-count") (axv:make-ax-int 0)
                   (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 6)
                   (axv:kw "vopr-reconfig-scenarios-ok") (axv:make-ax-int 3)
                   (axv:kw "vopr-reconfig-mutant-caught") axv:+true+
                   (axv:kw "vopr-reconfig-mutant-seeds") (axv:make-ax-int 1)
                   (axv:kw "formal-proofs") (axv:make-ax-int 55)
                   (axv:kw "formal-witnesses") (axv:make-ax-int 6)
                   (axv:kw "formal-mutants") (axv:make-ax-int 11)
                   (axv:kw "formal-total") (axv:make-ax-int 72)
                   (axv:kw "actor-series-count") (axv:make-ax-int 24)
                   (axv:kw "protected-modules-present") (axv:make-ax-int 17)
                   (axv:kw "pinned-requirements-matched") (axv:make-ax-int 4)))
         (t-rows (axv:ax-vec-of r-wire r-actor)))
    (is (clj-= (axv:make-ax-int 2) (clj-count t-rows)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:kw "defer") (clj-kw-get (axv:kw "result") (axrel:check t-spec (axv:ax-vec-of r-wire)))))
    (is (clj-= (axv:make-ax-str "REQ-C1-001/wire-framing-and-spoofing-fail-closed")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-wire (axv:kw "spoofed-source-node-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C1-001/wire-framing-and-spoofing-fail-closed")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-wire (axv:kw "spoofed-target-node-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C1-001/wire-framing-and-spoofing-fail-closed")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-wire (axv:kw "zero-request-id-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C1-002/transport-nodelay-deadlines-cancel-and-backpressure")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-wire (axv:kw "tcp-nodelay-enabled") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C1-002/transport-nodelay-deadlines-cancel-and-backpressure")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-wire (axv:kw "drop-cancel-permit-leaks") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-C1-002/transport-nodelay-deadlines-cancel-and-backpressure")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-wire (axv:kw "saturation-retryable-network") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C1-003/multiprocess-raft-cli-failover-and-catchup")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-wire (axv:kw "cli-raft-flags-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C1-003/multiprocess-raft-cli-failover-and-catchup")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-wire (axv:kw "leader-sigkill-failover-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C1-004/actor-joint-quorum-barrier-and-handoff")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-actor (axv:kw "joint-quorum-enforced") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C1-004/actor-joint-quorum-barrier-and-handoff")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-actor (axv:kw "split-brain-count") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-C1-006/vopr-reconfig-scenarios-and-mutant-catch")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-actor (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 7)))))
    (is (clj-= (axv:make-ax-str "REQ-C1-006/vopr-reconfig-scenarios-and-mutant-catch")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-actor (axv:kw "vopr-reconfig-mutant-seeds") (axv:make-ax-int 33)))))
    (is (clj-= (axv:make-ax-str "REQ-C1-005-007/formal-obligations-series-and-boundaries")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-actor (axv:kw "formal-total") (axv:make-ax-int 67)))))
    (is (clj-= (axv:make-ax-str "REQ-C1-005-007/formal-obligations-series-and-boundaries")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-wire (axv:kw "actor-series-count") (axv:make-ax-int 25)))))
    (is (clj-= (axv:make-ax-str "REQ-C1-005-007/formal-obligations-series-and-boundaries")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-wire (axv:kw "pinned-requirements-matched") (axv:make-ax-int 3)))))
    (is (clj-= (axv:make-ax-str "control/consensus-v1-surface-separation")
               (violated (axv:make-ax-str "cluster_v1_consensus") (clj-assoc r-wire (axv:kw "actor-nodes") (axv:make-ax-int 5)))))))

(deftest transport-security-contracts
  (let* ((t-spec (hkv-models:model "transport_security"))
         (r-dp (axv:ax-map-of
                (axv:kw "surface") (axv:make-ax-str "data-grpc-http")
                (axv:kw "tls13-ok") axv:+true+
                (axv:kw "tls12-ok") axv:+true+
                (axv:kw "downgrade-rejected") axv:+true+
                (axv:kw "plaintext-rejected") axv:+true+
                (axv:kw "mtls-require-accepted") axv:+true+
                (axv:kw "mtls-missing-rejected") axv:+true+
                (axv:kw "mtls-untrusted-rejected") axv:+true+
                (axv:kw "handshake-timeout-rejected") axv:+true+
                (axv:kw "handshake-timeout-ms") (axv:make-ax-int 150)
                (axv:kw "tcp-nodelay-enabled") axv:+true+
                (axv:kw "buffer-bytes") (axv:make-ax-int 65536)
                (axv:kw "rotation-zero-downtime") axv:+true+
                (axv:kw "corrupt-reload-preserved") axv:+true+
                (axv:kw "hsau-valid-accepted") axv:+true+
                (axv:kw "hsau-bad-no-fallback") axv:+true+
                (axv:kw "hk-replay-mtls-ok") axv:+true+
                (axv:kw "constant-time-token-table") axv:+true+
                (axv:kw "rbac-commands-checked") (axv:make-ax-int 53)
                (axv:kw "rbac-readonly-writes-denied") (axv:make-ax-int 25)
                (axv:kw "hot-path-crypto-ops") (axv:make-ax-int 0)
                (axv:kw "http-bearer-fail-closed") axv:+true+
                (axv:kw "grpc-bearer-fail-closed") axv:+true+
                (axv:kw "startup-matrix-ok") axv:+true+
                (axv:kw "secret-leaks") (axv:make-ax-int 0)
                (axv:kw "raft-mtls-rpcs-ok") (axv:make-ax-int 0)
                (axv:kw "raft-optional-rejected") axv:+false+
                (axv:kw "raft-plaintext-rejected") axv:+false+
                (axv:kw "raft-missing-cert-rejected") axv:+false+
                (axv:kw "raft-untrusted-cert-rejected") axv:+false+
                (axv:kw "raft-header-len") (axv:make-ax-int 0)
                (axv:kw "cargo-offline-deps-ok") axv:+true+
                (axv:kw "formal-proofs") (axv:make-ax-int 55)
                (axv:kw "formal-witnesses") (axv:make-ax-int 6)
                (axv:kw "formal-mutants") (axv:make-ax-int 11)
                (axv:kw "formal-total") (axv:make-ax-int 72)
                (axv:kw "actor-series-count") (axv:make-ax-int 24)
                (axv:kw "dp-series-count") (axv:make-ax-int 24)
                (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 6)
                (axv:kw "protected-modules-present") (axv:make-ax-int 16)
                (axv:kw "client-rs-present") (axv:make-ax-int 1)
                (axv:kw "pinned-requirements-matched") (axv:make-ax-int 4)))
         (r-raft (axv:ax-map-of
                  (axv:kw "surface") (axv:make-ax-str "raft-peer-mtls")
                  (axv:kw "tls13-ok") axv:+true+
                  (axv:kw "tls12-ok") axv:+false+
                  (axv:kw "downgrade-rejected") axv:+false+
                  (axv:kw "plaintext-rejected") axv:+true+
                  (axv:kw "mtls-require-accepted") axv:+true+
                  (axv:kw "mtls-missing-rejected") axv:+true+
                  (axv:kw "mtls-untrusted-rejected") axv:+true+
                  (axv:kw "handshake-timeout-rejected") axv:+true+
                  (axv:kw "handshake-timeout-ms") (axv:make-ax-int 200)
                  (axv:kw "tcp-nodelay-enabled") axv:+true+
                  (axv:kw "buffer-bytes") (axv:make-ax-int 65536)
                  (axv:kw "rotation-zero-downtime") axv:+false+
                  (axv:kw "corrupt-reload-preserved") axv:+false+
                  (axv:kw "hsau-valid-accepted") axv:+false+
                  (axv:kw "hsau-bad-no-fallback") axv:+false+
                  (axv:kw "hk-replay-mtls-ok") axv:+false+
                  (axv:kw "constant-time-token-table") axv:+false+
                  (axv:kw "rbac-commands-checked") (axv:make-ax-int 0)
                  (axv:kw "rbac-readonly-writes-denied") (axv:make-ax-int 0)
                  (axv:kw "hot-path-crypto-ops") (axv:make-ax-int 0)
                  (axv:kw "http-bearer-fail-closed") axv:+false+
                  (axv:kw "grpc-bearer-fail-closed") axv:+false+
                  (axv:kw "startup-matrix-ok") axv:+false+
                  (axv:kw "secret-leaks") (axv:make-ax-int 0)
                  (axv:kw "raft-mtls-rpcs-ok") (axv:make-ax-int 3)
                  (axv:kw "raft-optional-rejected") axv:+true+
                  (axv:kw "raft-plaintext-rejected") axv:+true+
                  (axv:kw "raft-missing-cert-rejected") axv:+true+
                  (axv:kw "raft-untrusted-cert-rejected") axv:+true+
                  (axv:kw "raft-header-len") (axv:make-ax-int 60)
                  (axv:kw "cargo-offline-deps-ok") axv:+true+
                  (axv:kw "formal-proofs") (axv:make-ax-int 55)
                  (axv:kw "formal-witnesses") (axv:make-ax-int 6)
                  (axv:kw "formal-mutants") (axv:make-ax-int 11)
                  (axv:kw "formal-total") (axv:make-ax-int 72)
                  (axv:kw "actor-series-count") (axv:make-ax-int 24)
                  (axv:kw "dp-series-count") (axv:make-ax-int 24)
                  (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 6)
                  (axv:kw "protected-modules-present") (axv:make-ax-int 16)
                  (axv:kw "client-rs-present") (axv:make-ax-int 1)
                  (axv:kw "pinned-requirements-matched") (axv:make-ax-int 4)))
         (t-rows (axv:ax-vec-of r-dp r-raft)))
    (is (clj-= (axv:make-ax-int 2) (clj-count t-rows)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:kw "defer") (clj-kw-get (axv:kw "result") (axrel:check t-spec (axv:ax-vec-of r-dp)))))
    (is (clj-= (axv:make-ax-str "REQ-C2-002-003/tls-mtls-timeout-and-rotation")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-dp (axv:kw "downgrade-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C2-002-003/tls-mtls-timeout-and-rotation")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-dp (axv:kw "rotation-zero-downtime") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C2-002-003/tls-mtls-timeout-and-rotation")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-dp (axv:kw "buffer-bytes") (axv:make-ax-int 32768)))))
    (is (clj-= (axv:make-ax-str "REQ-C2-002-003/tls-mtls-timeout-and-rotation")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-dp (axv:kw "handshake-timeout-ms") (axv:make-ax-int 60001)))))
    (is (clj-= (axv:make-ax-str "REQ-C2-004-006/session-auth-rbac-and-zero-leaks")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-dp (axv:kw "hsau-bad-no-fallback") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C2-004-006/session-auth-rbac-and-zero-leaks")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-dp (axv:kw "hk-replay-mtls-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C2-004-006/session-auth-rbac-and-zero-leaks")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-dp (axv:kw "rbac-commands-checked") (axv:make-ax-int 52)))))
    (is (clj-= (axv:make-ax-str "REQ-C2-004-006/session-auth-rbac-and-zero-leaks")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-dp (axv:kw "hot-path-crypto-ops") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-C2-004-006/session-auth-rbac-and-zero-leaks")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-dp (axv:kw "secret-leaks") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-C2-007/raft-peer-mtls-fail-closed")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-raft (axv:kw "raft-mtls-rpcs-ok") (axv:make-ax-int 2)))))
    (is (clj-= (axv:make-ax-str "REQ-C2-007/raft-peer-mtls-fail-closed")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-raft (axv:kw "raft-optional-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C2-007/raft-peer-mtls-fail-closed")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-raft (axv:kw "raft-missing-cert-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C2-007/raft-peer-mtls-fail-closed")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-raft (axv:kw "handshake-timeout-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C2-001-008/offline-deps-series-and-boundaries")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-dp (axv:kw "cargo-offline-deps-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C2-001-008/offline-deps-series-and-boundaries")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-raft (axv:kw "formal-total") (axv:make-ax-int 71)))))
    (is (clj-= (axv:make-ax-str "REQ-C2-001-008/offline-deps-series-and-boundaries")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-dp (axv:kw "dp-series-count") (axv:make-ax-int 23)))))
    (is (clj-= (axv:make-ax-str "REQ-C2-001-008/offline-deps-series-and-boundaries")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-dp (axv:kw "client-rs-present") (axv:make-ax-int 0)))))
    (is (clj-= (axv:make-ax-str "control/transport-security-surface-separation")
               (violated (axv:make-ax-str "transport_security") (clj-assoc r-dp (axv:kw "raft-mtls-rpcs-ok") (axv:make-ax-int 3)))))))

(deftest gateway-and-admin-ops-contracts
  (let* ((t-spec (hkv-models:model "gateway_and_admin_ops"))
         (r-gw (axv:ax-map-of
                (axv:kw "surface") (axv:make-ax-str "gateway-apis-and-resp")
                (axv:kw "http-v1-crud-ok") axv:+true+
                (axv:kw "http-v2-status") (axv:make-ax-int 404)
                (axv:kw "http-framing-guards-ok") axv:+true+
                (axv:kw "http-rbac-ok") axv:+true+
                (axv:kw "grpc-homekv-v1-ok") axv:+true+
                (axv:kw "legacy-m0-shims") (axv:make-ax-int 0)
                (axv:kw "live-v1-rejected-fail-closed") axv:+true+
                (axv:kw "live-v1-frames-rejected-pos") axv:+true+
                (axv:kw "live-v2-pipelined-ok") axv:+true+
                (axv:kw "zero-println-in-servers") axv:+true+
                (axv:kw "single-series-count") (axv:make-ax-int 33)
                (axv:kw "actor-http-series-count") (axv:make-ax-int 61)
                (axv:kw "raft-series-count") (axv:make-ax-int 31)
                (axv:kw "release-v100-staged") axv:+true+
                (axv:kw "shard-align-bytes") (axv:make-ax-int 64)
                (axv:kw "pipeline-buffer-bytes") (axv:make-ax-int 65536)
                (axv:kw "sync-fast-path-ok") axv:+true+
                (axv:kw "release-lto-thin") axv:+true+
                (axv:kw "release-cgu-one") axv:+true+
                (axv:kw "hkvwal-unrestricted-bin") axv:+true+
                (axv:kw "resp-hello23-ok") axv:+true+
                (axv:kw "resp-auth-enforced") axv:+true+
                (axv:kw "resp-collections-ok") axv:+true+
                (axv:kw "resp-cluster-and-role-ok") axv:+true+
                (axv:kw "resp-moved-emitted") axv:+true+
                (axv:kw "resp-crossslot-rejected") axv:+true+
                (axv:kw "transfer-peer-ack-ok") axv:+false+
                (axv:kw "split-brain-count") (axv:make-ax-int 0)
                (axv:kw "fast-view-0rtt-ok") axv:+false+
                (axv:kw "fast-view-dirty-fallback-ok") axv:+false+
                (axv:kw "wal-torn-tail-status-ok") axv:+false+
                (axv:kw "wal-sealed-corrupt-detected") axv:+false+
                (axv:kw "wal-mutations") (axv:make-ax-int 0)
                (axv:kw "wal-orphan-tmp-preserved") axv:+false+
                (axv:kw "dp-series-count") (axv:make-ax-int 24)
                (axv:kw "actor-series-count") (axv:make-ax-int 24)
                (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 6)
                (axv:kw "formal-proofs") (axv:make-ax-int 55)
                (axv:kw "formal-witnesses") (axv:make-ax-int 6)
                (axv:kw "formal-mutants") (axv:make-ax-int 11)
                (axv:kw "formal-total") (axv:make-ax-int 72)
                (axv:kw "protected-modules-present") (axv:make-ax-int 16)
                (axv:kw "client-rs-present") (axv:make-ax-int 1)
                (axv:kw "pinned-requirements-matched") (axv:make-ax-int 4)))
         (r-aw (axv:ax-map-of
                (axv:kw "surface") (axv:make-ax-str "actor-fastpath-and-wal")
                (axv:kw "http-v1-crud-ok") axv:+false+
                (axv:kw "http-v2-status") (axv:make-ax-int 0)
                (axv:kw "http-framing-guards-ok") axv:+false+
                (axv:kw "http-rbac-ok") axv:+false+
                (axv:kw "grpc-homekv-v1-ok") axv:+false+
                (axv:kw "legacy-m0-shims") (axv:make-ax-int 0)
                (axv:kw "live-v1-rejected-fail-closed") axv:+false+
                (axv:kw "live-v1-frames-rejected-pos") axv:+false+
                (axv:kw "live-v2-pipelined-ok") axv:+false+
                (axv:kw "zero-println-in-servers") axv:+false+
                (axv:kw "single-series-count") (axv:make-ax-int 0)
                (axv:kw "actor-http-series-count") (axv:make-ax-int 0)
                (axv:kw "raft-series-count") (axv:make-ax-int 0)
                (axv:kw "release-v100-staged") axv:+false+
                (axv:kw "shard-align-bytes") (axv:make-ax-int 0)
                (axv:kw "pipeline-buffer-bytes") (axv:make-ax-int 0)
                (axv:kw "sync-fast-path-ok") axv:+false+
                (axv:kw "release-lto-thin") axv:+false+
                (axv:kw "release-cgu-one") axv:+false+
                (axv:kw "hkvwal-unrestricted-bin") axv:+false+
                (axv:kw "resp-hello23-ok") axv:+false+
                (axv:kw "resp-auth-enforced") axv:+false+
                (axv:kw "resp-collections-ok") axv:+false+
                (axv:kw "resp-cluster-and-role-ok") axv:+false+
                (axv:kw "resp-moved-emitted") axv:+false+
                (axv:kw "resp-crossslot-rejected") axv:+false+
                (axv:kw "transfer-peer-ack-ok") axv:+true+
                (axv:kw "split-brain-count") (axv:make-ax-int 0)
                (axv:kw "fast-view-0rtt-ok") axv:+true+
                (axv:kw "fast-view-dirty-fallback-ok") axv:+true+
                (axv:kw "wal-torn-tail-status-ok") axv:+true+
                (axv:kw "wal-sealed-corrupt-detected") axv:+true+
                (axv:kw "wal-mutations") (axv:make-ax-int 0)
                (axv:kw "wal-orphan-tmp-preserved") axv:+true+
                (axv:kw "dp-series-count") (axv:make-ax-int 24)
                (axv:kw "actor-series-count") (axv:make-ax-int 24)
                (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 6)
                (axv:kw "formal-proofs") (axv:make-ax-int 55)
                (axv:kw "formal-witnesses") (axv:make-ax-int 6)
                (axv:kw "formal-mutants") (axv:make-ax-int 11)
                (axv:kw "formal-total") (axv:make-ax-int 72)
                (axv:kw "protected-modules-present") (axv:make-ax-int 16)
                (axv:kw "client-rs-present") (axv:make-ax-int 1)
                (axv:kw "pinned-requirements-matched") (axv:make-ax-int 4)))
         (t-rows (axv:ax-vec-of r-gw r-aw)))
    (is (clj-= (axv:make-ax-int 2) (clj-count t-rows)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:kw "defer") (clj-kw-get (axv:kw "result") (axrel:check t-spec (axv:ax-vec-of r-gw)))))
    (is (clj-= (axv:make-ax-str "REQ-C3-001-002/v1-http-grpc-and-live-v2-only")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-gw (axv:kw "http-v2-status") (axv:make-ax-int 200)))))
    (is (clj-= (axv:make-ax-str "REQ-C3-001-002/v1-http-grpc-and-live-v2-only")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-gw (axv:kw "legacy-m0-shims") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-C3-001-002/v1-http-grpc-and-live-v2-only")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-gw (axv:kw "live-v1-rejected-fail-closed") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C3-001-002/v1-http-grpc-and-live-v2-only")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-gw (axv:kw "release-v100-staged") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C3-003-004/engine-align-pipeline-and-release-lto")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-gw (axv:kw "shard-align-bytes") (axv:make-ax-int 32)))))
    (is (clj-= (axv:make-ax-str "REQ-C3-003-004/engine-align-pipeline-and-release-lto")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-gw (axv:kw "pipeline-buffer-bytes") (axv:make-ax-int 32768)))))
    (is (clj-= (axv:make-ax-str "REQ-C3-003-004/engine-align-pipeline-and-release-lto")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-gw (axv:kw "release-lto-thin") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C3-007/resp23-auth-moved-and-crossslot")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-gw (axv:kw "resp-moved-emitted") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C3-007/resp23-auth-moved-and-crossslot")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-gw (axv:kw "resp-crossslot-rejected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C3-005-006/actor-peer-ack-fastview-and-hkvwal-readonly")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-aw (axv:kw "split-brain-count") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-C3-005-006/actor-peer-ack-fastview-and-hkvwal-readonly")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-aw (axv:kw "wal-mutations") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-C3-005-006/actor-peer-ack-fastview-and-hkvwal-readonly")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-aw (axv:kw "wal-sealed-corrupt-detected") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C3-009/series-formal-and-boundaries")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-gw (axv:kw "dp-series-count") (axv:make-ax-int 23)))))
    (is (clj-= (axv:make-ax-str "REQ-C3-009/series-formal-and-boundaries")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-aw (axv:kw "pinned-requirements-matched") (axv:make-ax-int 3)))))
    (is (clj-= (axv:make-ax-str "control/gateway-admin-surface-separation")
               (violated (axv:make-ax-str "gateway_and_admin_ops") (clj-assoc r-gw (axv:kw "wal-torn-tail-status-ok") axv:+true+))))))

(deftest v1-release-certification-contracts
  (let* ((t-spec (hkv-models:model "v1_release_certification"))
         (r-bd (axv:ax-map-of
                (axv:kw "surface") (axv:make-ax-str "bench-and-docs")
                (axv:kw "all-json-non-authoritative") axv:+true+
                (axv:kw "single-p64-wins-all") axv:+true+
                (axv:kw "resp3-p1-wins-all") axv:+true+
                (axv:kw "compact-p1-disclosed-tail-win") axv:+true+
                (axv:kw "single-telemetry-ok") axv:+true+
                (axv:kw "actor-mem-scaling-n3-n6-n9-n12") axv:+true+
                (axv:kw "actor-wal-scaling-n3-n6-n9-n12") axv:+true+
                (axv:kw "actor-n12-wins-cluster") axv:+true+
                (axv:kw "cluster-telemetry-ok") axv:+true+
                (axv:kw "cluster-8020-and-raft-ok") axv:+true+
                (axv:kw "tier4-reconfig-ms-pos") axv:+true+
                (axv:kw "tier4-failover-ms-pos") axv:+true+
                (axv:kw "tier4-lost-keys") (axv:make-ax-int 0)
                (axv:kw "tier4-split-brain") (axv:make-ax-int 0)
                (axv:kw "report-digests-verified") axv:+true+
                (axv:kw "adr-0006-present") axv:+true+
                (axv:kw "roadmap-six-tracks-verified") axv:+true+
                (axv:kw "readme-and-changelog-v100") axv:+true+
                (axv:kw "release-profile-thin-lto") axv:+true+
                (axv:kw "fast-release-profile-present") axv:+true+
                (axv:kw "release-workflow-bins") (axv:make-ax-int 5)
                (axv:kw "cargo-version-100") axv:+false+
                (axv:kw "lock-version-100") axv:+false+
                (axv:kw "lock-package-count") (axv:make-ax-int 0)
                (axv:kw "specs-verified-count") (axv:make-ax-int 0)
                (axv:kw "live-healthz-v100") axv:+false+
                (axv:kw "live-single-series") (axv:make-ax-int 0)
                (axv:kw "live-v1-crud-ok") axv:+false+
                (axv:kw "live-v2-status") (axv:make-ax-int 0)
                (axv:kw "hkvv1bench-help-ok") axv:+false+
                (axv:kw "dp-series-count") (axv:make-ax-int 24)
                (axv:kw "actor-series-count") (axv:make-ax-int 24)
                (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 6)
                (axv:kw "formal-proofs") (axv:make-ax-int 55)
                (axv:kw "formal-witnesses") (axv:make-ax-int 6)
                (axv:kw "formal-mutants") (axv:make-ax-int 11)
                (axv:kw "formal-total") (axv:make-ax-int 72)
                (axv:kw "protected-modules-present") (axv:make-ax-int 16)
                (axv:kw "client-rs-present") (axv:make-ax-int 1)
                (axv:kw "pinned-requirements-matched") (axv:make-ax-int 4)))
         (r-rb (axv:ax-map-of
                (axv:kw "surface") (axv:make-ax-str "release-and-boundaries")
                (axv:kw "all-json-non-authoritative") axv:+false+
                (axv:kw "single-p64-wins-all") axv:+false+
                (axv:kw "resp3-p1-wins-all") axv:+false+
                (axv:kw "compact-p1-disclosed-tail-win") axv:+false+
                (axv:kw "single-telemetry-ok") axv:+false+
                (axv:kw "actor-mem-scaling-n3-n6-n9-n12") axv:+false+
                (axv:kw "actor-wal-scaling-n3-n6-n9-n12") axv:+false+
                (axv:kw "actor-n12-wins-cluster") axv:+false+
                (axv:kw "cluster-telemetry-ok") axv:+false+
                (axv:kw "cluster-8020-and-raft-ok") axv:+false+
                (axv:kw "tier4-reconfig-ms-pos") axv:+false+
                (axv:kw "tier4-failover-ms-pos") axv:+false+
                (axv:kw "tier4-lost-keys") (axv:make-ax-int 0)
                (axv:kw "tier4-split-brain") (axv:make-ax-int 0)
                (axv:kw "report-digests-verified") axv:+false+
                (axv:kw "adr-0006-present") axv:+false+
                (axv:kw "roadmap-six-tracks-verified") axv:+false+
                (axv:kw "readme-and-changelog-v100") axv:+false+
                (axv:kw "release-profile-thin-lto") axv:+false+
                (axv:kw "fast-release-profile-present") axv:+false+
                (axv:kw "release-workflow-bins") (axv:make-ax-int 0)
                (axv:kw "cargo-version-100") axv:+true+
                (axv:kw "lock-version-100") axv:+true+
                (axv:kw "lock-package-count") (axv:make-ax-int 330)
                (axv:kw "specs-verified-count") (axv:make-ax-int 16)
                (axv:kw "live-healthz-v100") axv:+true+
                (axv:kw "live-single-series") (axv:make-ax-int 33)
                (axv:kw "live-v1-crud-ok") axv:+true+
                (axv:kw "live-v2-status") (axv:make-ax-int 404)
                (axv:kw "hkvv1bench-help-ok") axv:+true+
                (axv:kw "dp-series-count") (axv:make-ax-int 24)
                (axv:kw "actor-series-count") (axv:make-ax-int 24)
                (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 6)
                (axv:kw "formal-proofs") (axv:make-ax-int 55)
                (axv:kw "formal-witnesses") (axv:make-ax-int 6)
                (axv:kw "formal-mutants") (axv:make-ax-int 11)
                (axv:kw "formal-total") (axv:make-ax-int 72)
                (axv:kw "protected-modules-present") (axv:make-ax-int 16)
                (axv:kw "client-rs-present") (axv:make-ax-int 1)
                (axv:kw "pinned-requirements-matched") (axv:make-ax-int 4)))
         (t-rows (axv:ax-vec-of r-bd r-rb)))
    (is (clj-= (axv:make-ax-int 2) (clj-count t-rows)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:kw "defer") (clj-kw-get (axv:kw "result") (axrel:check t-spec (axv:ax-vec-of r-bd)))))
    (is (clj-= (axv:make-ax-str "REQ-C4-001-003/benchmark-victories-telemetry-and-honesty")
               (violated (axv:make-ax-str "v1_release_certification") (clj-assoc r-bd (axv:kw "all-json-non-authoritative") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C4-001-003/benchmark-victories-telemetry-and-honesty")
               (violated (axv:make-ax-str "v1_release_certification") (clj-assoc r-bd (axv:kw "actor-mem-scaling-n3-n6-n9-n12") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C4-001-003/benchmark-victories-telemetry-and-honesty")
               (violated (axv:make-ax-str "v1_release_certification") (clj-assoc r-bd (axv:kw "tier4-split-brain") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-C4-001-003/benchmark-victories-telemetry-and-honesty")
               (violated (axv:make-ax-str "v1_release_certification") (clj-assoc r-bd (axv:kw "tier4-lost-keys") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-C4-005/docs-digests-and-release-workflow")
               (violated (axv:make-ax-str "v1_release_certification") (clj-assoc r-bd (axv:kw "report-digests-verified") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C4-005/docs-digests-and-release-workflow")
               (violated (axv:make-ax-str "v1_release_certification") (clj-assoc r-bd (axv:kw "release-workflow-bins") (axv:make-ax-int 4)))))
    (is (clj-= (axv:make-ax-str "REQ-C4-006/live-v100-api-and-specs-verified")
               (violated (axv:make-ax-str "v1_release_certification") (clj-assoc r-rb (axv:kw "specs-verified-count") (axv:make-ax-int 15)))))
    (is (clj-= (axv:make-ax-str "REQ-C4-006/live-v100-api-and-specs-verified")
               (violated (axv:make-ax-str "v1_release_certification") (clj-assoc r-rb (axv:kw "live-v2-status") (axv:make-ax-int 200)))))
    (is (clj-= (axv:make-ax-str "REQ-C4-006/live-v100-api-and-specs-verified")
               (violated (axv:make-ax-str "v1_release_certification") (clj-assoc r-rb (axv:kw "lock-package-count") (axv:make-ax-int 331)))))
    (is (clj-= (axv:make-ax-str "REQ-C4-007/series-formal-and-boundaries")
               (violated (axv:make-ax-str "v1_release_certification") (clj-assoc r-rb (axv:kw "dp-series-count") (axv:make-ax-int 23)))))
    (is (clj-= (axv:make-ax-str "REQ-C4-007/series-formal-and-boundaries")
               (violated (axv:make-ax-str "v1_release_certification") (clj-assoc r-bd (axv:kw "pinned-requirements-matched") (axv:make-ax-int 3)))))
    (is (clj-= (axv:make-ax-str "control/v1-release-surface-separation")
               (violated (axv:make-ax-str "v1_release_certification") (clj-assoc r-bd (axv:kw "live-healthz-v100") axv:+true+))))))

(deftest tunable-consistency-contracts
  (let* ((t-spec (hkv-models:model "tunable_consistency"))
         (r-is (axv:ax-map-of
                (axv:kw "surface") (axv:make-ax-str "impl-and-security")
                (axv:kw "cli-consistency-flag-ok") axv:+true+
                (axv:kw "admin-proto-tag-10-ok") axv:+true+
                (axv:kw "eventual-shard-align-std-lock-ok") axv:+true+
                (axv:kw "fast-repl-insecure-dev-only") axv:+true+
                (axv:kw "batcher-caps-and-shutdown-ok") axv:+true+
                (axv:kw "local-lease-gated-on-linearizable") axv:+true+
                (axv:kw "live-homekv-default-strong-ok") axv:+true+
                (axv:kw "live-cli-fail-closed-ok") axv:+true+
                (axv:kw "new-jsons-count") (axv:make-ax-int 0)
                (axv:kw "all-jsons-non-authoritative") axv:+false+
                (axv:kw "report-digests-verified") axv:+false+
                (axv:kw "eventual-cells-verified") (axv:make-ax-int 0)
                (axv:kw "eventual-n12-wins-ok") axv:+false+
                (axv:kw "honest-disclosures-ok") axv:+false+
                (axv:kw "axl-macro-parity-ok") axv:+false+
                (axv:kw "docs-consistency-and-roadmap-ok") axv:+false+
                (axv:kw "cargo-version-100") axv:+true+
                (axv:kw "lock-package-count") (axv:make-ax-int 330)
                (axv:kw "parking-lot-count") (axv:make-ax-int 0)
                (axv:kw "dp-series-count") (axv:make-ax-int 24)
                (axv:kw "actor-series-count") (axv:make-ax-int 24)
                (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 6)
                (axv:kw "formal-total") (axv:make-ax-int 72)
                (axv:kw "protected-modules-present") (axv:make-ax-int 16)
                (axv:kw "pinned-requirements-matched") (axv:make-ax-int 4)))
         (r-bb (axv:ax-map-of
                (axv:kw "surface") (axv:make-ax-str "bench-and-boundaries")
                (axv:kw "cli-consistency-flag-ok") axv:+false+
                (axv:kw "admin-proto-tag-10-ok") axv:+false+
                (axv:kw "eventual-shard-align-std-lock-ok") axv:+false+
                (axv:kw "fast-repl-insecure-dev-only") axv:+false+
                (axv:kw "batcher-caps-and-shutdown-ok") axv:+false+
                (axv:kw "local-lease-gated-on-linearizable") axv:+false+
                (axv:kw "live-homekv-default-strong-ok") axv:+false+
                (axv:kw "live-cli-fail-closed-ok") axv:+false+
                (axv:kw "new-jsons-count") (axv:make-ax-int 3)
                (axv:kw "all-jsons-non-authoritative") axv:+true+
                (axv:kw "report-digests-verified") axv:+true+
                (axv:kw "eventual-cells-verified") (axv:make-ax-int 60)
                (axv:kw "eventual-n12-wins-ok") axv:+true+
                (axv:kw "honest-disclosures-ok") axv:+true+
                (axv:kw "axl-macro-parity-ok") axv:+true+
                (axv:kw "docs-consistency-and-roadmap-ok") axv:+true+
                (axv:kw "cargo-version-100") axv:+true+
                (axv:kw "lock-package-count") (axv:make-ax-int 330)
                (axv:kw "parking-lot-count") (axv:make-ax-int 0)
                (axv:kw "dp-series-count") (axv:make-ax-int 24)
                (axv:kw "actor-series-count") (axv:make-ax-int 24)
                (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 6)
                (axv:kw "formal-total") (axv:make-ax-int 72)
                (axv:kw "protected-modules-present") (axv:make-ax-int 16)
                (axv:kw "pinned-requirements-matched") (axv:make-ax-int 4)))
         (t-rows (axv:ax-vec-of r-is r-bb)))
    (is (clj-= (axv:make-ax-int 28) (clj-count hkv-models:*models*)))
    (is (clj-= (axv:make-ax-int 2) (clj-count t-rows)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:kw "defer") (clj-kw-get (axv:kw "result") (axrel:check t-spec (axv:ax-vec-of r-is)))))
    (is (clj-= (axv:make-ax-str "REQ-C5-001-002/cli-admin-fastpath-and-security")
               (violated (axv:make-ax-str "tunable_consistency") (clj-assoc r-is (axv:kw "fast-repl-insecure-dev-only") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C5-001-002/cli-admin-fastpath-and-security")
               (violated (axv:make-ax-str "tunable_consistency") (clj-assoc r-is (axv:kw "admin-proto-tag-10-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C5-003/eventual-benchmarks-digests-and-disclosures")
               (violated (axv:make-ax-str "tunable_consistency") (clj-assoc r-bb (axv:kw "eventual-cells-verified") (axv:make-ax-int 59)))))
    (is (clj-= (axv:make-ax-str "REQ-C5-003/eventual-benchmarks-digests-and-disclosures")
               (violated (axv:make-ax-str "tunable_consistency") (clj-assoc r-bb (axv:kw "axl-macro-parity-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-C5-004/boundaries-and-invariants")
               (violated (axv:make-ax-str "tunable_consistency") (clj-assoc r-bb (axv:kw "parking-lot-count") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-C5-004/boundaries-and-invariants")
               (violated (axv:make-ax-str "tunable_consistency") (clj-assoc r-is (axv:kw "lock-package-count") (axv:make-ax-int 331)))))
    (is (clj-= (axv:make-ax-str "control/tunable-consistency-surface-separation")
               (violated (axv:make-ax-str "tunable_consistency") (clj-assoc r-is (axv:kw "report-digests-verified") axv:+true+))))))

(deftest actor-write-amp-contracts
  (let* ((t-spec (hkv-models:model "actor_write_amp"))
         (r-mc (axv:ax-map-of
                (axv:kw "surface") (axv:make-ax-str "memory-and-consensus")
                (axv:kw "ephemeral-store-bounded-ok") axv:+true+
                (axv:kw "slot-ref-commit-and-slim-state-ok") axv:+true+
                (axv:kw "unified-fast-view-ok") axv:+true+
                (axv:kw "actor-wal-mode-cli-ok") axv:+true+
                (axv:kw "shared-wal-batch-and-gc-ok") axv:+false+
                (axv:kw "shared-wal-r3-zero-mut-ok") axv:+false+
                (axv:kw "default-per-stream-compat-ok") axv:+false+
                (axv:kw "axl-macro-parity-ok") axv:+false+
                (axv:kw "bench-jsons-count") (axv:make-ax-int 0)
                (axv:kw "docs-and-roadmap-ok") axv:+false+
                (axv:kw "cargo-version-100") axv:+true+
                (axv:kw "lock-package-count") (axv:make-ax-int 330)
                (axv:kw "parking-lot-count") (axv:make-ax-int 0)
                (axv:kw "dp-series-count") (axv:make-ax-int 24)
                (axv:kw "actor-series-count") (axv:make-ax-int 24)
                (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 6)
                (axv:kw "formal-total") (axv:make-ax-int 72)
                (axv:kw "protected-modules-present") (axv:make-ax-int 16)
                (axv:kw "pinned-requirements-matched") (axv:make-ax-int 4)))
         (r-sb (axv:ax-map-of
                (axv:kw "surface") (axv:make-ax-str "shared-wal-and-boundaries")
                (axv:kw "ephemeral-store-bounded-ok") axv:+false+
                (axv:kw "slot-ref-commit-and-slim-state-ok") axv:+false+
                (axv:kw "unified-fast-view-ok") axv:+false+
                (axv:kw "actor-wal-mode-cli-ok") axv:+false+
                (axv:kw "shared-wal-batch-and-gc-ok") axv:+true+
                (axv:kw "shared-wal-r3-zero-mut-ok") axv:+true+
                (axv:kw "default-per-stream-compat-ok") axv:+true+
                (axv:kw "axl-macro-parity-ok") axv:+true+
                (axv:kw "bench-jsons-count") (axv:make-ax-int 14)
                (axv:kw "docs-and-roadmap-ok") axv:+true+
                (axv:kw "cargo-version-100") axv:+true+
                (axv:kw "lock-package-count") (axv:make-ax-int 330)
                (axv:kw "parking-lot-count") (axv:make-ax-int 0)
                (axv:kw "dp-series-count") (axv:make-ax-int 24)
                (axv:kw "actor-series-count") (axv:make-ax-int 24)
                (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 6)
                (axv:kw "formal-total") (axv:make-ax-int 72)
                (axv:kw "protected-modules-present") (axv:make-ax-int 16)
                (axv:kw "pinned-requirements-matched") (axv:make-ax-int 4)))
         (t-rows (axv:ax-vec-of r-mc r-sb)))
    (is (clj-= (axv:make-ax-int 28) (clj-count hkv-models:*models*)))
    (is (clj-= (axv:make-ax-int 2) (clj-count t-rows)))
    (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
    (is (clj-= (axv:kw "defer") (clj-kw-get (axv:kw "result") (axrel:check t-spec (axv:ax-vec-of r-mc)))))
    (is (clj-= (axv:make-ax-str "REQ-WA-001-004/memory-slot-ref-and-fast-view")
               (violated (axv:make-ax-str "actor_write_amp") (clj-assoc r-mc (axv:kw "ephemeral-store-bounded-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-WA-001-004/memory-slot-ref-and-fast-view")
               (violated (axv:make-ax-str "actor_write_amp") (clj-assoc r-mc (axv:kw "slot-ref-commit-and-slim-state-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-WA-001-004/memory-slot-ref-and-fast-view")
               (violated (axv:make-ax-str "actor_write_amp") (clj-assoc r-mc (axv:kw "unified-fast-view-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-WA-005-006/shared-wal-r3-parity-and-docs")
               (violated (axv:make-ax-str "actor_write_amp") (clj-assoc r-sb (axv:kw "shared-wal-r3-zero-mut-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-WA-005-006/shared-wal-r3-parity-and-docs")
               (violated (axv:make-ax-str "actor_write_amp") (clj-assoc r-sb (axv:kw "axl-macro-parity-ok") axv:+false+))))
    (is (clj-= (axv:make-ax-str "REQ-WA-006/boundaries-and-invariants")
               (violated (axv:make-ax-str "actor_write_amp") (clj-assoc r-sb (axv:kw "parking-lot-count") (axv:make-ax-int 1)))))
    (is (clj-= (axv:make-ax-str "REQ-WA-006/boundaries-and-invariants")
               (violated (axv:make-ax-str "actor_write_amp") (clj-assoc r-mc (axv:kw "lock-package-count") (axv:make-ax-int 331)))))
    (is (clj-= (axv:make-ax-str "control/actor-write-amp-surface-separation")
               (violated (axv:make-ax-str "actor_write_amp") (clj-assoc r-mc (axv:kw "shared-wal-r3-zero-mut-ok") axv:+true+))))))

(deftest range-scan-index-contracts
  (flet ((mk-row (surface &rest overrides)
           (let ((base (axv:ax-map-of
                        (axv:kw "surface") (axv:make-ax-str surface)
                        (axv:kw "seqlock-atomic-batch-ok") axv:+false+
                        (axv:kw "seqlock-epoch-pin-reentrancy-ok") axv:+false+
                        (axv:kw "seqlock-poison-fail-closed-ok") axv:+false+
                        (axv:kw "seqlock-drop-cleanup-ok") axv:+false+
                        (axv:kw "scan-order-and-ttl-ok") axv:+false+
                        (axv:kw "scan-prefix-ff-and-empty-ok") axv:+false+
                        (axv:kw "scan-cursor-bounds-ok") axv:+false+
                        (axv:kw "scan-kway-merge-ok") axv:+false+
                        (axv:kw "actor-fast-view-lease-and-scope-ok") axv:+false+
                        (axv:kw "actor-local-one-and-eventual-ok") axv:+false+
                        (axv:kw "actor-quorum-primary-fallback-ok") axv:+false+
                        (axv:kw "actor-held-range-lifecycle-ok") axv:+false+
                        (axv:kw "raft-linearizable-barrier-ok") axv:+false+
                        (axv:kw "wire-tags-and-prealloc-ok") axv:+false+
                        (axv:kw "wire-frame-budget-ok") axv:+false+
                        (axv:kw "security-shard-scan-readonly-ok") axv:+false+
                        (axv:kw "http-grpc-resp-proto-ok") axv:+false+
                        (axv:kw "btree-accounting-exact-ok") axv:+false+
                        (axv:kw "skiplist-replace-retires-value-only-ok") axv:+false+
                        (axv:kw "skiplist-reclaim-drains-zero-ok") axv:+false+
                        (axv:kw "axl-macro-parity-ok") axv:+false+
                        (axv:kw "bench-jsons-count") (axv:make-ax-int 0)
                        (axv:kw "docs-and-adr0004-ok") axv:+false+
                        (axv:kw "stdio-hygiene-ok") axv:+false+
                        (axv:kw "cargo-version-100") axv:+true+
                        (axv:kw "lock-package-count") (axv:make-ax-int 330)
                        (axv:kw "parking-lot-count") (axv:make-ax-int 0)
                        (axv:kw "dp-series-count") (axv:make-ax-int 24)
                        (axv:kw "actor-series-count") (axv:make-ax-int 24)
                        (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 6)
                        (axv:kw "formal-total") (axv:make-ax-int 72)
                        (axv:kw "protected-modules-present") (axv:make-ax-int 16)
                        (axv:kw "pinned-requirements-matched") (axv:make-ax-int 4))))
             (loop for (k v) on overrides by #'cddr
                   do (setf base (clj-assoc base (axv:kw k) v)))
             base)))
    (let* ((t-spec (hkv-models:model "range_scan_index"))
           (r-sl (mk-row "seqlock"
                         "seqlock-atomic-batch-ok" axv:+true+
                         "seqlock-epoch-pin-reentrancy-ok" axv:+true+
                         "seqlock-poison-fail-closed-ok" axv:+true+
                         "seqlock-drop-cleanup-ok" axv:+true+))
           (r-so (mk-row "scan-order-ttl"
                         "scan-order-and-ttl-ok" axv:+true+
                         "scan-prefix-ff-and-empty-ok" axv:+true+
                         "scan-cursor-bounds-ok" axv:+true+
                         "scan-kway-merge-ok" axv:+true+))
           (r-ar (mk-row "actor-raft-modes"
                         "actor-fast-view-lease-and-scope-ok" axv:+true+
                         "actor-local-one-and-eventual-ok" axv:+true+
                         "actor-quorum-primary-fallback-ok" axv:+true+
                         "actor-held-range-lifecycle-ok" axv:+true+
                         "raft-linearizable-barrier-ok" axv:+true+))
           (r-wr (mk-row "wire-rbac"
                         "wire-tags-and-prealloc-ok" axv:+true+
                         "wire-frame-budget-ok" axv:+true+
                         "security-shard-scan-readonly-ok" axv:+true+
                         "http-grpc-resp-proto-ok" axv:+true+))
           (r-ma (mk-row "memory-accounting"
                         "btree-accounting-exact-ok" axv:+true+
                         "skiplist-replace-retires-value-only-ok" axv:+true+
                         "skiplist-reclaim-drains-zero-ok" axv:+true+))
           (r-rc (mk-row "repo-compat"
                         "axl-macro-parity-ok" axv:+true+
                         "bench-jsons-count" (axv:make-ax-int 14)
                         "docs-and-adr0004-ok" axv:+true+
                         "stdio-hygiene-ok" axv:+true+))
           (t-rows (axv:ax-vec-of r-sl r-so r-ar r-wr r-ma r-rc)))
      (is (clj-= (axv:make-ax-int 28) (clj-count hkv-models:*models*)))
      (is (clj-= (axv:make-ax-int 6) (clj-count t-rows)))
      (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
      (is (clj-= (axv:kw "defer") (clj-kw-get (axv:kw "result") (axrel:check t-spec (axv:ax-vec-of r-sl)))))
      (is (clj-= (axv:make-ax-str "REQ-RS-001/seqlock-batch-epoch-poison-and-drop")
                 (violated (axv:make-ax-str "range_scan_index") (clj-assoc r-sl (axv:kw "seqlock-poison-fail-closed-ok") axv:+false+))))
      (is (clj-= (axv:make-ax-str "REQ-RS-002/scan-order-ttl-prefix-cursor-and-kway")
                 (violated (axv:make-ax-str "range_scan_index") (clj-assoc r-so (axv:kw "scan-prefix-ff-and-empty-ok") axv:+false+))))
      (is (clj-= (axv:make-ax-str "REQ-RS-003/actor-and-raft-scan-modes")
                 (violated (axv:make-ax-str "range_scan_index") (clj-assoc r-ar (axv:kw "raft-linearizable-barrier-ok") axv:+false+))))
      (is (clj-= (axv:make-ax-str "REQ-RS-004-005/wire-rbac-and-public-gateways")
                 (violated (axv:make-ax-str "range_scan_index") (clj-assoc r-wr (axv:kw "security-shard-scan-readonly-ok") axv:+false+))))
      (is (clj-= (axv:make-ax-str "REQ-RS-001/memory-accounting-exact")
                 (violated (axv:make-ax-str "range_scan_index") (clj-assoc r-ma (axv:kw "skiplist-replace-retires-value-only-ok") axv:+false+))))
      (is (clj-= (axv:make-ax-str "REQ-RS-006/repo-compat-and-axl-parity")
                 (violated (axv:make-ax-str "range_scan_index") (clj-assoc r-rc (axv:kw "bench-jsons-count") (axv:make-ax-int 15)))))
      (is (clj-= (axv:make-ax-str "REQ-RS-006/boundaries-and-invariants")
                 (violated (axv:make-ax-str "range_scan_index") (clj-assoc r-sl (axv:kw "lock-package-count") (axv:make-ax-int 331)))))
      (is (clj-= (axv:make-ax-str "control/range-scan-index-surface-separation")
                 (violated (axv:make-ax-str "range_scan_index") (clj-assoc r-sl (axv:kw "axl-macro-parity-ok") axv:+true+)))))))

(deftest tiered-sst-kvs-contracts
  (flet ((mk-row (surface &rest overrides)
           (let ((base (axv:ax-map-of
                        (axv:kw "surface") (axv:make-ax-str surface)
                        (axv:kw "kv-sep-and-compaction-ok") axv:+false+
                        (axv:kw "gc-drains-l0-no-resurrect-ok") axv:+false+
                        (axv:kw "r3-integrity-zero-mut-ok") axv:+false+
                        (axv:kw "cold-eviction-hydration-ok") axv:+false+
                        (axv:kw "footer-53b-and-overflow-guard-ok") axv:+false+
                        (axv:kw "actor-sst-kvs-contracts-ok") axv:+false+
                        (axv:kw "default-atomic-snapshot-compat-ok") axv:+false+
                        (axv:kw "checkpoint-cli-fail-closed-ok") axv:+false+
                        (axv:kw "axl-macro-parity-ok") axv:+false+
                        (axv:kw "prior-bench-jsons-count") (axv:make-ax-int 0)
                        (axv:kw "spec0020-bench-jsons-ok") axv:+false+
                        (axv:kw "spec0020-bench-jsons-count") (axv:make-ax-int 0)
                        (axv:kw "docs-and-adr0006-ok") axv:+false+
                        (axv:kw "cargo-version-100") axv:+true+
                        (axv:kw "lock-package-count") (axv:make-ax-int 330)
                        (axv:kw "parking-lot-count") (axv:make-ax-int 0)
                        (axv:kw "dp-series-count") (axv:make-ax-int 24)
                        (axv:kw "actor-series-count") (axv:make-ax-int 24)
                        (axv:kw "vopr-base-mutations-len") (axv:make-ax-int 6)
                        (axv:kw "formal-total") (axv:make-ax-int 72)
                        (axv:kw "protected-modules-present") (axv:make-ax-int 16)
                        (axv:kw "pinned-requirements-matched") (axv:make-ax-int 4))))
             (loop for (k v) on overrides by #'cddr
                   do (setf base (clj-assoc base (axv:kw k) v)))
             base)))
    (let* ((t-spec (hkv-models:model "tiered_sst_kvs"))
           (r-ei (mk-row "engine-and-integrity"
                         "kv-sep-and-compaction-ok" axv:+true+
                         "gc-drains-l0-no-resurrect-ok" axv:+true+
                         "r3-integrity-zero-mut-ok" axv:+true+
                         "cold-eviction-hydration-ok" axv:+true+
                         "footer-53b-and-overflow-guard-ok" axv:+true+))
           (r-ab (mk-row "actor-bench-and-boundaries"
                         "actor-sst-kvs-contracts-ok" axv:+true+
                         "default-atomic-snapshot-compat-ok" axv:+true+
                         "checkpoint-cli-fail-closed-ok" axv:+true+
                         "axl-macro-parity-ok" axv:+true+
                         "prior-bench-jsons-count" (axv:make-ax-int 14)
                         "spec0020-bench-jsons-ok" axv:+true+
                         "spec0020-bench-jsons-count" (axv:make-ax-int 3)
                         "docs-and-adr0006-ok" axv:+true+))
           (t-rows (axv:ax-vec-of r-ei r-ab)))
      (is (clj-= (axv:make-ax-int 28) (clj-count hkv-models:*models*)))
      (is (clj-= (axv:make-ax-int 2) (clj-count t-rows)))
      (is (clj-= (axv:kw "allow") (clj-kw-get (axv:kw "result") (axrel:check t-spec t-rows))))
      (is (clj-= (axv:kw "defer") (clj-kw-get (axv:kw "result") (axrel:check t-spec (axv:ax-vec-of r-ei)))))
      (is (clj-= (axv:make-ax-str "REQ-TS-001-003/sst-kvs-engine-r3-and-eviction")
                 (violated (axv:make-ax-str "tiered_sst_kvs") (clj-assoc r-ei (axv:kw "gc-drains-l0-no-resurrect-ok") axv:+false+))))
      (is (clj-= (axv:make-ax-str "REQ-TS-004-006/actor-cli-bench-parity-and-docs")
                 (violated (axv:make-ax-str "tiered_sst_kvs") (clj-assoc r-ab (axv:kw "spec0020-bench-jsons-count") (axv:make-ax-int 2)))))
      (is (clj-= (axv:make-ax-str "REQ-TS-006/boundaries-and-invariants")
                 (violated (axv:make-ax-str "tiered_sst_kvs") (clj-assoc r-ei (axv:kw "lock-package-count") (axv:make-ax-int 331)))))
      (is (clj-= (axv:make-ax-str "control/tiered-sst-kvs-surface-separation")
                 (violated (axv:make-ax-str "tiered_sst_kvs") (clj-assoc r-ei (axv:kw "actor-sst-kvs-contracts-ok") axv:+true+)))))))
