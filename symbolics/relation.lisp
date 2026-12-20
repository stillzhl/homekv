;;;; Bounded, data-only predicates over observations. No policy evaluation via eval.

(defpackage #:homekv.symbolics.relation
  (:nicknames #:hkv-rel)
  (:use #:cl)
  (:export #:check))

(in-package #:homekv.symbolics.relation)

(defconstant +max-cases+ 4096)

(defparameter +types+ '(:nat :bool :text :ids :names))

(defun require! (ok message)
  (unless ok
    (axv:invalid! message nil)))

(defun nat-value-p (x)
  (and (axv:ax-int-p x)
       (<= 0 (axv:ax-int-val x) axv:+int64-max+)))

(defun unqualified-kw-name (x)
  (when (and (axv:ax-kw-p x) (null (axv:ax-kw-ns x)))
    (axv:ax-kw-name x)))

(defun type-kw->cl (x)
  (let ((n (unqualified-kw-name x)))
    (cond
      ((string= n "nat") :nat)
      ((string= n "bool") :bool)
      ((string= n "text") :text)
      ((string= n "ids") :ids)
      ((string= n "names") :names)
      (t nil))))

(defun op-kw->cl (x)
  (let ((n (unqualified-kw-name x)))
    (when n
      (cond
        ((string= n "and") :and)
        ((string= n "or") :or)
        ((string= n "not") :not)
        ((string= n "implies") :implies)
        ((string= n "=") :=)
        ((string= n "<") :<)
        ((string= n "<=") :<=)
        ((string= n "majority") :majority)
        ((string= n "member") :member)
        (t nil)))))

(defun set-items-every-p (s pred)
  (every pred (axv:ax-set-items s)))

(defun value-type (v)
  (cond
    ((nat-value-p v) :nat)
    ((axv:ax-bool-p v) :bool)
    ((axv:ax-str-p v) :text)
    ((and (axv:ax-set-p v) (axv:ax-empty-p v)) :empty-set)
    ((and (axv:ax-set-p v) (set-items-every-p v #'nat-value-p)) :ids)
    ((and (axv:ax-set-p v) (set-items-every-p v #'axv:ax-str-p)) :names)
    (t (axv:invalid! "Invalid relation value" nil))))

(defun type-compatible-p (expected actual)
  (or (eq expected actual)
      (and (eq actual :empty-set)
           (or (eq expected :ids) (eq expected :names)))))

(defun set-compatible-p (a b)
  (or (eq a b)
      (and (eq a :empty-set) (or (eq b :ids) (eq b :names)))
      (and (eq b :empty-set) (or (eq a :ids) (eq a :names)))))

(defun signature-ok-p (op args)
  (case op
    ((:and :or)
     (and (<= 2 (length args))
          (every (lambda (x) (eq x :bool)) args)))
    (:not
     (equal args '(:bool)))
    (:implies
     (equal args '(:bool :bool)))
    (:=
     (and (= 2 (length args))
          (set-compatible-p (first args) (second args))))
    ((:< :<=)
     (equal args '(:nat :nat)))
    (:majority
     (and (= 2 (length args))
          (every (lambda (x) (or (eq x :ids) (eq x :empty-set))) args)))
    (:member
     (and (= 2 (length args))
          (let ((coll (first args))
                (elem (second args)))
            (or (and (or (eq coll :ids) (eq coll :empty-set)) (eq elem :nat))
                (and (or (eq coll :names) (eq coll :empty-set)) (eq elem :text))))))
    (otherwise nil)))

(defun intersection-count (a b)
  (let ((count 0))
    (loop for item across (axv:ax-set-items a)
          when (axv:ax-set-contains? b item)
            do (incf count))
    count))

(defun eval-predicate (op args)
  (case op
    (:and (every #'axv:ax-bool-val args))
    (:or (if (some #'axv:ax-bool-val args) t nil))
    (:not (not (axv:ax-bool-val (first args))))
    (:implies (or (not (axv:ax-bool-val (first args)))
                  (axv:ax-bool-val (second args))))
    (:= (axv:ax-equal (first args) (second args)))
    (:< (< (axv:ax-int-val (first args)) (axv:ax-int-val (second args))))
    (:<= (<= (axv:ax-int-val (first args)) (axv:ax-int-val (second args))))
    (:member (axv:ax-set-contains? (first args) (second args)))
    (:majority (> (* 2 (intersection-count (first args) (second args)))
                  (axv:ax-count (first args))))))

(defun compile-expression (columns form)
  (cond
    ((axv:ax-kw-p form)
     (let ((col-type (and (axv:ax-map-contains? columns form)
                          (axv:ax-map-get columns form))))
       (require! (not (null col-type)) "Unknown relation column")
       (cons col-type (lambda (row) (axv:ax-map-get row form)))))
    ((axv:ax-vec-p form)
     (let ((items (axv:ax-vec-items form)))
       (require! (plusp (length items)) "Unknown predicate, arity or type mismatch")
       (let* ((op (op-kw->cl (svref items 0)))
              (children (loop for i from 1 below (length items)
                              collect (compile-expression columns (svref items i))))
              (arg-types (mapcar #'car children))
              (arg-fns (mapcar #'cdr children)))
         (require! (signature-ok-p op arg-types) "Unknown predicate, arity or type mismatch")
         (cons :bool
               (lambda (row)
                 (axv:ax-bool-of
                  (eval-predicate op (mapcar (lambda (fn) (funcall fn row)) arg-fns))))))))
    (t
     (cons (value-type form) (constantly form)))))

(defun id-first-char-p (ch)
  (let ((c (char-code ch)))
    (or (<= 48 c 57)   ; 0-9
        (<= 65 c 90)   ; A-Z
        (<= 97 c 122)))) ; a-z

(defun id-rest-char-p (ch)
  (or (id-first-char-p ch)
      (char= ch #\.)
      (char= ch #\_)
      (char= ch #\/)
      (char= ch #\-)))

(defun valid-id-p (v)
  (and (axv:ax-str-p v)
       (let* ((s (axv:ax-str-val v))
              (n (length s)))
         (and (<= 1 n 128)
              (id-first-char-p (char s 0))
              (loop for i from 1 below n
                    always (id-rest-char-p (char s i)))))))

(defun ax-distinct-p (items)
  (let ((seen (make-hash-table :test #'eql)))
    (dolist (x items t)
      (let* ((h (axv:ax-hash x))
             (bucket (gethash h seen)))
        (when (find x bucket :test #'axv:ax-equal)
          (return-from ax-distinct-p nil))
        (setf (gethash h seen) (cons x bucket))))))

(defun exact-keys-p (m expected-keys)
  (and (axv:ax-map-p m)
       (= (axv:ax-count m) (length expected-keys))
       (every (lambda (k) (axv:ax-map-contains-kw? m k)) expected-keys)))

(defun compile-model (spec)
  (require! (exact-keys-p spec '("schema/version" "id" "domains" "observations" "invariants"))
            "Malformed relation model")
  (let ((version (axv:ax-map-get-kw spec "schema/version"))
        (id (axv:ax-map-get-kw spec "id"))
        (domains (axv:ax-map-get-kw spec "domains"))
        (observations (axv:ax-map-get-kw spec "observations"))
        (invariants (axv:ax-map-get-kw spec "invariants")))
    (require! (and (axv:ax-int-p version) (= 1 (axv:ax-int-val version))
                   (valid-id-p id)
                   (axv:ax-map-p domains) (plusp (axv:ax-count domains))
                   (axv:ax-map-p observations) (plusp (axv:ax-count observations))
                   (every #'axv:ax-kw-p (axv:ax-map-keys domains))
                   (every #'axv:ax-kw-p (axv:ax-map-keys observations))
                   (notany (lambda (k) (axv:ax-map-contains? observations k))
                           (axv:ax-map-keys domains))
                   (every (lambda (v) (not (null (type-kw->cl v))))
                          (axv:ax-map-vals observations))
                   (axv:ax-vec-p invariants) (plusp (axv:ax-count invariants)))
              "Malformed relation model")
    (let ((expected 1)
          (col-pairs nil)
          (input-pairs nil)
          (input-keys nil))
      (loop for (k . v) across (axv:ax-map-entries observations)
            do (push (cons k (type-kw->cl v)) col-pairs))
      (loop for (k . xs) across (axv:ax-map-entries domains)
            do (require! (and (axv:ax-vec-p xs) (plusp (axv:ax-count xs)))
                         "Expected distinct, homogeneous finite domain")
               (let* ((items (coerce (axv:ax-vec-items xs) 'list))
                      (t0 (value-type (first items))))
                 (require! (and (ax-distinct-p items)
                                (every (lambda (x) (eq t0 (value-type x))) (rest items)))
                           "Expected distinct, homogeneous finite domain")
                 (let ((m (* expected (length items))))
                   (require! (<= m +max-cases+) "Relation case limit exceeded")
                   (setf expected m))
                 (push (cons k t0) col-pairs)
                 (push (cons k (axv:seq->ax-set items)) input-pairs)
                 (push k input-keys)))
      (let* ((columns (axv:pairs->ax-map (nreverse col-pairs)))
             (inputs (nreverse input-pairs))
             (input-keys (nreverse input-keys))
             (checks
               (loop for rule across (axv:ax-vec-items invariants)
                     collect
                     (progn
                       (require! (exact-keys-p rule '("id" "assert")) "Malformed invariant")
                       (let ((rule-id (axv:ax-map-get-kw rule "id"))
                             (assert-form (axv:ax-map-get-kw rule "assert")))
                         (require! (and (valid-id-p rule-id) (axv:ax-vec-p assert-form))
                                   "Malformed invariant")
                         (let ((compiled (compile-expression columns assert-form)))
                           (require! (eq :bool (car compiled)) "Invariant must return a Boolean")
                           (cons rule-id (cdr compiled))))))))
        (require! (ax-distinct-p (mapcar #'car checks)) "Duplicate invariant ID")
        (values expected columns inputs input-keys checks)))))

(defun check (spec rows)
  "Every domain tuple must occur once. A concrete violation outranks
   incomplete coverage. Invalid models or observations raise :invalid."
  (axv:check-strict-data! spec)
  (axv:check-strict-data! rows)
  (multiple-value-bind (expected columns inputs input-keys checks) (compile-model spec)
    (require! (and (axv:ax-vec-p rows) (<= (axv:ax-count rows) expected))
              "Invalid observation count")
    (let ((row-vec (axv:ax-vec-items rows))
          (expected-col-count (axv:ax-count columns))
          (col-entries (axv:ax-map-entries columns)))
      (loop for row across row-vec
            do (require! (and (axv:ax-map-p row)
                              (= (axv:ax-count row) expected-col-count)
                              (loop for (k . expected-type) across col-entries
                                    always (and (axv:ax-map-contains? row k)
                                                (type-compatible-p
                                                 expected-type
                                                 (value-type (axv:ax-map-get row k)))))
                              (every (lambda (pair)
                                       (axv:ax-set-contains?
                                        (cdr pair)
                                        (axv:ax-map-get row (car pair))))
                                     inputs))
                         "Observation outside model schema or domain"))
      (let ((tuples (loop for row across row-vec
                          collect (axv:ax-map-select-keys row input-keys))))
        (require! (ax-distinct-p tuples) "Duplicate observation tuple")
        (let* ((bad (block find-bad
                      (loop for row across row-vec
                            do (loop for (rule-id . fn) in checks
                                     unless (axv:ax-bool-val (funcall fn row))
                                       do (return-from find-bad (cons rule-id row))))
                      nil))
               (observed (length row-vec))
               (result (cond
                         (bad (axv:kw "deny"))
                         ((< observed expected) (axv:kw "defer"))
                         (t (axv:kw "allow"))))
               (out (axv:ax-map-of
                     "mode" (axv:kw "bounded-observation")
                     "model" (axv:ax-map-get-kw spec "id")
                     "model-digest" (axv:make-ax-str (axc:digest spec))
                     "rows-digest" (axv:make-ax-str (axc:digest rows))
                     "expected" (axv:make-ax-int expected)
                     "observed" (axv:make-ax-int observed)
                     "result" result
                     "rules" (axv:seq->ax-vec (mapcar #'car checks)))))
          (when bad
            (setf out (axv:ax-map-assoc-kw
                       out "counterexample"
                       (axv:ax-map-of "rule" (car bad) "witness" (cdr bad)))))
          (when (axv:kw-is result nil "defer")
            (setf out (axv:ax-map-assoc-kw out "reason" (axv:kw "incomplete-coverage"))))
          out)))))
