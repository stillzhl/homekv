;;;; Load trusted checker code beside this driver. Models and observations
;;;; are always data, parsed with Axiom's strict bounded EDN reader.

(defpackage #:homekv.symbolics.models
  (:nicknames #:hkv-models)
  (:use #:cl)
  (:export #:*here* #:*models* #:data #:check-all #:ids #:decide #:report))

(in-package #:homekv.symbolics.models)

(defparameter *here*
  (make-pathname :name nil :type nil :defaults *load-truename*))

(load (merge-pathnames #P"relation.lisp" *here*) :verbose nil :print nil)

(defparameter *models*
  '("architecture" "structure" "requests" "snapshot" "snapshot_lifecycle"
    "wal" "corruption" "recovery_ops" "data_model" "shard_engine"
    "replicated_data" "deterministic_ttl" "idempotency_and_metrics"
    "protocol_v2_wire" "protocol_v2_ingress" "client_sdk"))

(defun model-path (name)
  (merge-pathnames (make-pathname :directory '(:relative "models")
                                  :name name
                                  :type "edn")
                   *here*))

(defun observation-path (dir name)
  (merge-pathnames (make-pathname :name name :type "edn")
                   (uiop:ensure-directory-pathname dir)))

(defun data (path)
  (let ((octets (axfs:read-file-octets path)))
    (when (> (length octets) axv:+max-bytes+)
      (axv:invalid! "Observation exceeds EDN limit" nil))
    (axr:read-strict-data (axr:decode-strict-utf8! octets))))

(defun check-all (dir)
  (axv:seq->ax-vec
   (mapcar (lambda (name)
             (hkv-rel:check (data (model-path name))
                            (data (observation-path dir name))))
           *models*)))

(defun ids ()
  (axv:seq->ax-vec
   (mapcar (lambda (name)
             (axv:ax-map-get-kw (data (model-path name)) "id"))
           *models*)))

(defun decide (reports)
  (let* ((items (coerce (axv:ax-vec-items reports) 'list))
         (deny-p (some (lambda (r) (axv:kw-is (axv:ax-map-get-kw r "result") nil "deny")) items))
         (all-allow-p (and (= (length items) (length *models*))
                           (every (lambda (r) (axv:kw-is (axv:ax-map-get-kw r "result") nil "allow"))
                                  items))))
    (cond
      (deny-p (axv:kw "deny"))
      (all-allow-p (axv:kw "allow"))
      (t (axv:kw "defer")))))

(defun report (dir)
  (let ((reports (check-all dir)))
    (axv:ax-map-of "result" (decide reports)
                   "checks" reports)))
