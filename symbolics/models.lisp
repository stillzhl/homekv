;;;; Load trusted checker code beside this driver. Only trusted AXL models
;;;; execute. Observations are always parsed as strict bounded EDN.

(defpackage #:homekv.symbolics.models
  (:nicknames #:hkv-models)
  (:use #:cl)
  (:export #:*here* #:*models* #:data #:model-path #:model #:check-all #:ids #:decide #:report))

(in-package #:homekv.symbolics.models)

(defparameter *here*
  (make-pathname :name nil :type nil :defaults *load-truename*))

(defparameter *models*
  '("architecture" "structure" "requests" "snapshot" "snapshot_lifecycle"
    "wal" "corruption" "recovery_ops" "data_model" "shard_engine"
    "replicated_data" "deterministic_ttl" "idempotency_and_metrics"
    "protocol_v2_wire" "protocol_v2_ingress" "client_sdk" "client_e2e"
    "actor_cluster" "vopr_simulation" "release_readiness"
    "cluster_v1_consensus" "transport_security" "gateway_and_admin_ops"
    "v1_release_certification" "tunable_consistency" "actor_write_amp"
    "range_scan_index" "tiered_sst_kvs"))

(defun model-path (name)
  (unless (member name *models* :test #'string=)
    (error "Unknown HomeKV relation ~S" name))
  (merge-pathnames (make-pathname :directory '(:relative "models")
                                  :name name
                                  :type (if (string= name "architecture") "edn" "axl"))
                   *here*))

(defun observation-path (dir name)
  (merge-pathnames (make-pathname :name name :type "edn")
                   (uiop:ensure-directory-pathname dir)))

(defun data (path)
  (let ((octets (axfs:read-file-octets path)))
    (when (> (length octets) axv:+max-bytes+)
      (axv:invalid! "Observation exceeds EDN limit" nil))
    (axr:read-strict-data (axr:decode-strict-utf8! octets))))

;; Only trusted controller modules may run in the bounded AXL VM.
;; Candidate observations always go through the strict data reader.
(defun model (name)
  "Return a registered relation as strict data. Each AXL model gets a fresh VM."
  (let ((path (model-path name)))
    (if (string= (pathname-type path) "edn")
        (data path)
        (axl:eval-module-to-data
         (format nil "~A~%~A"
                 (uiop:read-file-string (merge-pathnames #P"models/contracts.axl" *here*)
                                        :external-format :utf-8)
                 (uiop:read-file-string path :external-format :utf-8))))))

(defun check-all (dir)
  (axv:seq->ax-vec
   (mapcar (lambda (name)
             (axrel:check (model name)
                          (data (observation-path dir name))))
           *models*)))

(defun ids ()
  (axv:seq->ax-vec
   (mapcar (lambda (name)
             (axv:ax-map-get-kw (model name) "id"))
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
