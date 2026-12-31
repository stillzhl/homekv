;;;; The trusted controller supplies the static EDN contract, the Rust probe only JSON.
;;;; Keep decision identity identical to axiom evaluate --input conditional-key.edn --blob model=FILE.

(defparameter *system-here* (uiop:pathname-directory-pathname *load-truename*))

(defun conditional-key-decision (dir &key capture)
  (let* ((model-path (merge-pathnames #P"conditional-key.json" dir))
         (contract-path (merge-pathnames #P"conditional-key.edn" *system-here*))
         (kind (axfs:lstat-kind (namestring model-path)))
         (name (axv:make-ax-str "model")))
    (unless (or (null kind) (eq kind :regular))
      (error "Conditional key evidence must be a regular file"))
    (let* ((bytes (when kind (axiom.cli::read-blob-bytes (namestring model-path))))
           (digest (when bytes (axv:make-ax-str (axc:sha256-bytes bytes))))
           (inputs (if bytes
                       (axv:pairs->ax-map
                        (list (cons name (axv:ax-map-of
                                          "text" (axv:make-ax-str (axr:decode-strict-utf8! bytes))
                                          "sha256" digest))))
                       (axv:ax-map-of)))
           (raw-contract (axr:read-strict-data
                          (axiom.cli::read-input-text (namestring contract-path))))
           (harness (axh:resolve-blob-bindings! raw-contract inputs))
           (decision (axh:evaluate-harness
                      harness
                      :blob-digests (when digest (axv:pairs->ax-map (list (cons name digest)))))))
      (when capture
        (axfs:write-file-utf8 (merge-pathnames #P"conditional-key-decision.json" dir)
                              (axc:json-str decision))
        (axfs:write-file-utf8 (merge-pathnames #P"conditional-key.md" dir)
                              (axreview:harness-markdown harness decision)))
      decision)))
