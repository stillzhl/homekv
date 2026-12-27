;;;; Export the evaluated contracts for readers. No candidate input is loaded.
(require :asdf)
(defparameter *inventory-dir* (uiop:pathname-directory-pathname *load-truename*))
(load (merge-pathnames #P"engine.lisp" *inventory-dir*) :verbose nil :print nil)
(load (merge-pathnames #P"models.lisp" *inventory-dir*) :verbose nil :print nil)

(defun relation-index (name)
  (let* ((model (hkv-models:model name))
         ;; The relation engine computes the required product before seeing any rows.
         (empty (axrel:check model (axv:ax-vec-of))))
    (axv:ax-map-of
     "name" (axv:make-ax-str name)
     "source" (axv:make-ax-str
               (concatenate 'string "symbolics/models/"
                            (file-namestring (hkv-models:model-path name))))
     "id" (axv:ax-map-get-kw model "id")
     "digest" (axv:ax-map-get-kw empty "model-digest")
     "domains" (axv:ax-map-get-kw model "domains")
     "rules" (axv:ax-map-get-kw empty "rules")
     "expected" (axv:ax-map-get-kw empty "expected"))))

(write-line
 (axc:json-str
  (axv:ax-map-of
   "formal" (hkv-models:data (merge-pathnames #P"formal/obligations.edn" *inventory-dir*))
   "relations" (axv:seq->ax-vec (mapcar #'relation-index hkv-models:*models*)))))
(sb-ext:exit :code 0)
