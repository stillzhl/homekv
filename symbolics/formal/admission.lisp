;;;; HomeKV install_snapshot admission control equivalence proofs.
;;;; Native Common Lisp (`axiom.dsl.user`) trusted-controller suite evaluated by
;;;; `symbolics/formal/prove.lisp` with `axdsl:*inputs*` bound to the `syn`-extracted
;;;; `admission.ast` blob from `src/raft.rs`.
;;;; Verifies the pinned Rust control-flow frame SHA-256 fail-closed before
;;;; translating the four extracted guard ASTs into SMT constraints.
;;;; All 3 obligations: 2 `defproof-law` proofs (with premise witnesses), 1 mutant.

(in-package #:axiom.dsl.user)

(let* ((expected-frame-sha
         "sha256:a2863fed060cba7a40238740ebba704275778439e619ddb907b0c49e33dbb2ba")
       (admission-assumptions
         #("Pinned src/raft.rs install_snapshot control-flow frame SHA-256 matches reviewed translation."
           "OpenRaft LogId lexicographic ordering matches (term, node_id, index) over unsigned 64-bit integers."
           "Snapshot admission executes only after decode and metadata validation succeed."))
       (op-table
         '(("&&" . :and)
           ("||" . :or)
           ("<"  . :<)
           (">"  . :>)
           ("<=" . :<=)
           (">=" . :>=)
           ("==" . :=)
           ("!=" . :not=)))
       (blob (ax-get *inputs* "admission"))
       (raw-text
         (if (and (ax-map? blob) (ax-str? (ax-get blob :text)))
             (ax-string-val (ax-get blob :text))
             (dsl-error "Missing --blob admission=<path> input.")))
       (nl-idx (position #\Newline raw-text))
       (guards-json
         (if (null nl-idx)
             (dsl-error "install_snapshot control flow changed. Review the translation.")
             (subseq raw-text 0 nl-idx)))
       (frame-text (subseq raw-text (1+ nl-idx)))
       (frame-sha (axc:sha256-bytes (axc:utf8-encode frame-text))))
  (unless (string= frame-sha expected-frame-sha)
    (dsl-error "install_snapshot control flow changed. Review the translation."
               (dict :expected expected-frame-sha :actual frame-sha)))
  (let ((guard-trees (json-parse guards-json)))
    (unless (and (ax-vec? guard-trees) (= (ax-count guard-trees) 4))
      (dsl-error "Expected exactly four extracted install_snapshot guard predicates."))
    (let ((radix #(:pow2 64)))
      ;; Pack the three u64 fields to model OpenRaft's lexicographic LogId order.
      ;; The independent contract below compares the fields directly.
      (flet ((log-id (term node index)
               (vec :+ (vec :* (vec :+ (vec :* term radix) node) radix) index)))
        (let* ((new-id (log-id :t :node :i))
               (old-id (log-id :t0 :node0 :i0))
               (nullable (vec :ite :has_incoming new-id -1))
               (leaves
                 (list (cons "bytes . len ()" :size)
                       (cons "self . snapshot_receive_limit_bytes" :limit)
                       (cons "image . last_applied" nullable)
                       (cons "meta . last_log_id" :meta_id)
                       (cons "image . membership" :membership)
                       (cons "meta . last_membership" :metadata)
                       (cons "state . membership" :prior)
                       (cons "incoming . index" :i)
                       (cons "current . index" :i0)
                       (cons "incoming" new-id)
                       (cons "current" old-id)
                       (cons "image . data" :payload)
                       (cons "state . data" :old_payload))))
          (labels ((translate-guard (tree)
                     (cond
                       ((ax-str? tree)
                        (let* ((leaf-str (ax-string-val tree))
                               (hit (assoc leaf-str leaves :test #'string=)))
                          (if hit
                              (cdr hit)
                              (dsl-error "Unknown leaf expression in admission guard AST."
                                         (dict :leaf leaf-str)))))
                       ((and (ax-vec? tree) (= (ax-count tree) 3))
                        (let* ((items (ax-items tree))
                               (op-node (first items)))
                          (unless (ax-str? op-node)
                            (dsl-error "Malformed node in admission guard AST."))
                          (let* ((op-str (ax-string-val op-node))
                                 (op-entry (assoc op-str op-table :test #'string=)))
                            (unless op-entry
                              (dsl-error "Unsupported operator in admission guard AST."
                                         (dict :op op-str)))
                            (vec (cdr op-entry)
                                 (translate-guard (second items))
                                 (translate-guard (third items))))))
                       (t
                        (dsl-error "Malformed node in admission guard AST.")))))
            (let* ((tree-list (ax-items guard-trees))
                   (oversized (translate-guard (nth 0 tree-list)))
                   (mismatch  (translate-guard (nth 1 tree-list)))
                   (regress   (translate-guard (nth 2 tree-list)))
                   (conflict  (translate-guard (nth 3 tree-list)))
                   (u64-vars (list :size :limit :t :node :i :t0 :node0 :i0))
                   (bounds
                     (apply #'vec :and
                            (mapcar (lambda (v)
                                      (vec :and (vec :>= v 0) (vec :< v radix)))
                                    u64-vars)))
                   (sorts
                     (dict :size         :int
                           :limit        :int
                           :t            :int
                           :node         :int
                           :i            :int
                           :t0           :int
                           :node0        :int
                           :i0           :int
                           :membership   :int
                           :metadata     :int
                           :prior        :int
                           :payload      :int
                           :old_payload  :int
                           :meta_id      :int
                           :has_current  :bool
                           :has_incoming :bool))
                   ;; Condition on successful decode and persistence. The pinned Rust frame
                   ;; contains both Option branches and the early returns for all four guards.
                   (rust-accepts
                     (vec :and (vec :not oversized) (vec :not mismatch)
                          (vec :implies :has_current
                               (vec :and :has_incoming (vec :not regress) (vec :not conflict)))))
                   ;; Independent lexicographic specification. Only a strictly newer index
                   ;; or an exact retry is admissible when state already exists.
                   (metadata
                     (vec :and (vec := nullable :meta_id) (vec := :membership :metadata)))
                   (newer
                     #(:and #(:> :i :i0)
                            #(:or #(:> :t :t0)
                                  #(:and #(:= :t :t0) #(:>= :node :node0)))))
                   (retry
                     #(:and #(:= :i :i0) #(:= :t :t0) #(:= :node :node0)
                            #(:= :membership :prior) #(:= :payload :old_payload)))
                   (contract-admits
                     (vec :and #(:<= :size :limit) metadata
                          (vec :implies :has_current
                               (vec :and :has_incoming (vec :or newer retry))))))
              (defformal-suite "admission"
                :description "Equivalence of syn-extracted install_snapshot rejection predicates with the install contract."
                :timeout-ms 20000
                :declarations
                (vec
                 (defproof-law "rust-install-equivalence"
                   :description "The extracted Rust guards admit exactly the snapshots allowed by the independent contract."
                   :assumptions admission-assumptions
                   :premise-witness? +ax-true+
                   :sorts sorts
                   :premise bounds
                   :conclusion (vec :iff rust-accepts contract-admits))
                 (defproof-law "rust-install-retry"
                   :description "An exact retry with matching metadata succeeds at the receive limit."
                   :assumptions admission-assumptions
                   :premise-witness? +ax-true+
                   :sorts sorts
                   :premise (vec :and bounds :has_current :has_incoming retry #(:= :size :limit) metadata)
                   :conclusion rust-accepts)
                 (defmutant "bad-term-only"
                   :description "A higher log ID can still move the applied index backward."
                   :sorts sorts
                   :premise (vec :and bounds :has_current :has_incoming metadata
                                 #(:<= :size :limit) (vec :> new-id old-id) #(:< :i :i0))
                   :conclusion contract-admits))))))))))
