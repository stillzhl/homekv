;;;; HomeKV fixed three-voter shard inductive safety, reachability, and mutant suite.
;;;; Native Common Lisp (`axiom.dsl.user`) formal suite emitted to static Canonical v1
;;;; `symbolics/formal/replication.edn` via `symbolics/emit`.
;;;; All 46 obligations: 38 `defproof-law` proofs (with premise witnesses),
;;;; 3 reachability witnesses, and 5 adversarial mutants.

(in-package #:axiom.dsl.user)

(let* ((k-var :slot)
       (value-var :image)
       (pos-var :position)
       (links (list :reachable_0 :reachable_1 :reachable_2))
       (replication-assumptions
         #("Fixed three-voter shard quorum (majority = >= 2 of 3 replicas)."
           "Monotonic strictly increasing election ballots and append-only current-ballot leader tails."
           "Durable-before-ack log persistence and snapshot-prefix durability across replica reopen."))
       (suite-defs
         (vec
          (dict :name "log-at-least"
                :params #(#(:b :int) #(:n :int) #(:ob :int) #(:on :int))
                :return :bool
                :body #(:or #(:> :b :ob)
                            #(:and #(:= :b :ob) #(:>= :n :on))))
          (dict :name "fresh"
                :params #(#(:tm :int) #(:cm :int) #(:b :int) #(:n :int))
                :return :bool
                :body #(:log-at-least :b :n :tm :cm))
          (dict :name "replica-ok"
                :params #(#(:k :int) #(:ep :int) #(:tm :int) #(:cm :int) #(:hi :int)
                          #(:lb :int) #(:le :int) #(:ln :int)
                          #(:b :int) #(:e :int) #(:n :int) #(:a :int) #(:v :int) #(:s :int) #(:w :int))
                :return :bool
                :body #(:and
                        #(:>= :b 0)
                        #(:<= :b :ep)
                        #(:= #(:= :e 0) #(:= :b 0))
                        #(:>= :s 0)
                        #(:<= :s :a)
                        #(:<= :a :e)
                        #(:<= :a :cm)
                        #(:implies #(:<= :k :s) #(:= :w :hi))
                        #(:implies #(:<= :k :a) #(:and #(:= :v :hi) #(:= :n :hi)))
                        ;; A sufficiently new log includes the entire committed prefix.
                        #(:implies #(:fresh :tm :cm :b :e)
                                   #(:and #(:>= :e :cm)
                                          #(:implies #(:<= :k :cm) #(:= :n :hi))))
                        ;; Current-ballot tails come from a single append-only leader.
                        #(:implies #(:= :b :ep)
                                   #(:and #(:= :lb :ep)
                                          #(:<= :e :le)
                                          #(:implies #(:<= :k :e) #(:= :n :ln))))))
          (dict :name "invariant"
                :params #(#(:k :int) #(:ep :int) #(:tm :int) #(:cm :int) #(:hi :int)
                          #(:br :int) #(:ob :int) #(:fl :int)
                          #(:b0 :int) #(:e0 :int) #(:n0 :int) #(:a0 :int) #(:v0 :int) #(:s0 :int) #(:w0 :int)
                          #(:b1 :int) #(:e1 :int) #(:n1 :int) #(:a1 :int) #(:v1 :int) #(:s1 :int) #(:w1 :int)
                          #(:b2 :int) #(:e2 :int) #(:n2 :int) #(:a2 :int) #(:v2 :int) #(:s2 :int) #(:w2 :int))
                :return :bool
                :body #(:and
                        #(:> :ep 0)
                        #(:>= :tm 0)
                        #(:<= :tm :ep)
                        #(:>= :cm 0)
                        #(:= #(:= :tm 0) #(:= :cm 0))
                        #(:>= :br -1)
                        #(:<= :br :cm)
                        #(:>= :ob 0)
                        #(:<= :ob :cm)
                        #(:>= :fl -1)
                        #(:<= :fl :ob)
                        #(:implies #(:>= :br 0) #(:and #(:>= :fl 0) #(:<= :fl :br)))
                        #(:fresh :tm :cm :b0 :e0)
                        #(:majority
                          #(:fresh :tm :cm :b0 :e0)
                          #(:fresh :tm :cm :b1 :e1)
                          #(:fresh :tm :cm :b2 :e2))
                        #(:replica-ok :k :ep :tm :cm :hi :b0 :e0 :n0 :b0 :e0 :n0 :a0 :v0 :s0 :w0)
                        #(:replica-ok :k :ep :tm :cm :hi :b0 :e0 :n0 :b1 :e1 :n1 :a1 :v1 :s1 :w1)
                        #(:replica-ok :k :ep :tm :cm :hi :b0 :e0 :n0 :b2 :e2 :n2 :a2 :v2 :s2 :w2)))
          (dict :name "durable"
                :params #(#(:k :int) #(:through :int) #(:hi :int)
                          #(:e0 :int) #(:n0 :int) #(:e1 :int) #(:n1 :int) #(:e2 :int) #(:n2 :int))
                :return :bool
                :body #(:majority
                        #(:and #(:>= :e0 :through) #(:implies #(:<= :k :through) #(:= :n0 :hi)))
                        #(:and #(:>= :e1 :through) #(:implies #(:<= :k :through) #(:= :n1 :hi)))
                        #(:and #(:>= :e2 :through) #(:implies #(:<= :k :through) #(:= :n2 :hi)))))
          (dict :name "electorate"
                :params #(#(:l0 :bool) #(:l1 :bool) #(:l2 :bool)
                          #(:cb :int) #(:ce :int)
                          #(:b0 :int) #(:e0 :int) #(:b1 :int) #(:e1 :int) #(:b2 :int) #(:e2 :int))
                :return :bool
                :body #(:majority
                        #(:and :l0 #(:log-at-least :cb :ce :b0 :e0))
                        #(:and :l1 #(:log-at-least :cb :ce :b1 :e1))
                        #(:and :l2 #(:log-at-least :cb :ce :b2 :e2)))))))
  (labels ((mk-replica (i)
             (list :ballot  (kw (format nil "ballot_~D" i))
                   :end     (kw (format nil "end_~D" i))
                   :entry   (kw (format nil "entry_~D" i))
                   :applied (kw (format nil "applied_~D" i))
                   :view    (kw (format nil "view_~D" i))
                   :snap    (kw (format nil "snap_~D" i))
                   :saved   (kw (format nil "saved_~D" i))))
           (plist-merge (base patch)
             (let ((res (copy-list base)))
               (loop for (k v) on patch by #'cddr
                     do (setf (getf res k) v))
               res))
           (list-set (lst idx val)
             (let ((copy (copy-list lst)))
               (setf (nth idx copy) val)
               copy))
           (upd-node (s i patch)
             (let* ((ns (getf s :nodes))
                    (r (nth i ns)))
               (plist-merge s (list :nodes (list-set ns i (plist-merge r patch))))))
           (do-elect (s i)
             (let* ((ns (getf s :nodes))
                    (swapped (list-set (list-set ns 0 (nth i ns)) i (nth 0 ns))))
               (plist-merge s (list :epoch (vec :+ (getf s :epoch) 1)
                                    :nodes swapped
                                    :barrier -1
                                    :floor -1))))
           (do-commit (s)
             (let ((l (nth 0 (getf s :nodes))))
               (plist-merge s (list :term (getf l :ballot)
                                    :commit (getf l :end)
                                    :history (getf l :entry)))))
           (call-fresh (s r)
             (vec :fresh (getf s :term) (getf s :commit) (getf r :ballot) (getf r :end)))
           (call-durable (s through)
             (let* ((ns (getf s :nodes))
                    (r0 (nth 0 ns))
                    (r1 (nth 1 ns))
                    (r2 (nth 2 ns)))
               (vec :durable k-var through (getf s :history)
                    (getf r0 :end) (getf r0 :entry)
                    (getf r1 :end) (getf r1 :entry)
                    (getf r2 :end) (getf r2 :entry))))
           (call-electorate (s i lnks)
             (let* ((ns (getf s :nodes))
                    (c  (nth i ns))
                    (r0 (nth 0 ns))
                    (r1 (nth 1 ns))
                    (r2 (nth 2 ns)))
               (vec :electorate (nth 0 lnks) (nth 1 lnks) (nth 2 lnks)
                    (getf c :ballot) (getf c :end)
                    (getf r0 :ballot) (getf r0 :end)
                    (getf r1 :ballot) (getf r1 :end)
                    (getf r2 :ballot) (getf r2 :end))))
           (replica-args (r)
             (list (getf r :ballot) (getf r :end) (getf r :entry)
                   (getf r :applied) (getf r :view) (getf r :snap) (getf r :saved)))
           (call-inv (s)
             (let ((ns (getf s :nodes)))
               (apply #'vec
                      (append (list :invariant k-var
                                    (getf s :epoch) (getf s :term) (getf s :commit) (getf s :history)
                                    (getf s :barrier) (getf s :observed) (getf s :floor))
                              (replica-args (nth 0 ns))
                              (replica-args (nth 1 ns))
                              (replica-args (nth 2 ns))))))
           (starts-with-p (str prefix)
             (and (>= (length str) (length prefix))
                  (string= str prefix :end1 (length prefix))))
           (step-spec (s name pos val lnks)
             (let* ((ns (getf s :nodes))
                    (l  (nth 0 ns))
                    (r0 (nth 0 ns))
                    (r1 (nth 1 ns))
                    (r2 (nth 2 ns)))
               (cond
                 ((string= name "append")
                  (list :guard (nth 0 lnks)
                        :after (upd-node s 0
                                         (list :end (vec :+ (getf l :end) 1)
                                               :ballot (getf s :epoch)
                                               :entry (vec :ite (vec := k-var (vec :+ (getf l :end) 1))
                                                           val (getf l :entry))))))
                 ((string= name "commit")
                  (list :guard (vec :and
                                    (vec := (getf l :ballot) (getf s :epoch))
                                    (vec :> (getf l :end) (getf s :commit))
                                    (vec :majority
                                         (vec :and (vec := (getf r0 :ballot) (getf s :epoch))
                                                   (vec := (getf r0 :end) (getf l :end)))
                                         (vec :and (vec := (getf r1 :ballot) (getf s :epoch))
                                                   (vec := (getf r1 :end) (getf l :end)))
                                         (vec :and (vec := (getf r2 :ballot) (getf s :epoch))
                                                   (vec := (getf r2 :end) (getf l :end)))))
                        :after (do-commit s)))
                 ((string= name "write-return")
                  (list :guard (vec :and (vec :> pos 0) (vec :<= pos (getf l :applied)))
                        :after (plist-merge s (list :observed (vec :ite (vec :> pos (getf s :observed))
                                                                   pos (getf s :observed))))))
                 ((string= name "invoke")
                  (list :guard (vec := (getf s :floor) -1)
                        :after (plist-merge s (list :floor (getf s :observed)))))
                 ((string= name "read-index")
                  (list :guard (vec :and
                                    (vec :>= (getf s :floor) 0)
                                    (vec := (getf s :barrier) -1)
                                    (vec := (getf s :term) (getf s :epoch))
                                    (nth 0 lnks)
                                    (vec :majority (nth 0 lnks) (nth 1 lnks) (nth 2 lnks)))
                        :after (plist-merge s (list :barrier (getf s :commit)))))
                 ((string= name "read-return")
                  (list :guard (vec :and (vec :>= (getf s :barrier) 0)
                                    (vec :>= (getf l :applied) (getf s :barrier)))
                        :after (plist-merge s (list :barrier -1
                                                    :floor -1
                                                    :observed (vec :ite (vec :> (getf l :applied) (getf s :observed))
                                                                   (getf l :applied) (getf s :observed))))))
                 (t
                  (let* ((parts (cond
                                  ((starts-with-p name "replicate-")
                                   (list :replicate (if (string= name "replicate-1") 1 2)))
                                  ((starts-with-p name "elect-")
                                   (list :elect (cond ((string= name "elect-0") 0)
                                                      ((string= name "elect-1") 1)
                                                      (t 2))))
                                  ((starts-with-p name "apply-")
                                   (list :apply (cond ((string= name "apply-0") 0)
                                                      ((string= name "apply-1") 1)
                                                      (t 2))))
                                  ((starts-with-p name "snapshot-")
                                   (list :snapshot (cond ((string= name "snapshot-0") 0)
                                                         ((string= name "snapshot-1") 1)
                                                         (t 2))))
                                  ((starts-with-p name "install-")
                                   (list :install (cond ((string= name "install-0") 0)
                                                        ((string= name "install-1") 1)
                                                        (t 2))))
                                  ((starts-with-p name "reopen-")
                                   (list :reopen (cond ((string= name "reopen-0") 0)
                                                       ((string= name "reopen-1") 1)
                                                       (t 2))))
                                  (t (dsl-error "Unknown transition name" (dict :name name)))))
                         (kind (first parts))
                         (i (second parts))
                         (r (nth i ns))
                         (adv (vec :and (call-fresh s r)
                                   (vec :<= (getf r :applied) pos)
                                   (vec :<= pos (getf s :commit)))))
                    (ecase kind
                      (:replicate
                       (list :guard (vec :and (nth 0 lnks) (nth i lnks))
                             :after (upd-node s i (list :ballot (getf l :ballot)
                                                        :end (getf l :end)
                                                        :entry (getf l :entry)))))
                      (:elect
                       (list :guard (vec :and (nth i lnks) (call-electorate s i lnks))
                             :after (do-elect s i)))
                      (:apply
                       (list :guard adv
                             :after (upd-node s i (list :applied pos :view (getf r :entry)))))
                      (:snapshot
                       (list :guard +ax-true+
                             :after (upd-node s i (list :snap (getf r :applied)
                                                        :saved (getf r :view)))))
                      (:install
                       (list :guard adv
                             :after (upd-node s i (list :snap pos :saved (getf s :history)
                                                        :applied pos :view (getf s :history)))))
                      (:reopen
                       (let ((rec (upd-node s i (list :applied (getf r :snap)
                                                      :view (getf r :saved)))))
                         (list :guard +ax-true+
                               :after (if (= i 0)
                                          (plist-merge rec (list :barrier -1 :floor -1))
                                          rec)))))))))))
    (let* ((sym-state (list :epoch :epoch
                            :term :committed_ballot
                            :commit :commit
                            :history :history
                            :barrier :barrier
                            :observed :observed
                            :floor :floor
                            :nodes (list (mk-replica 0) (mk-replica 1) (mk-replica 2))))
           (zero-replica (list :ballot 0 :end 0 :entry 0 :applied 0 :view 0 :snap 0 :saved 0))
           (initial-state (list :epoch 1
                                :term 0
                                :commit 0
                                :history 0
                                :barrier -1
                                :observed 0
                                :floor -1
                                :nodes (list zero-replica zero-replica zero-replica)))
           (all-sorts-alist
             (append (list (cons k-var :int)
                           (cons value-var :int)
                           (cons pos-var :int)
                           (cons (nth 0 links) :bool)
                           (cons (nth 1 links) :bool)
                           (cons (nth 2 links) :bool)
                           (cons :epoch :int)
                           (cons :committed_ballot :int)
                           (cons :commit :int)
                           (cons :history :int)
                           (cons :barrier :int)
                           (cons :observed :int)
                           (cons :floor :int))
                     (loop for r in (getf sym-state :nodes)
                           append (list (cons (getf r :ballot) :int)
                                        (cons (getf r :end) :int)
                                        (cons (getf r :entry) :int)
                                        (cons (getf r :applied) :int)
                                        (cons (getf r :view) :int)
                                        (cons (getf r :snap) :int)
                                        (cons (getf r :saved) :int)))))
           (state-keys (list :epoch :committed_ballot :commit :history :barrier :observed :floor
                             :ballot_0 :end_0 :entry_0 :applied_0 :view_0 :snap_0 :saved_0
                             :ballot_1 :end_1 :entry_1 :applied_1 :view_1 :snap_1 :saved_1
                             :ballot_2 :end_2 :entry_2 :applied_2 :view_2 :snap_2 :saved_2))
           (pre (vec :and (vec :> k-var 0) (call-inv sym-state))))
      (labels ((lookup-sort (var)
                 (let ((v-ax (->ax var)))
                   (or (cdr (assoc v-ax all-sorts-alist :test (lambda (a b) (ax-equal? a (->ax b)))))
                       (dsl-error "Missing sort for variable" (dict :var v-ax)))))
               (state-sorts (extra-vars)
                 (let ((kvs nil))
                   (dolist (v (append state-keys extra-vars))
                     (push v kvs)
                     (push (lookup-sort v) kvs))
                   (apply #'dict (nreverse kvs))))
               (mk-transition-proof (spec)
                 (let* ((name (first spec))
                        (extras (second spec))
                        (st (step-spec sym-state name pos-var value-var links))
                        (guard (getf st :guard))
                        (after (getf st :after))
                        (l (nth 0 (getf sym-state :nodes)))
                        (reply
                          (cond
                            ((string= name "read-return")
                             (vec :and (vec :>= (getf sym-state :barrier) 0)
                                  (vec :>= (getf l :applied) (getf sym-state :barrier))
                                  (vec :>= (getf l :applied) (getf sym-state :floor))))
                            ((string= name "write-return")
                             (vec :and (vec :<= pos-var (getf l :applied))
                                  (call-durable sym-state pos-var)))
                            ((string= name "read-index")
                             (vec :and (vec :majority (nth 0 links) (nth 1 links) (nth 2 links))
                                  (nth 0 links)
                                  (vec := (getf after :barrier) (getf sym-state :commit))))
                            (t +ax-true+))))
                   (defproof-law name
                     :assumptions replication-assumptions
                     :premise-witness? +ax-true+
                     :sorts (state-sorts extras)
                     :premise (vec :and pre guard)
                     :conclusion (vec :and (call-inv after)
                                      reply
                                      (vec :>= (getf after :commit) (getf sym-state :commit))
                                      (vec :>= (getf after :observed) (getf sym-state :observed))
                                      (vec :implies (vec :<= k-var (getf sym-state :commit))
                                           (vec := (getf after :history) (getf sym-state :history)))
                                      (vec :implies (vec :>= (getf sym-state :barrier) 0)
                                           (vec :or (vec := (getf after :barrier) -1)
                                                (vec := (getf after :barrier) (getf sym-state :barrier)))))))))
        (let* ((transition-specs
                 (list (list "append"       (list k-var value-var (nth 0 links)))
                       (list "commit"       (list k-var))
                       (list "write-return" (list k-var pos-var))
                       (list "invoke"       (list k-var))
                       (list "read-index"   (cons k-var links))
                       (list "read-return"  (list k-var))
                       (list "elect-0"      (cons k-var links))
                       (list "apply-0"      (list k-var pos-var))
                       (list "snapshot-0"   (list k-var))
                       (list "install-0"    (list k-var pos-var))
                       (list "reopen-0"     (list k-var))
                       (list "replicate-1"  (list k-var (nth 0 links) (nth 1 links)))
                       (list "elect-1"      (cons k-var links))
                       (list "apply-1"      (list k-var pos-var))
                       (list "snapshot-1"   (list k-var))
                       (list "install-1"    (list k-var pos-var))
                       (list "reopen-1"     (list k-var))
                       (list "replicate-2"  (list k-var (nth 0 links) (nth 2 links)))
                       (list "elect-2"      (cons k-var links))
                       (list "apply-2"      (list k-var pos-var))
                       (list "snapshot-2"   (list k-var))
                       (list "install-2"    (list k-var pos-var))
                       (list "reopen-2"     (list k-var))))
               (init-proof
                 (defproof-law "init"
                   :assumptions replication-assumptions
                   :premise-witness? +ax-true+
                   :sorts (dict k-var :int)
                   :premise (vec :> k-var 0)
                   :conclusion (call-inv initial-state)))
               (ns (getf sym-state :nodes))
               (l (nth 0 ns))
               (property-proofs
                 (append
                  (list
                   (defproof-law "committed-quorum"
                     :assumptions replication-assumptions
                     :premise-witness? +ax-true+
                     :sorts (state-sorts (list k-var))
                     :premise pre
                     :conclusion (call-durable sym-state (getf sym-state :commit)))
                   (defproof-law "leader-completeness"
                     :assumptions replication-assumptions
                     :premise-witness? +ax-true+
                     :sorts (state-sorts (list k-var))
                     :premise (vec :and pre (vec :<= k-var (getf sym-state :commit)))
                     :conclusion (vec :and (vec :>= (getf l :end) k-var)
                                      (vec := (getf l :entry) (getf sym-state :history))))
                   (defproof-law "write-reply"
                     :assumptions replication-assumptions
                     :premise-witness? +ax-true+
                     :sorts (state-sorts (list k-var))
                     :premise (vec :and pre (vec :<= k-var (getf l :applied)))
                     :conclusion (vec :and (vec :<= k-var (getf sym-state :commit))
                                      (call-durable sym-state k-var)
                                      (vec := (getf l :view) (getf sym-state :history))))
                   (defproof-law "get-reply"
                     :assumptions replication-assumptions
                     :premise-witness? +ax-true+
                     :sorts (state-sorts (list k-var))
                     :premise (vec :and pre
                                   (vec :>= (getf sym-state :barrier) 0)
                                   (vec :>= (getf l :applied) (getf sym-state :barrier))
                                   (vec := k-var (getf l :applied)))
                     :conclusion (vec :and (vec :<= (getf sym-state :floor) k-var)
                                      (vec :<= k-var (getf sym-state :commit))
                                      (vec := (getf l :view) (getf sym-state :history))))
                   (defproof-law "no-minority-barrier"
                     :assumptions replication-assumptions
                     :premise-witness? +ax-true+
                     :sorts (state-sorts (cons k-var links))
                     :premise (vec :and pre (nth 0 links)
                                   (vec :majority (nth 0 links) (nth 1 links) (nth 2 links)))
                     :conclusion (vec :or (nth 1 links) (nth 2 links))))
                  (loop for i in '(0 1 2)
                        for r = (nth i ns)
                        append
                        (cons
                         (defproof-law (format nil "quorum-intersection-~D" i)
                           :assumptions replication-assumptions
                           :premise-witness? +ax-true+
                           :sorts (state-sorts (cons k-var links))
                           :premise (vec :and pre (call-electorate sym-state i links) (nth i links))
                           :conclusion (vec :and (vec :>= (getf r :end) (getf sym-state :commit))
                                            (vec :implies (vec :<= k-var (getf sym-state :commit))
                                                 (vec := (getf r :entry) (getf sym-state :history)))))
                         (cons
                          (defproof-law (format nil "restart-prefix-~D" i)
                            :assumptions replication-assumptions
                            :premise-witness? +ax-true+
                            :sorts (state-sorts (list k-var))
                            :premise (vec :and pre (vec :<= k-var (getf r :snap)))
                            :conclusion (vec :and (vec :<= k-var (getf sym-state :commit))
                                             (vec := (getf r :saved) (getf sym-state :history))))
                          (loop for j from 0 below i
                                for peer = (nth j ns)
                                collect
                                (defproof-law (format nil "apply-agreement-~D-~D" j i)
                                  :assumptions replication-assumptions
                                  :premise-witness? +ax-true+
                                  :sorts (state-sorts (list k-var))
                                  :premise (vec :and pre
                                                (vec :<= k-var (getf r :applied))
                                                (vec :<= k-var (getf peer :applied)))
                                  :conclusion (vec := (getf r :view) (getf peer :view)))))))))
               ;; Witness 1: concrete 18-step trace matching replication.py progress().
               (reachable-witness
                 (let* ((s0  initial-state)
                        (p1  (step-spec s0  "append"       (getf s0 :commit) value-var links))
                        (s1  (upd-node (getf p1 :after) 0 (list :entry :w_e1)))
                        (p2  (step-spec s1  "replicate-1"  (getf s1 :commit) value-var links))
                        (s2  (getf p2 :after))
                        (p3  (step-spec s2  "commit"       (getf s2 :commit) value-var links))
                        (s3  (getf p3 :after))
                        (p4  (step-spec s3  "apply-0"      (getf s3 :commit) value-var links))
                        (s4  (getf p4 :after))
                        (p5  (step-spec s4  "write-return" (getf s4 :commit) value-var links))
                        (s5  (plist-merge (getf p5 :after) (list :observed :w_o5)))
                        (p6  (step-spec s5  "invoke"       (getf s5 :commit) value-var links))
                        (s6  (getf p6 :after))
                        (p7  (step-spec s6  "read-index"   (getf s6 :commit) value-var links))
                        (s7  (getf p7 :after))
                        (p8  (step-spec s7  "read-return"  (getf s7 :commit) value-var links))
                        (s8  (plist-merge (getf p8 :after) (list :observed :w_o8)))
                        (p9  (step-spec s8  "snapshot-0"   (getf s8 :commit) value-var links))
                        (s9  (getf p9 :after))
                        (p10 (step-spec s9  "reopen-0"     (getf s9 :commit) value-var links))
                        (s10 (getf p10 :after))
                        (p11 (step-spec s10 "elect-1"      (getf s10 :commit) value-var links))
                        (s11 (getf p11 :after))
                        (p12 (step-spec s11 "append"       (getf s11 :commit) value-var links))
                        (s12 (upd-node (getf p12 :after) 0 (list :entry :w_e12)))
                        (p13 (step-spec s12 "replicate-2"  (getf s12 :commit) value-var links))
                        (s13 (getf p13 :after))
                        (p14 (step-spec s13 "commit"       (getf s13 :commit) value-var links))
                        (s14 (getf p14 :after))
                        (p15 (step-spec s14 "apply-0"      (getf s14 :commit) value-var links))
                        (s15 (getf p15 :after))
                        (p16 (step-spec s15 "invoke"       (getf s15 :commit) value-var links))
                        (s16 (getf p16 :after))
                        (p17 (step-spec s16 "read-index"   (getf s16 :commit) value-var links))
                        (s17 (getf p17 :after))
                        (p18 (step-spec s17 "read-return"  (getf s17 :commit) value-var links))
                        (s18 (plist-merge (getf p18 :after) (list :observed :w_o18)))
                        (body
                          (vec :and
                               (vec := k-var 1) (vec := value-var 42)
                               (nth 0 links) (nth 1 links) (nth 2 links)
                               (getf p1 :guard)  (call-inv s1)
                               (getf p2 :guard)  (call-inv s2)
                               (getf p3 :guard)  (call-inv s3)
                               (getf p4 :guard)  (call-inv s4)
                               (getf p5 :guard)  (call-inv s5)
                               (getf p6 :guard)  (call-inv s6)
                               (getf p7 :guard)  (call-inv s7)
                               (getf p8 :guard)  (call-inv s8)
                               (getf p9 :guard)  (call-inv s9)
                               (getf p10 :guard) (call-inv s10)
                               (getf p11 :guard) (call-inv s11)
                               (getf p12 :guard) (call-inv s12)
                               (getf p13 :guard) (call-inv s13)
                               (getf p14 :guard) (call-inv s14)
                               (getf p15 :guard) (call-inv s15)
                               (getf p16 :guard) (call-inv s16)
                               (getf p17 :guard) (call-inv s17)
                               (getf p18 :guard) (call-inv s18)
                               (vec := (getf s18 :commit) 2)
                               (vec := (getf s18 :observed) 2)
                               (vec := (getf (nth 0 (getf s18 :nodes)) :view) 42))))
                   (defwitness "reachable"
                     :sorts (dict k-var :int
                                  value-var :int
                                  (nth 0 links) :bool
                                  (nth 1 links) :bool
                                  (nth 2 links) :bool)
                     :premise +ax-true+
                     :conclusion
                     (vec :let (vec (vec :w_e1 (getf (nth 0 (getf (getf p1 :after) :nodes)) :entry)))
                          (vec :let (vec (vec :w_o5 (getf (getf p5 :after) :observed)))
                               (vec :let (vec (vec :w_o8 (getf (getf p8 :after) :observed)))
                                    (vec :let (vec (vec :w_e12 (getf (nth 0 (getf (getf p12 :after) :nodes)) :entry)))
                                         (vec :let (vec (vec :w_o18 (getf (getf p18 :after) :observed)))
                                              body))))))))
               ;; Witness 2: isolated locally appended command recovered by commit.
               (timeout-then-commit-witness
                 (let* ((s0 initial-state)
                        (p1 (step-spec s0 "append"      pos-var 7 (list +ax-true+ +ax-false+ +ax-false+)))
                        (s1 (upd-node (getf p1 :after) 0 (list :entry :t_e1)))
                        (cg (getf (step-spec s1 "commit" pos-var 0 links) :guard))
                        (p2 (step-spec s1 "replicate-1" pos-var 0 (list +ax-true+ +ax-true+ +ax-true+)))
                        (s2 (getf p2 :after))
                        (p3 (step-spec s2 "commit"      pos-var 0 (list +ax-true+ +ax-true+ +ax-true+)))
                        (s3 (getf p3 :after)))
                   (defwitness "timeout-then-commit"
                     :sorts (dict k-var :int)
                     :premise +ax-true+
                     :conclusion
                     (vec :let (vec (vec :t_e1 (getf (nth 0 (getf (getf p1 :after) :nodes)) :entry)))
                          (vec :and
                               (vec := k-var 1)
                               (getf p1 :guard) (call-inv s1)
                               (vec :not cg) (vec := (getf s1 :commit) 0) (vec := (getf s1 :observed) 0)
                               (getf p2 :guard) (call-inv s2)
                               (getf p3 :guard) (call-inv s3)
                               (vec := (getf s3 :commit) 1)
                               (vec := (getf s3 :history) 7))))))
               ;; Witness 3: isolated locally appended command replaced after election.
               (timeout-then-replace-witness
                 (let* ((s0 initial-state)
                        (p1 (step-spec s0 "append"      pos-var 7 (list +ax-true+ +ax-false+ +ax-false+)))
                        (s1 (upd-node (getf p1 :after) 0 (list :entry :t_e1)))
                        (cg (getf (step-spec s1 "commit" pos-var 0 links) :guard))
                        (p2 (step-spec s1 "elect-1"     pos-var 0 (list +ax-false+ +ax-true+ +ax-true+)))
                        (s2 (getf p2 :after))
                        (p3 (step-spec s2 "append"      pos-var 9 (list +ax-true+ +ax-false+ +ax-true+)))
                        (s3 (upd-node (getf p3 :after) 0 (list :entry :t_e3)))
                        (p4 (step-spec s3 "replicate-2" pos-var 0 (list +ax-true+ +ax-false+ +ax-true+)))
                        (s4 (getf p4 :after))
                        (p5 (step-spec s4 "commit"      pos-var 0 (list +ax-true+ +ax-true+ +ax-true+)))
                        (s5 (getf p5 :after)))
                   (defwitness "timeout-then-replace"
                     :sorts (dict k-var :int)
                     :premise +ax-true+
                     :conclusion
                     (vec :let (vec (vec :t_e1 (getf (nth 0 (getf (getf p1 :after) :nodes)) :entry)))
                          (vec :let (vec (vec :t_e3 (getf (nth 0 (getf (getf p3 :after) :nodes)) :entry)))
                               (vec :and
                                    (vec := k-var 1)
                                    (getf p1 :guard) (call-inv s1)
                                    (vec :not cg) (vec := (getf s1 :commit) 0) (vec := (getf s1 :observed) 0)
                                    (getf p2 :guard) (call-inv s2)
                                    (getf p3 :guard) (call-inv s3)
                                    (getf p4 :guard) (call-inv s4)
                                    (getf p5 :guard) (call-inv s5)
                                    (vec := (getf s5 :commit) 1)
                                    (vec := (getf s5 :history) 9)))))))
               ;; Adversarial mutants (must produce SAT counterexamples).
               (mutant-decls
                 (list
                  (defmutant "bad-election"
                    :sorts (state-sorts (list k-var))
                    :premise pre
                    :conclusion (call-inv (do-elect sym-state 1)))
                  (defmutant "bad-commit"
                    :sorts (state-sorts (list k-var))
                    :premise (vec :and pre
                                  (vec := (getf l :ballot) (getf sym-state :epoch))
                                  (vec :> (getf l :end) (getf sym-state :commit)))
                    :conclusion (call-inv (do-commit sym-state)))
                  (defmutant "bad-read"
                    :sorts (state-sorts (list k-var))
                    :premise (vec :and pre (vec :> (getf sym-state :barrier) 0))
                    :conclusion (vec :>= (getf l :applied) (getf sym-state :barrier)))
                  (defmutant "bad-ack"
                    :sorts (state-sorts (list k-var))
                    :premise (vec :and pre (vec :<= k-var (getf sym-state :commit)))
                    :conclusion (vec :<= k-var (getf l :applied)))
                  (defmutant "bad-restart"
                    :sorts (state-sorts (list k-var))
                    :premise (vec :and pre (vec :<= k-var (getf sym-state :commit)))
                    :conclusion (call-durable (upd-node sym-state 0 (list :end 0 :ballot 0 :entry 0))
                                              (getf sym-state :commit))))))
          (defformal-suite "replication"
            :description "Inductive safety, reachability witnesses, and adversarial mutants for a fixed three-voter shard."
            :timeout-ms 20000
            :defs suite-defs
            :declarations
            (apply #'vec
                   (append (list init-proof)
                           (mapcar #'mk-transition-proof transition-specs)
                           property-proofs
                           (list reachable-witness timeout-then-commit-witness timeout-then-replace-witness)
                           mutant-decls))))))))
