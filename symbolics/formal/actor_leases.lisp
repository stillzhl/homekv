;;;; Specs 0010 (REQ-ACT-006/008/009) and 0013 (REQ-C1-004/005).
;;;; Time is in milliseconds. Ordered integers abstract Rust Ballot pairs.
;;;; The three-node state and the five-node joint configuration have separate
;;;; invariants. Neither predicate includes elapsed time or process liveness.
;;;;
;;;; Native Common Lisp (`axiom.dsl.user`) formal suite emitted to static Canonical v1
;;;; `symbolics/formal/actor_leases.edn` via `symbolics/emit`.
;;;; Uses native Spec 0019 `:/` keyword support and upgrades all 15 proofs to
;;;; `defproof-law` with `:assumptions` + `:premise-witness? +ax-true+`.
;;;; All 23 obligations: 15 proofs, 3 witnesses, 5 mutants.

(in-package #:axiom.dsl.user)

(let* ((lease-l #(:rat 120 1))
       (delta #(:rat 15 1))
       (eps #(:rat 1 20))
       (r0 #(:rat 0 1))
       (r1 #(:rat 1 1))
       (r2 #(:rat 2 1))
       (lease-assumptions
         #("Monotonic clock-rate skew bounded within +/-5% (0.95 <= r <= 1.05)."
           "Lease duration L = 120ms and guard margin DELTA = 15ms."
           "Durable-before-promise persistence and majority-sealed fence handover."
           "Joint-quorum intersection across C_old={0,1,2} and C_new={2,3,4} for N=5, RF=3."))
       (valid-rate-def
         (dict :name :valid-rate
               :params #(#(:r :real))
               :return :bool
               :body (vec :and
                          (vec :>= :r (vec :- r1 eps))
                          (vec :<= :r (vec :+ r1 eps)))))
       (rate-defs (vec valid-rate-def))
       (node-inv-def
         (dict :name :node-inv
               :params #(#(:idx :int)
                         #(:af :int) #(:ao :int) #(:pl :bool) #(:hs :int) #(:hv :int)
                         #(:rm :bool)
                         #(:pf :int) #(:df :int) #(:as :int) #(:cs :int)
                         #(:av :int) #(:cv :int) #(:dr :bool) #(:lh :bool))
               :return :bool
               :body #(:and
                       #(:= :df :pf)
                       #(:>= :pf 0)
                       #(:>= :as 0)
                       #(:>= :cs 0)
                       #(:<= :cs :as)
                       #(:<= :cs :hs)
                       #(:<= :as #(:+ :hs 1))
                       #(:implies #(:= :cs :hs) #(:= :cv :hv))
                       #(:implies #(:= :as :cs) #(:= :av :cv))
                       #(:implies #(:and :lh #(:not= :idx :ao))
                                  #(:and :pl :rm #(:= :pf :af)))
                       #(:implies #(:and :lh #(:not :dr) #(:not= :idx :ao))
                                  #(:and #(:= :cs :hs) #(:= :cv :hv)))
                       #(:implies #(:and #(:= :idx :ao) :pl #(:not :dr))
                                  #(:and #(:= :cs :hs) #(:= :cv :hv)))
                       #(:implies #(:and :rm #(:< :cs :hs))
                                  :dr))))
       (state-inv-def
         (dict :name :state-inv
               :params #(#(:af :int) #(:ao :int) #(:pl :bool) #(:hs :int) #(:hv :int)
                         #(:r0 :bool) #(:r1 :bool) #(:r2 :bool)
                         #(:pf0 :int) #(:df0 :int) #(:as0 :int) #(:cs0 :int)
                         #(:av0 :int) #(:cv0 :int) #(:d0 :bool) #(:l0 :bool)
                         #(:pf1 :int) #(:df1 :int) #(:as1 :int) #(:cs1 :int)
                         #(:av1 :int) #(:cv1 :int) #(:d1 :bool) #(:l1 :bool)
                         #(:pf2 :int) #(:df2 :int) #(:as2 :int) #(:cs2 :int)
                         #(:av2 :int) #(:cv2 :int) #(:d2 :bool) #(:l2 :bool))
               :return :bool
               :body #(:and
                       #(:> :af 0)
                       #(:>= :ao 0)
                       #(:< :ao 3)
                       #(:>= :hs 0)
                       #(:implies #(:= :hs 0) #(:= :hv 0))
                       #(:majority #(:>= :pf0 :af) #(:>= :pf1 :af) #(:>= :pf2 :af))
                       #(:majority #(:>= :df0 :af) #(:>= :df1 :af) #(:>= :df2 :af))
                       #(:node-inv 0 :af :ao :pl :hs :hv :r0 :pf0 :df0 :as0 :cs0 :av0 :cv0 :d0 :l0)
                       #(:node-inv 1 :af :ao :pl :hs :hv :r1 :pf1 :df1 :as1 :cs1 :av1 :cv1 :d1 :l1)
                       #(:node-inv 2 :af :ao :pl :hs :hv :r2 :pf2 :df2 :as2 :cs2 :av2 :cv2 :d2 :l2))))
       ;; Vector preserves definition order so :state-inv can call :node-inv.
       (state-defs (vec node-inv-def state-inv-def))
       (state-sorts
         (dict :active_fence :int
               :active_owner :int
               :primary_leased :bool
               :guard_active :bool
               :history_slot :int
               :history_val :int
               :roster_0 :bool :roster_1 :bool :roster_2 :bool
               :pf_0 :int :df_0 :int :as_0 :int :cs_0 :int :av_0 :int :cv_0 :int :dirty_0 :bool :lease_0 :bool
               :pf_1 :int :df_1 :int :as_1 :int :cs_1 :int :av_1 :int :cv_1 :int :dirty_1 :bool :lease_1 :bool
               :pf_2 :int :df_2 :int :as_2 :int :cs_2 :int :av_2 :int :cv_2 :int :dirty_2 :bool :lease_2 :bool))
       (state-inv-fields
         '(:active_fence :active_owner :primary_leased :history_slot :history_val
           :roster_0 :roster_1 :roster_2
           :pf_0 :df_0 :as_0 :cs_0 :av_0 :cv_0 :dirty_0 :lease_0
           :pf_1 :df_1 :as_1 :cs_1 :av_1 :cv_1 :dirty_1 :lease_1
           :pf_2 :df_2 :as_2 :cs_2 :av_2 :cv_2 :dirty_2 :lease_2))
       (state-inv-s
         (apply #'vec :state-inv state-inv-fields))
       ;; Name the fields a step changes, then pack them in the invariant's order.
       ;; pf/df are promised/durable fences, as/cs accepted/committed slots and
       ;; av/cv the corresponding values. A missing field fails SMT validation.
       (symbolic-state
         (loop for k in (cons :guard_active state-inv-fields)
               collect k collect k))
       ;; --- 5-node (N=5, RF=3) joint-quorum definitions: C_old={0,1,2}, C_new={2,3,4} ---
       (joint-state-inv-def
         (dict :name :joint-state-inv
               :params #(#(:af :int) #(:ao :int) #(:pl :bool) #(:hs :int) #(:hv :int)
                         #(:r0 :bool) #(:r1 :bool) #(:r2 :bool) #(:r3 :bool) #(:r4 :bool)
                         #(:pf0 :int) #(:df0 :int) #(:as0 :int) #(:cs0 :int)
                         #(:av0 :int) #(:cv0 :int) #(:d0 :bool) #(:l0 :bool)
                         #(:pf1 :int) #(:df1 :int) #(:as1 :int) #(:cs1 :int)
                         #(:av1 :int) #(:cv1 :int) #(:d1 :bool) #(:l1 :bool)
                         #(:pf2 :int) #(:df2 :int) #(:as2 :int) #(:cs2 :int)
                         #(:av2 :int) #(:cv2 :int) #(:d2 :bool) #(:l2 :bool)
                         #(:pf3 :int) #(:df3 :int) #(:as3 :int) #(:cs3 :int)
                         #(:av3 :int) #(:cv3 :int) #(:d3 :bool) #(:l3 :bool)
                         #(:pf4 :int) #(:df4 :int) #(:as4 :int) #(:cs4 :int)
                         #(:av4 :int) #(:cv4 :int) #(:d4 :bool) #(:l4 :bool))
               :return :bool
               :body #(:and
                       #(:> :af 0)
                       #(:>= :ao 0)
                       #(:< :ao 5)
                       #(:>= :hs 0)
                       #(:implies #(:= :hs 0) #(:= :hv 0))
                       #(:majority #(:>= :pf0 :af) #(:>= :pf1 :af) #(:>= :pf2 :af))
                       #(:majority #(:>= :pf2 :af) #(:>= :pf3 :af) #(:>= :pf4 :af))
                       #(:majority #(:>= :df0 :af) #(:>= :df1 :af) #(:>= :df2 :af))
                       #(:majority #(:>= :df2 :af) #(:>= :df3 :af) #(:>= :df4 :af))
                       #(:node-inv 0 :af :ao :pl :hs :hv :r0 :pf0 :df0 :as0 :cs0 :av0 :cv0 :d0 :l0)
                       #(:node-inv 1 :af :ao :pl :hs :hv :r1 :pf1 :df1 :as1 :cs1 :av1 :cv1 :d1 :l1)
                       #(:node-inv 2 :af :ao :pl :hs :hv :r2 :pf2 :df2 :as2 :cs2 :av2 :cv2 :d2 :l2)
                       #(:node-inv 3 :af :ao :pl :hs :hv :r3 :pf3 :df3 :as3 :cs3 :av3 :cv3 :d3 :l3)
                       #(:node-inv 4 :af :ao :pl :hs :hv :r4 :pf4 :df4 :as4 :cs4 :av4 :cv4 :d4 :l4))))
       (joint-defs (vec node-inv-def joint-state-inv-def))
       (joint-rate-defs (vec valid-rate-def node-inv-def joint-state-inv-def))
       (joint-state-sorts
         (ax-merge state-sorts
                   (dict :roster_3 :bool :roster_4 :bool
                         :pf_3 :int :df_3 :int :as_3 :int :cs_3 :int :av_3 :int :cv_3 :int :dirty_3 :bool :lease_3 :bool
                         :pf_4 :int :df_4 :int :as_4 :int :cs_4 :int :av_4 :int :cv_4 :int :dirty_4 :bool :lease_4 :bool)))
       (joint-state-inv-s
         #(:joint-state-inv
           :active_fence :active_owner :primary_leased :history_slot :history_val
           :roster_0 :roster_1 :roster_2 :roster_3 :roster_4
           :pf_0 :df_0 :as_0 :cs_0 :av_0 :cv_0 :dirty_0 :lease_0
           :pf_1 :df_1 :as_1 :cs_1 :av_1 :cv_1 :dirty_1 :lease_1
           :pf_2 :df_2 :as_2 :cs_2 :av_2 :cv_2 :dirty_2 :lease_2
           :pf_3 :df_3 :as_3 :cs_3 :av_3 :cv_3 :dirty_3 :lease_3
           :pf_4 :df_4 :as_4 :cs_4 :av_4 :cv_4 :dirty_4 :lease_4))
       (t-old-exp (vec :+ :t_p_send (vec :/ lease-l :r_p))))
  (labels ((plist-merge (base patch)
             (let ((res (copy-list base)))
               (loop for (k v) on patch by #'cddr
                     do (setf (getf res k) v))
               res))
           (field-get (s k)
             (multiple-value-bind (ind val) (get-properties s (list k))
               (unless ind
                 (dsl-error "Missing state field in actor_leases model" (dict :field k)))
               val))
           (invariant (s)
             (apply #'vec :state-inv (mapcar (lambda (k) (field-get s k)) state-inv-fields)))
           (at-fence (fence owner slot value leases)
             (list :active_fence fence :active_owner owner :primary_leased +ax-true+
                   :history_slot slot :history_val value
                   :roster_0 +ax-false+ :roster_1 +ax-false+ :roster_2 +ax-false+
                   :pf_0 fence :df_0 fence :as_0 slot :cs_0 slot :av_0 value :cv_0 value
                   :pf_1 fence :df_1 fence :as_1 slot :cs_1 slot :av_1 value :cv_1 value
                   :pf_2 fence :df_2 fence :as_2 slot :cs_2 slot :av_2 value :cv_2 value
                   :dirty_0 +ax-false+ :dirty_1 +ax-false+ :dirty_2 +ax-false+
                   :lease_0 (nth 0 leases) :lease_1 (nth 1 leases) :lease_2 (nth 2 leases)))
           ;; The election lemma assumes a majority can promise the successor fence.
           ;; Its atomic post-state installs that fence and history on all three nodes.
           (elect (s owner fence)
             (list :guard (vec :and (invariant s) (vec :>= owner 0) (vec :< owner 3)
                               (vec :majority (vec :< (field-get s :pf_0) fence)
                                    (vec :< (field-get s :pf_1) fence)
                                    (vec :< (field-get s :pf_2) fence)))
                   :after (at-fence fence owner (field-get s :history_slot) (field-get s :history_val)
                                    (list (vec := 0 owner) (vec := 1 owner) (vec := 2 owner)))))
           ;; Frame convention for the other atomic steps. Unmentioned fields keep
           ;; their values from the arbitrary symbolic pre-state.
           (invariant-after (changes)
             (invariant (plist-merge symbolic-state changes)))
           (promised-majority (fence)
             (vec :majority (vec :>= :pf_0 fence) (vec :>= :pf_1 fence) (vec :>= :pf_2 fence)))
           ;; Shared by the three-node and joint read lemmas.
           (stale-backup (i)
             (vec :and (vec :not= i :active_owner)
                  (kw (format nil "lease_~D" i))
                  (vec :not (kw (format nil "dirty_~D" i)))
                  (vec :not= (kw (format nil "cv_~D" i)) :history_val)))
           (clean-backups-agree (nodes)
             (vec :not (apply #'vec :or (mapcar #'stale-backup nodes))))
           (reboot-deadline (time rate)
             (vec :+ time (vec :/ (vec :+ lease-l delta) rate)))
           ;; One possible execution at unit clock rates. The crash takes the primary
           ;; offline and clears volatile leases. The durable image survives. A restart
           ;; with a nonzero promise arms a new full quiet period on that same node.
           (crash-primary (s time)
             (list :guard (vec :and (field-get s :online) (field-get s :primary_leased) (field-get s :lease_0)
                               (vec := (field-get s :active_owner) 0)
                               (vec :> time (field-get s :time))
                               (vec :< time (field-get s :lease_until)))
                   :after (plist-merge s (list :online +ax-false+
                                               :time time
                                               :primary_leased +ax-false+
                                               :lease_0 +ax-false+))))
           (reboot-primary (s time)
             (list :guard (vec :and (vec :not (field-get s :online)) (vec :not (field-get s :lease_0))
                               (vec :> time (field-get s :time)) (vec :> (field-get s :df_0) 0))
                   :after (plist-merge s (list :online +ax-true+
                                               :time time
                                               :pf_0 (field-get s :df_0)
                                               :guard_until (reboot-deadline time r1)))))
           (take-over (s time owner)
             (let ((step (elect s owner (vec :+ (field-get s :active_fence) 1))))
               (list :guard (vec :and (field-get s :online)
                                 (vec :not (field-get s :primary_leased))
                                 (vec :>= time (field-get s :guard_until))
                                 (vec :not= owner (field-get s :active_owner))
                                 (getf step :guard))
                     :after (plist-merge (getf step :after)
                                         (list :online (field-get s :online)
                                               :time time
                                               :lease_until (vec :+ time lease-l))))))
           ;; The fence branch of HandleLinearizableSlotAccept on replica 0, assuming
           ;; stable membership. A delayed request carries its original fence.
           (passes-slot-fence (receiver requested)
             (vec :>= requested (field-get receiver :pf_0)))
           (checked-step (step)
             (vec :and (getf step :guard) (invariant (getf step :after)))))
    (let* ((initial (at-fence 1 0 0 0 (list +ax-true+ +ax-false+ +ax-false+)))
           (election (elect symbolic-state :new_owner :nf))
           (failover-trace
             (let* ((start (plist-merge initial (list :online +ax-true+ :time r0 :lease_until lease-l)))
                    (crash (crash-primary start :t_crash))
                    (reboot (reboot-primary (getf crash :after) :t_reboot))
                    (takeover (take-over (getf reboot :after) :t_elect :new_owner))
                    (current (getf takeover :after)))
               (vec :and
                    (invariant start)
                    (vec := :old_owner (field-get start :active_owner))
                    (vec := :old_fence (field-get start :active_fence))
                    (passes-slot-fence start :old_fence)
                    (checked-step crash)
                    (checked-step reboot)
                    (vec := :recovered_fence (field-get (getf reboot :after) :pf_0))
                    #(:= :recovered_fence :old_fence)
                    (vec := :guard_until (field-get (getf reboot :after) :guard_until))
                    (checked-step takeover)
                    (vec := :new_owner (field-get current :active_owner))
                    #(:not= :new_owner :old_owner)
                    (vec := :new_fence (field-get current :active_fence))
                    #(:> :new_fence :old_fence)
                    (vec :> :t_delivery (field-get current :time))
                    (vec :< :t_delivery (field-get current :lease_until))
                    (field-get current :online)
                    (passes-slot-fence current :new_fence)
                    (vec := :old_request_accepted (passes-slot-fence current :old_fence))
                    #(:not :old_request_accepted)))))
      (defformal-suite "actor_leases"
        :description "Actor lease timing, fence and slot invariants, and joint-quorum conditions."
        :declarations
        (vec
         ;; --- 1. Bounded clock-skew real-time lease proofs ---

         (defproof-law "actor-sublease-non-overlap"
           :description "The backup expires before the roster guard, which ends by primary expiry."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts (dict :r_p :real :r_b :real
                        :t_p_send :real :t_b_send :real :t_p_grant :real
                        :g :real :rem_local :real)
           :defs rate-defs
           :premise (vec :and
                         #(:valid-rate :r_p)
                         #(:valid-rate :r_b)
                         #(:<= :t_b_send :t_p_grant)
                         #(:<= :t_p_send :t_p_grant)
                         (vec := :rem_local (vec :- lease-l #(:* #(:- :t_p_grant :t_p_send) :r_p)))
                         (vec :> :rem_local (vec :* r2 delta))
                         (vec :> :g r0)
                         (vec :<= :g (vec :- :rem_local delta)))
           :conclusion (vec :let (vec (vec :t_b_exp (vec :+ :t_b_send (vec :/ :g :r_b)))
                                      (vec :t_rg_exp (vec :+ :t_p_grant (vec :/ (vec :+ :g delta) :r_p)))
                                      (vec :t_p_exp (vec :+ :t_p_send (vec :/ lease-l :r_p))))
                            #(:and
                              #(:< :t_b_exp :t_rg_exp)
                              #(:<= :t_rg_exp :t_p_exp))))

         (defproof-law "actor-primary-fence-non-overlap"
           :description "Waiting out the remaining guard places takeover after old primary expiry."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts (dict :r_p :real :r_a :real :r_n :real
                        :t_p_send :real :t_a_recv :real
                        :d_elapsed :real :wait_local :real)
           :defs rate-defs
           :premise (vec :and
                         #(:valid-rate :r_p)
                         #(:valid-rate :r_a)
                         #(:valid-rate :r_n)
                         #(:<= :t_p_send :t_a_recv)
                         (vec :>= :d_elapsed r0)
                         (vec :>= :wait_local (vec :- (vec :+ lease-l delta) #(:* :d_elapsed :r_a)))
                         (vec :>= :wait_local r0))
           :conclusion (vec :let #(#(:t_a_recv2 #(:+ :t_a_recv :d_elapsed)))
                            (vec :< t-old-exp (vec :+ :t_a_recv2 (vec :/ :wait_local :r_n)))))

         (defproof-law "actor-reboot-guard-non-overlap"
           :description "A full guard starting at reboot outlasts the old primary lease."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts (dict :r_p :real :r_n :real
                        :t_p_send :real :t_a_recv :real :t_reboot :real)
           :defs rate-defs
           :premise #(:and
                      #(:valid-rate :r_p)
                      #(:valid-rate :r_n)
                      #(:<= :t_p_send :t_a_recv)
                      #(:<= :t_a_recv :t_reboot))
           :conclusion (vec :< t-old-exp (reboot-deadline :t_reboot :r_n)))

         ;; --- 2. Inductive 3-replica protocol & persistence proofs ---

         (defproof-law "actor-init"
           :description "The initial state with owner 0 and fence 1 satisfies the three-node invariant."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts (dict)
           :defs state-defs
           :premise +ax-true+
           :conclusion (invariant initial))

         (defproof-law "actor-fence-elect"
           :description "A majority enables election. Installing the next fence everywhere preserves the invariant."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts (ax-merge state-sorts (dict :new_owner :int))
           :defs state-defs
           :premise (vec :let #(#(:nf #(:+ :active_fence 1)))
                         (getf election :guard))
           :conclusion (vec :let #(#(:nf #(:+ :active_fence 1)))
                            (invariant (getf election :after))))

         (defproof-law "actor-slot-accept"
           :description "Accepting the next value and marking owner and roster dirty preserves the invariant."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts (ax-merge state-sorts (dict :new_val :int))
           :defs state-defs
           :premise (vec :and
                         state-inv-s
                         :primary_leased
                         #(:= :active_owner 0)
                         #(:not= :new_val :history_val))
           :conclusion (vec :let #(#(:ns #(:+ :history_slot 1)))
                            (invariant-after
                             (list :as_0 :ns :av_0 :new_val :dirty_0 +ax-true+
                                   :as_1 :ns :av_1 :new_val :dirty_1 (vec :ite :roster_1 +ax-true+ :dirty_1)
                                   :as_2 :ns :av_2 :new_val :dirty_2 (vec :ite :roster_2 +ax-true+ :dirty_2)))))

         (defproof-law "actor-slot-commit"
           :description "Applying an accepted value to owner and roster preserves the invariant."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts (ax-merge state-sorts (dict :new_val :int))
           :defs state-defs
           :premise (vec :and
                         state-inv-s
                         :primary_leased
                         #(:= :active_owner 0)
                         #(:= :as_0 #(:+ :history_slot 1))
                         #(:= :av_0 :new_val)
                         :dirty_0
                         #(:implies :roster_1 :dirty_1)
                         #(:implies :roster_2 :dirty_2))
           :conclusion (vec :let #(#(:ns #(:+ :history_slot 1)))
                            (invariant-after
                             (list :history_slot :ns :history_val :new_val
                                   :as_0 :ns :cs_0 :ns :av_0 :new_val :cv_0 :new_val :dirty_0 +ax-false+
                                   :as_1 #(:ite :roster_1 :ns :as_1)
                                   :cs_1 #(:ite :roster_1 :ns :cs_1)
                                   :av_1 #(:ite :roster_1 :new_val :av_1)
                                   :cv_1 #(:ite :roster_1 :new_val :cv_1)
                                   :dirty_1 (vec :ite :roster_1 +ax-false+ :dirty_1)
                                   :as_2 #(:ite :roster_2 :ns :as_2)
                                   :cs_2 #(:ite :roster_2 :ns :cs_2)
                                   :av_2 #(:ite :roster_2 :new_val :av_2)
                                   :cv_2 #(:ite :roster_2 :new_val :cv_2)
                                   :dirty_2 (vec :ite :roster_2 +ax-false+ :dirty_2)))))

         (defproof-law "actor-sublease-grant"
           :description "Catching replica 1 up before granting it a sublease preserves the invariant."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts state-sorts
           :defs state-defs
           :premise (vec :and
                         state-inv-s
                         :primary_leased
                         #(:= :active_owner 0)
                         #(:not :dirty_0)
                         #(:= :pf_1 :active_fence))
           :conclusion (invariant-after
                        (list :roster_1 +ax-true+ :lease_1 +ax-true+ :dirty_1 +ax-false+
                              :as_1 :history_slot :cs_1 :history_slot
                              :av_1 :history_val :cv_1 :history_val)))

         (defproof-law "actor-crash-reopen"
           :description "Non-owner 1 restores its durable promise and drops its lease without breaking the invariant."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts state-sorts
           :defs state-defs
           :premise (vec :and
                         state-inv-s
                         #(:not= :active_owner 1))
           :conclusion (invariant-after (list :pf_1 :df_1 :lease_1 +ax-false+)))

         (defproof-law "actor-no-split-brain"
           :description "A majority has promised the active fence or higher in every state satisfying the invariant."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts state-sorts
           :defs state-defs
           :premise state-inv-s
           :conclusion (promised-majority :active_fence))

         (defproof-law "actor-bodega-read-linearizable"
           :description "In an invariant state every clean leased backup holds the history value."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts state-sorts
           :defs state-defs
           :premise state-inv-s
           :conclusion (clean-backups-agree '(0 1 2)))

         (defproof-law "actor-recovery-quorum-safety"
           :description "Any two majorities of the same three replicas share a voter."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts (dict :q1_0 :bool :q1_1 :bool :q1_2 :bool
                        :q2_0 :bool :q2_1 :bool :q2_2 :bool)
           :premise #(:and
                      #(:majority :q1_0 :q1_1 :q1_2)
                      #(:majority :q2_0 :q2_1 :q2_2))
           :conclusion #(:or
                         #(:and :q1_0 :q2_0)
                         #(:and :q1_1 :q2_1)
                         #(:and :q1_2 :q2_2)))

         ;; --- 2b. Spec 0013 N=5, RF=3 joint-quorum reconfiguration proofs ---

         (defproof-law "actor-joint-quorum-intersection"
           :description "Two joint quorums overlap in each group. Each also meets every single-group majority."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts (dict :q1_0 :bool :q1_1 :bool :q1_2 :bool :q1_3 :bool :q1_4 :bool
                        :q2_0 :bool :q2_1 :bool :q2_2 :bool :q2_3 :bool :q2_4 :bool
                        :s_old_0 :bool :s_old_1 :bool :s_old_2 :bool
                        :s_new_2 :bool :s_new_3 :bool :s_new_4 :bool)
           :premise #(:and
                      #(:majority :q1_0 :q1_1 :q1_2)
                      #(:majority :q1_2 :q1_3 :q1_4)
                      #(:majority :q2_0 :q2_1 :q2_2)
                      #(:majority :q2_2 :q2_3 :q2_4)
                      #(:majority :s_old_0 :s_old_1 :s_old_2)
                      #(:majority :s_new_2 :s_new_3 :s_new_4))
           :conclusion #(:and
                         #(:or #(:and :q1_0 :q2_0) #(:and :q1_1 :q2_1) #(:and :q1_2 :q2_2))
                         #(:or #(:and :q1_2 :q2_2) #(:and :q1_3 :q2_3) #(:and :q1_4 :q2_4))
                         #(:or #(:and :q1_0 :s_old_0) #(:and :q1_1 :s_old_1) #(:and :q1_2 :s_old_2))
                         #(:or #(:and :q1_2 :s_new_2) #(:and :q1_3 :s_new_3) #(:and :q1_4 :s_new_4))))

         (defproof-law "actor-joint-fence-handover"
           :description "Under the slot and barrier assumptions, a joint maximum recovers history and both groups seal the new fence."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts (ax-merge joint-state-sorts
                            (dict :q_0 :bool :q_1 :bool :q_2 :bool :q_3 :bool :q_4 :bool
                                  :nf :int :recovered_slot :int :recovered_val :int
                                  :finalize_ok :bool
                                  :df_0_next :int :df_1_next :int :df_2_next :int :df_3_next :int :df_4_next :int))
           :defs joint-defs
           :premise (vec :and
                         joint-state-inv-s
                         #(:> :history_slot 0)
                         #(:= :nf #(:+ :active_fence 1))
                         #(:majority :q_0 :q_1 :q_2)
                         #(:majority :q_2 :q_3 :q_4)
                         ;; Slot (history_slot, history_val) reached at least C_old majority or C_new majority.
                         #(:or
                           #(:majority #(:= :as_0 :history_slot) #(:= :as_1 :history_slot) #(:= :as_2 :history_slot))
                           #(:majority #(:= :as_2 :history_slot) #(:= :as_3 :history_slot) #(:= :as_4 :history_slot)))
                         #(:<= :as_0 :history_slot) #(:<= :as_1 :history_slot) #(:<= :as_2 :history_slot)
                         #(:<= :as_3 :history_slot) #(:<= :as_4 :history_slot)
                         #(:implies #(:= :as_0 :history_slot) #(:= :av_0 :history_val))
                         #(:implies #(:= :as_1 :history_slot) #(:= :av_1 :history_val))
                         #(:implies #(:= :as_2 :history_slot) #(:= :av_2 :history_val))
                         #(:implies #(:= :as_3 :history_slot) #(:= :av_3 :history_val))
                         #(:implies #(:= :as_4 :history_slot) #(:= :av_4 :history_val))
                         ;; merge_fence_snapshots picks the max accepted slot & value across the joint quorum.
                         #(:>= :recovered_slot 0)
                         #(:implies :q_0 #(:>= :recovered_slot :as_0))
                         #(:implies :q_1 #(:>= :recovered_slot :as_1))
                         #(:implies :q_2 #(:>= :recovered_slot :as_2))
                         #(:implies :q_3 #(:>= :recovered_slot :as_3))
                         #(:implies :q_4 #(:>= :recovered_slot :as_4))
                         #(:or
                           #(:and :q_0 #(:= :recovered_slot :as_0) #(:= :recovered_val :av_0))
                           #(:and :q_1 #(:= :recovered_slot :as_1) #(:= :recovered_val :av_1))
                           #(:and :q_2 #(:= :recovered_slot :as_2) #(:= :recovered_val :av_2))
                           #(:and :q_3 #(:= :recovered_slot :as_3) #(:= :recovered_val :av_3))
                           #(:and :q_4 #(:= :recovered_slot :as_4) #(:= :recovered_val :av_4)))
                         ;; Durable-before-promise update on every joint-quorum responder.
                         #(:= :df_0_next #(:ite :q_0 :nf :df_0))
                         #(:= :df_1_next #(:ite :q_1 :nf :df_1))
                         #(:= :df_2_next #(:ite :q_2 :nf :df_2))
                         #(:= :df_3_next #(:ite :q_3 :nf :df_3))
                         #(:= :df_4_next #(:ite :q_4 :nf :df_4))
                         ;; FinalizeReconfig catch-up barrier for learners {3, 4} = C_new \ C_old.
                         #(:implies :finalize_ok #(:and #(:>= :cs_3 :history_slot) #(:>= :cs_4 :history_slot))))
           :conclusion #(:and
                         #(:= :recovered_slot :history_slot)
                         #(:= :recovered_val :history_val)
                         #(:majority #(:>= :df_0_next :nf) #(:>= :df_1_next :nf) #(:>= :df_2_next :nf))
                         #(:majority #(:>= :df_2_next :nf) #(:>= :df_3_next :nf) #(:>= :df_4_next :nf))
                         #(:implies :finalize_ok #(:and #(:= :cs_3 :history_slot) #(:= :cs_4 :history_slot)))))

         (defproof-law "actor-joint-bodega-read-safe"
           :description "Clean leased backups match history, the old lease expires in time and finalized learners match history."
           :assumptions lease-assumptions
           :premise-witness? +ax-true+
           :sorts (ax-merge joint-state-sorts
                            (dict :r_p :real :r_a :real :r_n :real
                                  :t_p_send :real :t_a_recv :real
                                  :d_elapsed :real :wait_local :real
                                  :finalize_ok :bool))
           :defs joint-rate-defs
           :premise (vec :and
                         joint-state-inv-s
                         #(:valid-rate :r_p)
                         #(:valid-rate :r_a)
                         #(:valid-rate :r_n)
                         #(:<= :t_p_send :t_a_recv)
                         (vec :>= :d_elapsed r0)
                         (vec :>= :wait_local (vec :- (vec :+ lease-l delta) #(:* :d_elapsed :r_a)))
                         (vec :>= :wait_local r0)
                         #(:implies :finalize_ok #(:and #(:>= :cs_3 :history_slot) #(:>= :cs_4 :history_slot))))
           :conclusion (vec :and
                            (clean-backups-agree '(0 1 2 3 4))
                            (vec :< t-old-exp (vec :+ #(:+ :t_a_recv :d_elapsed) (vec :/ :wait_local :r_n)))
                            #(:implies :finalize_ok
                                       #(:and #(:= :cs_3 :history_slot) #(:= :cv_3 :history_val)
                                              #(:= :cs_4 :history_slot) #(:= :cv_4 :history_val)))))

         ;; --- 3. Two example states and one connected execution ---

         (defwitness "actor-0rtt-backup-read-reachable"
           :description "Example state with a clean leased backup matching a nonempty history."
           :sorts state-sorts
           :defs state-defs
           :premise (vec :and
                         state-inv-s
                         #(:= :active_owner 0)
                         :lease_1
                         #(:not :dirty_1))
           :conclusion #(:and
                         #(:> :history_slot 0)
                         #(:= :cv_1 :history_val)))

         (defwitness "actor-crash-reboot-failover-reachable"
           :description "A primary crashes and reopens. After its guard a different owner takes over and a delayed old request fails."
           :sorts (dict :t_crash :real :t_reboot :real :guard_until :real
                        :t_elect :real :t_delivery :real
                        :old_owner :int :old_fence :int :recovered_fence :int
                        :new_owner :int :new_fence :int :old_request_accepted :bool)
           :defs state-defs
           :premise +ax-true+
           :conclusion failover-trace)

         (defwitness "actor-joint-reconfig-reachable"
           :description "Example joint state with caught-up learners and disjoint single-group majorities."
           :sorts (ax-merge joint-state-sorts
                            (dict :q_old_0 :bool :q_old_1 :bool :q_old_2 :bool
                                  :q_new_2 :bool :q_new_3 :bool :q_new_4 :bool
                                  :finalize_ok :bool))
           :defs joint-defs
           :premise (vec :and
                         joint-state-inv-s
                         #(:= :active_owner 4)
                         #(:> :history_slot 0)
                         :lease_3
                         #(:not :dirty_3)
                         ;; Disjoint old/new single-config majorities exist in N=5, RF=3 ({0,1} vs {3,4}).
                         :q_old_0 :q_old_1 #(:not :q_old_2)
                         #(:not :q_new_2) :q_new_3 :q_new_4
                         #(:>= :cs_3 :history_slot)
                         #(:>= :cs_4 :history_slot)
                         :finalize_ok)
           :conclusion #(:and
                         #(:majority :q_old_0 :q_old_1 :q_old_2)
                         #(:majority :q_new_2 :q_new_3 :q_new_4)
                         #(:= :cs_3 :history_slot)
                         #(:= :cs_4 :history_slot)
                         #(:= :cv_3 :history_val)
                         :finalize_ok))

         ;; --- 4. Adversarial mutants (must produce SAT counterexamples) ---

         (defmutant "bad-actor-same-node-zero-guard"
           :description "Immediate takeover can overlap the old primary lease."
           :sorts (dict :r_p :real :r_a :real :r_n :real
                        :t_p_send :real :t_a_recv :real
                        :d_elapsed :real :wait_local :real)
           :defs rate-defs
           :premise (vec :and
                         #(:valid-rate :r_p)
                         #(:valid-rate :r_a)
                         #(:valid-rate :r_n)
                         #(:<= :t_p_send :t_a_recv)
                         (vec := :d_elapsed r0)
                         (vec := :wait_local r0))
           :conclusion (vec :< t-old-exp (vec :+ :t_a_recv :d_elapsed (vec :/ :wait_local :r_n))))

         (defmutant "bad-actor-delayed-clear-dirty"
           :description "Clearing a lagging roster member’s dirty flag can break the invariant."
           :sorts state-sorts
           :defs state-defs
           :premise (vec :and
                         state-inv-s
                         :roster_1
                         :dirty_1
                         #(:< :cs_1 :history_slot))
           :conclusion (invariant-after (list :dirty_1 +ax-false+)))

         (defmutant "bad-actor-unpersisted-promise"
           :description "A promised majority can disappear on restart without durable promises."
           :sorts (dict :active_fence :int
                        :pf_0 :int :df_0 :int
                        :pf_1 :int :df_1 :int
                        :pf_2 :int :df_2 :int)
           :premise #(:and
                      #(:= :active_fence 2)
                      #(:= :pf_0 2) #(:= :df_0 1)
                      #(:= :pf_1 2) #(:= :df_1 1)
                      #(:= :pf_2 1) #(:= :df_2 1))
           :conclusion #(:majority
                         #(:>= :df_0 2)
                         #(:>= :df_1 2)
                         #(:>= :df_2 2)))

         (defmutant "bad-actor-zero-drift-margin"
           :description "A lease-length wait without the drift margin can be too short."
           :sorts (dict :r_p :real :r_a :real :r_n :real
                        :t_p_send :real :t_a_recv :real
                        :d_elapsed :real :wait_local :real)
           :defs rate-defs
           :premise (vec :and
                         #(:valid-rate :r_p)
                         #(:valid-rate :r_a)
                         #(:valid-rate :r_n)
                         #(:= :t_p_send :t_a_recv)
                         (vec := :d_elapsed r0)
                         (vec := :wait_local lease-l))
           :conclusion (vec :< t-old-exp (vec :+ :t_a_recv (vec :/ :wait_local :r_n))))

         (defmutant "bad-actor-direct-switch-no-joint"
           :description "Separate old and new majorities can be disjoint."
           :sorts (dict :q_old_0 :bool :q_old_1 :bool :q_old_2 :bool :q_old_3 :bool :q_old_4 :bool
                        :q_new_0 :bool :q_new_1 :bool :q_new_2 :bool :q_new_3 :bool :q_new_4 :bool)
           :premise #(:and
                      #(:not :q_old_3) #(:not :q_old_4)
                      #(:not :q_new_0) #(:not :q_new_1)
                      #(:majority :q_old_0 :q_old_1 :q_old_2)
                      #(:majority :q_new_2 :q_new_3 :q_new_4))
           :conclusion #(:or
                         #(:and :q_old_0 :q_new_0)
                         #(:and :q_old_1 :q_new_1)
                         #(:and :q_old_2 :q_new_2)
                         #(:and :q_old_3 :q_new_3)
                         #(:and :q_old_4 :q_new_4))))))))
