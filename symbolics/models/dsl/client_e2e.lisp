;;;; Spec 0009. Compile a reference counter history to HomeKV's bounded
;;;; relation language. Tokens here identify logical commands, independent
;;;; of the concrete IDs selected by the Rust client.

(in-package #:axiom.dsl.user)

(load (merge-pathnames #P"symbolics/models/dsl/contracts.lisp"
                       (uiop:ensure-directory-pathname
                        (or (uiop:getenv "HOMEKV_ROOT") (uiop:getcwd))))
      :verbose nil :print nil)

(flet ((apply-incr (state token)
         (let* ((seen (getf state :seen))
                (value (getf state :value))
                (hit (assoc token seen :test #'string=)))
           (if hit
               (list :seen seen :value value :reply (cdr hit))
               (let ((next-value (1+ value)))
                 (list :seen (acons token next-value seen)
                       :value next-value
                       :reply next-value))))))
  (let* ((initial (list :seen nil :value 0 :reply 0))
         (first-write (apply-incr initial "a/1"))
         (independent (apply-incr first-write "b/1"))
         ;; Election and movement preserve both committed state and dedup history.
         (retry (apply-incr first-write "a/1"))
         (moved (apply-incr retry "a/2"))
         ;; Each triple names a required observation, comparison and bound. The
         ;; complete finite domain is generated here, never by the producer.
         (checks
           (list (list "sessions.first" := (getf first-write :reply))
                 (list "sessions.second" := (getf independent :reply))
                 (list "sessions.read" := (getf independent :value))
                 (list "failover.leader-changed" := 1)
                 (list "failover.transport-retries" :minimum 1)
                 (list "failover.dedup-hits" :minimum 1)
                 (list "failover.reply" := (getf retry :reply))
                 (list "failover.read" := (getf retry :value))
                 (list "movement.before" := (getf first-write :reply))
                 (list "movement.epoch-advance" :minimum 1)
                 (list "movement.voters-replaced" := 1)
                 (list "movement.replayed" := (getf retry :reply))
                 (list "movement.after" := (getf moved :reply))
                 (list "movement.read" := (getf moved :value))
                 ;; A 60 ms topology round trip exhausts a 50 ms budget.
                 (list "deadline.data-requests" := (if (< (+ 30 30) 50) 1 0))
                 (list "deadline.timeout" := 1)
                 ;; At rest only a seed and the current endpoint are needed.
                 (list "pool.active" :maximum 2)
                 (list "pool.completed" := 32))))
    (flet ((mk-invariant (chk)
             (destructuring-bind (measurement op bound) chk
               (requirement (concatenate 'string "M9-T4/" measurement)
                 (given (vec := :measurement measurement)
                   (case op
                     (:minimum (vec :<= bound :value))
                     (:maximum (vec :<= :value bound))
                     (:= (vec := :value bound))
                     (otherwise (dsl-error "Unknown measurement comparison"))))))))
      (defrelation "homekv/client-e2e-contracts"
        :domains (dict :measurement (apply #'vec (mapcar #'first checks)))
        :observations (dict :value :nat)
        :invariants (apply #'vec (mapcar #'mk-invariant checks))))))
