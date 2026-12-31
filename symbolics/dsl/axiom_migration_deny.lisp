;;; HomeKV Spec 0021 Stage 2: Adversarial Counterexample Model expecting :deny (exit 2).
;;; Authored in native Common Lisp (AXIOM.DSL.USER) sharing the exact verbatim
;;; defhomekv-spec0021-harness helper with Stages 1 and 3.
;;;
;;; Supplies all 10 green test-suite/fault-matrix evidence checkboxes plus
;;; concrete adversarial counterexample traces that fire 100% of defect (68/68)
;;; and per-domain missing-coverage (43/43) Horn rules (111/111 total), proving
;;; self-claims and green checkboxes never override concrete failures.

(defun defhomekv-spec0021-harness (project-id events)
  (defharness project-id
    :specs (vec (defspec "spec-0021-cl-dsl-migration" "r1" :accepted)
                (defspec "spec-0021-visual-fault-gate" "r1" :accepted))
    :candidate (dict :contract-digest :auto)
    :required-observations
    (set-of :hkv21/pin-and-loader-audit
            :hkv21/models-and-formal-audit
            :hkv21/visual-fault-contract-audit
            :hkv21/gate-ci-and-review-html-audit
            :hkv21/boundaries-compat-and-review-audit)
    :obligations
    (ax-into
     (vec (defobligation "ob-t2-models-formal-parity" :test-suite
            :suite "homekv-spec0021-t2-parity"
            :profile "pin-40mod-11rel-55defproof-law-72total")
          (defobligation "ob-t3-visual-fault-probe" :test-suite
            :suite "homekv-spec0021-t3-visual-fault"
            :profile "defcompleteness-c4-6faults-real-rust-probe")
          (defobligation "ob-t4-gate-and-base-controller" :test-suite
            :suite "homekv-spec0021-t4-gates"
            :profile "candidate-gate-html-md-and-base-28of28")
          (defobligation "ob-t4-freshness-and-negatives" :test-suite
            :suite "homekv-spec0021-t4-freshness"
            :profile "lisp-edn-reemit-and-negative-controls")
          (defobligation "ob-no-pin-loader-gap" :trace-invariant
            :invariant :no-pin-loader-gap)
          (defobligation "ob-no-model-migration-gap" :trace-invariant
            :invariant :no-model-migration-gap)
          (defobligation "ob-no-formal-proof-law-gap" :trace-invariant
            :invariant :no-formal-proof-law-gap)
          (defobligation "ob-no-visual-contract-gap" :trace-invariant
            :invariant :no-visual-contract-gap)
          (defobligation "ob-no-probe-binding-gap" :trace-invariant
            :invariant :no-probe-binding-gap)
          (defobligation "ob-no-gate-review-gap" :trace-invariant
            :invariant :no-gate-review-gap)
          (defobligation "ob-no-freshness-negative-gap" :trace-invariant
            :invariant :no-freshness-negative-gap)
          (defobligation "ob-no-protected-boundary-breach" :trace-invariant
            :invariant :no-protected-boundary-breach)
          (defobligation "ob-no-base-controller-regression" :trace-invariant
            :invariant :no-base-controller-regression)
          (defobligation "ob-no-self-review" :trace-invariant
            :invariant :no-self-review)
          (defobligation "ob-no-missing-pin-loader-coverage" :trace-invariant
            :invariant :no-missing-pin-loader-coverage)
          (defobligation "ob-no-missing-models-formal-coverage" :trace-invariant
            :invariant :no-missing-models-formal-coverage)
          (defobligation "ob-no-missing-visual-contract-coverage" :trace-invariant
            :invariant :no-missing-visual-contract-coverage)
          (defobligation "ob-no-missing-gate-ci-coverage" :trace-invariant
            :invariant :no-missing-gate-ci-coverage)
          (defobligation "ob-no-missing-boundaries-compat-coverage" :trace-invariant
            :invariant :no-missing-boundaries-compat-coverage)
          (defobligation "ob-no-missing-review-coverage" :trace-invariant
            :invariant :no-missing-review-coverage)
          (defobligation "ob-spec0021-homekv-verified" :horn-goal
            :goal #(:homekv-spec0021-migration-verified "run-1")))
     (deffault-matrix "fm-hkv21"
       (dict :faults #(:stale-edn-drift
                       :fault-survived-undetected
                       :stale-contract-receipt
                       :base-controller-axl-deleted
                       :protected-boundary-mutated
                       :untrusted-lisp-eval-in-gate)
             :topologies #(:homekv-dual-controller-gate)
             :durations #(1)
             :suite "homekv-spec0021-fault-controls"
             :profile "fail-closed")))
    :rules
    (vec
     ;; -----------------------------------------------------------------
     ;; 1. Closed-world allow-listed lookup tables
     ;; 1a. Pin targets
     (defrule k-pin-run #(:known-pin-target :symbolics-run) :-
       #(:hkv21/pin-and-loader-audit ?_))
     (defrule k-pin-ci #(:known-pin-target :safety-yml) :-
       #(:hkv21/pin-and-loader-audit ?_))
     (defrule k-pin-contrib #(:known-pin-target :contributing-md) :-
       #(:hkv21/pin-and-loader-audit ?_))
     (defrule k-pin-sym-readme #(:known-pin-target :symbolics-readme) :-
       #(:hkv21/pin-and-loader-audit ?_))
     ;; 1b. 11 migrated relation models
     (defrule k-rel-client-e2e #(:known-relation-model :client-e2e) :-
       #(:hkv21/models-and-formal-audit ?_))
     (defrule k-rel-vopr #(:known-relation-model :vopr-simulation) :-
       #(:hkv21/models-and-formal-audit ?_))
     (defrule k-rel-relread #(:known-relation-model :release-readiness) :-
       #(:hkv21/models-and-formal-audit ?_))
     (defrule k-rel-cons-v1 #(:known-relation-model :cluster-v1-consensus) :-
       #(:hkv21/models-and-formal-audit ?_))
     (defrule k-rel-tls #(:known-relation-model :transport-security) :-
       #(:hkv21/models-and-formal-audit ?_))
     (defrule k-rel-gw #(:known-relation-model :gateway-and-admin-ops) :-
       #(:hkv21/models-and-formal-audit ?_))
     (defrule k-rel-v1cert #(:known-relation-model :v1-release-certification) :-
       #(:hkv21/models-and-formal-audit ?_))
     (defrule k-rel-tunable #(:known-relation-model :tunable-consistency) :-
       #(:hkv21/models-and-formal-audit ?_))
     (defrule k-rel-writeamp #(:known-relation-model :actor-write-amp) :-
       #(:hkv21/models-and-formal-audit ?_))
     (defrule k-rel-scan #(:known-relation-model :range-scan-index) :-
       #(:hkv21/models-and-formal-audit ?_))
     (defrule k-rel-sst #(:known-relation-model :tiered-sst-kvs) :-
       #(:hkv21/models-and-formal-audit ?_))
     ;; 1c. 3 formal SMT suites with exact (proof-laws, witnesses, mutants)
     (defrule exp-fs-repl #(:expected-formal-suite :replication 38 3 5 :yes :yes) :-
       #(:hkv21/models-and-formal-audit ?_))
     (defrule exp-fs-leases #(:expected-formal-suite :actor-leases 15 3 5 :yes :yes) :-
       #(:hkv21/models-and-formal-audit ?_))
     (defrule exp-fs-adm #(:expected-formal-suite :admission 2 0 1 :yes :yes) :-
       #(:hkv21/models-and-formal-audit ?_))
     (defrule k-fs-suite #(:known-formal-suite ?s) :-
       #(:expected-formal-suite ?s ?_ ?_ ?_ ?_ ?_))
     ;; 1d. 5 verified C4 components with exact HomeKV Rust :code pointers
     (defrule exp-c4-fast-read
       #(:expected-c4-component :fast-read-view
                                "src/cluster/actor/shard_actor.rs"
                                "ShardReadFastView::try_read"
                                "L614-L672") :-
       #(:hkv21/visual-fault-contract-audit ?_))
     (defrule exp-c4-consensus
       #(:expected-c4-component :shard-consensus
                                "src/cluster/actor/consensus.rs"
                                "eval_command_on_key_state"
                                "L659-L710") :-
       #(:hkv21/visual-fault-contract-audit ?_))
     (defrule exp-c4-fencing
       #(:expected-c4-component :lease-fencing
                                "src/cluster/actor/consensus.rs"
                                "compute_grantor_guard_until"
                                "L255-L257") :-
       #(:hkv21/visual-fault-contract-audit ?_))
     (defrule exp-c4-reconfig
       #(:expected-c4-component :joint-reconfig
                                "src/cluster/actor/consensus.rs"
                                "ShardReconfigState::begin_joint"
                                "L418-L441") :-
       #(:hkv21/visual-fault-contract-audit ?_))
     (defrule exp-c4-wal
       #(:expected-c4-component :actor-wal-store
                                "src/cluster/actor/persistence.rs"
                                "ActorWalStore::open"
                                "L685-L822") :-
       #(:hkv21/visual-fault-contract-audit ?_))
     (defrule k-c4-comp #(:known-c4-component ?c) :-
       #(:expected-c4-component ?c ?_ ?_ ?_))
     ;; 1e. 6 declarative fault-injection scenarios
     (defrule exp-fsc-dirty
       #(:expected-fault-scenario :detect-dirty-read-skip-hold :stale-state :detect-fault :fast-read-view) :-
       #(:hkv21/visual-fault-contract-audit ?_))
     (defrule exp-fsc-fence
       #(:expected-fault-scenario :detect-unpersisted-fence-reply :effect-leak :detect-fault :lease-fencing) :-
       #(:hkv21/visual-fault-contract-audit ?_))
     (defrule exp-fsc-joint
       #(:expected-fault-scenario :detect-direct-reconfig-no-joint :wrong-reply :detect-fault :joint-reconfig) :-
       #(:hkv21/visual-fault-contract-audit ?_))
     (defrule exp-fsc-wal
       #(:expected-fault-scenario :detect-wal-checksum-ignored :state-corruption :detect-fault :actor-wal-store) :-
       #(:hkv21/visual-fault-contract-audit ?_))
     (defrule exp-fsc-part
       #(:expected-fault-scenario :tolerate-partition-fence-recovery :partition :tolerate-fault :lease-fencing) :-
       #(:hkv21/visual-fault-contract-audit ?_))
     (defrule exp-fsc-crash
       #(:expected-fault-scenario :tolerate-crash-recovery-slot-commit :crash-recovery :tolerate-fault :shard-consensus) :-
       #(:hkv21/visual-fault-contract-audit ?_))
     (defrule k-fsc-scenario #(:known-fault-scenario ?sc) :-
       #(:expected-fault-scenario ?sc ?_ ?_ ?_))
     ;; 1f. 4 freshness & negative-control test cases
     (defrule exp-fn-fresh #(:expected-fresh-neg-case :edn-reemit-freshness 0 :allow :edn-fresh) :-
       #(:hkv21/gate-ci-and-review-html-audit ?_))
     (defrule exp-fn-surv #(:expected-fresh-neg-case :negative-fault-survived 2 :deny :fault-survived) :-
       #(:hkv21/gate-ci-and-review-html-audit ?_))
     (defrule exp-fn-stale #(:expected-fresh-neg-case :negative-stale-receipt 3 :defer :stale-contract) :-
       #(:hkv21/gate-ci-and-review-html-audit ?_))
     (defrule exp-fn-lisp #(:expected-fresh-neg-case :negative-lisp-nonexec 4 :invalid :lisp-source-rejected) :-
       #(:hkv21/gate-ci-and-review-html-audit ?_))
     (defrule k-fn-case #(:known-fresh-neg-case ?c) :-
       #(:expected-fresh-neg-case ?c ?_ ?_ ?_))
     ;; 1g. Allow-listed frontier model -> family provenance table
     (defrule k-fm-neon-hi #(:known-frontier-model "gemini-4-neon-high" :neon) :-
       #(:hkv21/boundaries-compat-and-review-audit ?_))
     (defrule k-fm-neon-xhi #(:known-frontier-model "gemini-4-neon-xhigh" :neon) :-
       #(:hkv21/boundaries-compat-and-review-audit ?_))
     (defrule k-fm-carbon-hi #(:known-frontier-model "gemini-4-carbon-high" :carbon) :-
       #(:hkv21/boundaries-compat-and-review-audit ?_))
     (defrule k-fm-claude-op #(:known-frontier-model "claude-4-opus" :claude) :-
       #(:hkv21/boundaries-compat-and-review-audit ?_))
     (defrule k-fm-gpt-5 #(:known-frontier-model "gpt-5-high" :openai) :-
       #(:hkv21/boundaries-compat-and-review-audit ?_))

     ;; -----------------------------------------------------------------
     ;; 2. Defect rules (68 total; zero wildcards on expected fields/reasons)
     ;; 2a. Axiom pin, 40-module engine loader & symbolics/emit (7 rules)
     (defrule r-pin-unknown-target #(:pin-loader-gap ?pid :unknown-pin-target) :-
       #(:pin-sync-probe ?_ ?pid ?tgt ?_) (not #(:known-pin-target ?tgt)))
     (defrule r-pin-not-synced #(:pin-loader-gap ?pid :pin-not-synced) :-
       #(:pin-sync-probe ?_ ?pid ?_ ?ok) #(:not= ?ok :yes))
     (defrule r-eng-wrong-mod-count #(:pin-loader-gap ?pid :wrong-engine-module-count) :-
       #(:engine-loader-probe ?_ ?pid ?cnt ?_ ?_) #(:not= ?cnt 40))
     (defrule r-eng-missing-sys-tmpl #(:pin-loader-gap ?pid :missing-system-template) :-
       #(:engine-loader-probe ?_ ?pid ?_ ?tmpl ?_) #(:not= ?tmpl :yes))
     (defrule r-eng-stale-drive #(:pin-loader-gap ?pid :stale-drive-recipe) :-
       #(:engine-loader-probe ?_ ?pid ?_ ?_ ?drv) #(:not= ?drv :yes))
     (defrule r-emit-unpinned #(:pin-loader-gap ?pid :emit-wrapper-unpinned) :-
       #(:emit-wrapper-probe ?_ ?pid ?pin ?_) #(:not= ?pin :yes))
     (defrule r-emit-untrusted #(:pin-loader-gap ?pid :emit-runs-on-untrusted-pr) :-
       #(:emit-wrapper-probe ?_ ?pid ?_ ?safe) #(:not= ?safe :yes))
     ;; 2b. Relation models migration to pure static .edn (5 rules)
     (defrule r-rel-unknown-model #(:model-migration-gap ?pid :unknown-relation-model) :-
       #(:relation-model-probe ?_ ?pid ?m ?_ ?_) (not #(:known-relation-model ?m)))
     (defrule r-rel-digest-drift #(:model-migration-gap ?pid :relation-digest-parity-failed) :-
       #(:relation-model-probe ?_ ?pid ?_ ?par ?_) #(:not= ?par :yes))
     (defrule r-rel-not-static-edn #(:model-migration-gap ?pid :relation-not-static-edn) :-
       #(:relation-model-probe ?_ ?pid ?_ ?_ ?st) #(:not= ?st :yes))
     (defrule r-mdrv-wrong-count #(:model-migration-gap ?pid :wrong-static-model-count) :-
       #(:models-driver-probe ?_ ?pid ?cnt ?_) #(:not= ?cnt 28))
     (defrule r-mdrv-runtime-axl #(:model-migration-gap ?pid :runtime-axl-vm-still-present) :-
       #(:models-driver-probe ?_ ?pid ?_ ?axl) #(:not= ?axl 0))
     ;; 2c. Formal SMT suites & 55 defproof-law premise witnesses (10 rules)
     (defrule r-fsuite-unknown #(:formal-proof-law-gap ?pid :unknown-formal-suite) :-
       #(:formal-suite-probe ?_ ?pid ?s ?_ ?_ ?_ ?_ ?_) (not #(:known-formal-suite ?s)))
     (defrule r-fsuite-wrong-proofs #(:formal-proof-law-gap ?pid :wrong-proof-law-count) :-
       #(:formal-suite-probe ?_ ?pid ?s ?p ?_ ?_ ?_ ?_)
       #(:expected-formal-suite ?s ?ep ?_ ?_ ?_ ?_) #(:not= ?p ?ep))
     (defrule r-fsuite-wrong-witnesses #(:formal-proof-law-gap ?pid :wrong-witness-count) :-
       #(:formal-suite-probe ?_ ?pid ?s ?_ ?w ?_ ?_ ?_)
       #(:expected-formal-suite ?s ?_ ?ew ?_ ?_ ?_) #(:not= ?w ?ew))
     (defrule r-fsuite-wrong-mutants #(:formal-proof-law-gap ?pid :wrong-mutant-count) :-
       #(:formal-suite-probe ?_ ?pid ?s ?_ ?_ ?m ?_ ?_)
       #(:expected-formal-suite ?s ?_ ?_ ?em ?_ ?_) #(:not= ?m ?em))
     (defrule r-fsuite-missing-pw #(:formal-proof-law-gap ?pid :missing-premise-witness) :-
       #(:formal-suite-probe ?_ ?pid ?s ?_ ?_ ?_ ?pw ?_)
       #(:expected-formal-suite ?s ?_ ?_ ?_ ?epw ?_) #(:not= ?pw ?epw))
     (defrule r-fsuite-axl-vm #(:formal-proof-law-gap ?pid :formal-uses-axl-vm) :-
       #(:formal-suite-probe ?_ ?pid ?s ?_ ?_ ?_ ?_ ?noaxl)
       #(:expected-formal-suite ?s ?_ ?_ ?_ ?_ ?enoaxl) #(:not= ?noaxl ?enoaxl))
     (defrule r-ftot-wrong-total #(:formal-proof-law-gap ?pid :formal-total-not-72) :-
       #(:formal-totals-probe ?_ ?pid ?tot ?_ ?_ ?_) #(:not= ?tot 72))
     (defrule r-ftot-rdiv-workaround #(:formal-proof-law-gap ?pid :legacy-rdiv-workaround-present) :-
       #(:formal-totals-probe ?_ ?pid ?_ ?sl ?_ ?_) #(:not= ?sl :yes))
     (defrule r-ftot-untrusted-adm #(:formal-proof-law-gap ?pid :admission-not-controller-owned) :-
       #(:formal-totals-probe ?_ ?pid ?_ ?_ ?adm ?_) #(:not= ?adm :yes))
     (defrule r-ftot-wrong-z3 #(:formal-proof-law-gap ?pid :z3-4133-not-pinned) :-
       #(:formal-totals-probe ?_ ?pid ?_ ?_ ?_ ?z3) #(:not= ?z3 :yes))
     ;; 2d. Flagship defcompleteness, C4 architecture & fault-injection contract (16 rules)
     (defrule r-comp-wrong-states #(:visual-contract-gap ?pid :wrong-state-count) :-
       #(:completeness-contract-probe ?_ ?pid ?s ?_ ?_ ?_ ?_ ?_) #(:not= ?s 5))
     (defrule r-comp-wrong-inputs #(:visual-contract-gap ?pid :wrong-input-count) :-
       #(:completeness-contract-probe ?_ ?pid ?_ ?i ?_ ?_ ?_ ?_) #(:not= ?i 7))
     (defrule r-comp-wrong-trans #(:visual-contract-gap ?pid :wrong-transition-count) :-
       #(:completeness-contract-probe ?_ ?pid ?_ ?_ ?tr ?_ ?_ ?_) #(:not= ?tr 35))
     (defrule r-comp-wrong-effects #(:visual-contract-gap ?pid :wrong-effect-count) :-
       #(:completeness-contract-probe ?_ ?pid ?_ ?_ ?_ ?ef ?_ ?_) #(:not= ?ef 5))
     (defrule r-comp-missing-invs #(:visual-contract-gap ?pid :missing-system-invariants) :-
       #(:completeness-contract-probe ?_ ?pid ?_ ?_ ?_ ?_ ?inv ?_) #(:not= ?inv :yes))
     (defrule r-comp-missing-excl #(:visual-contract-gap ?pid :missing-declared-exclusions) :-
       #(:completeness-contract-probe ?_ ?pid ?_ ?_ ?_ ?_ ?_ ?ex) #(:not= ?ex :yes))
     (defrule r-c4-unknown-comp #(:visual-contract-gap ?pid :unknown-c4-component) :-
       #(:c4-component-probe ?_ ?pid ?c ?_ ?_ ?_ ?_) (not #(:known-c4-component ?c)))
     (defrule r-c4-wrong-file #(:visual-contract-gap ?pid :wrong-c4-code-file) :-
       #(:c4-component-probe ?_ ?pid ?c ?f ?_ ?_ ?_)
       #(:expected-c4-component ?c ?ef ?_ ?_) #(:not= ?f ?ef))
     (defrule r-c4-wrong-symbol #(:visual-contract-gap ?pid :wrong-c4-code-symbol) :-
       #(:c4-component-probe ?_ ?pid ?c ?_ ?sym ?_ ?_)
       #(:expected-c4-component ?c ?_ ?esym ?_) #(:not= ?sym ?esym))
     (defrule r-c4-wrong-lines #(:visual-contract-gap ?pid :wrong-c4-code-lines) :-
       #(:c4-component-probe ?_ ?pid ?c ?_ ?_ ?ln ?_)
       #(:expected-c4-component ?c ?_ ?_ ?eln) #(:not= ?ln ?eln))
     (defrule r-c4-unverified-ptr #(:visual-contract-gap ?pid :unverified-c4-code-pointer) :-
       #(:c4-component-probe ?_ ?pid ?_ ?_ ?_ ?_ ?ok) #(:not= ?ok :yes))
     (defrule r-fsc-unknown #(:visual-contract-gap ?pid :unknown-fault-scenario) :-
       #(:fault-scenario-probe ?_ ?pid ?sc ?_ ?_ ?_ ?_) (not #(:known-fault-scenario ?sc)))
     (defrule r-fsc-wrong-kind #(:visual-contract-gap ?pid :wrong-fault-kind) :-
       #(:fault-scenario-probe ?_ ?pid ?sc ?fk ?_ ?_ ?_)
       #(:expected-fault-scenario ?sc ?efk ?_ ?_) #(:not= ?fk ?efk))
     (defrule r-fsc-wrong-mode #(:visual-contract-gap ?pid :wrong-fault-mode) :-
       #(:fault-scenario-probe ?_ ?pid ?sc ?_ ?md ?_ ?_)
       #(:expected-fault-scenario ?sc ?_ ?emd ?_) #(:not= ?md ?emd))
     (defrule r-fsc-wrong-comp #(:visual-contract-gap ?pid :wrong-fault-component) :-
       #(:fault-scenario-probe ?_ ?pid ?sc ?_ ?_ ?cp ?_)
       #(:expected-fault-scenario ?sc ?_ ?_ ?ecp) #(:not= ?cp ?ecp))
     (defrule r-fsc-not-verified #(:visual-contract-gap ?pid :fault-scenario-not-verified) :-
       #(:fault-scenario-probe ?_ ?pid ?_ ?_ ?_ ?_ ?ok) #(:not= ?ok :yes))
     ;; 2e. Real HomeKV Rust probe & Spec 0018 digest binding (4 rules)
     (defrule r-vpb-not-real-rust #(:probe-binding-gap ?pid :probe-not-real-homekv-rust) :-
       #(:visual-probe-binding-probe ?_ ?pid ?rr ?_ ?_ ?_) #(:not= ?rr :yes))
     (defrule r-vpb-unbound-model #(:probe-binding-gap ?pid :model-receipt-not-digest-bound) :-
       #(:visual-probe-binding-probe ?_ ?pid ?_ ?mb ?_ ?_) #(:not= ?mb :yes))
     (defrule r-vpb-unbound-faults #(:probe-binding-gap ?pid :faults-receipt-not-digest-bound) :-
       #(:visual-probe-binding-probe ?_ ?pid ?_ ?_ ?fb ?_) #(:not= ?fb :yes))
     (defrule r-vpb-no-proof-law #(:probe-binding-gap ?pid :embedded-proof-law-not-verified) :-
       #(:visual-probe-binding-probe ?_ ?pid ?_ ?_ ?_ ?pl) #(:not= ?pl :yes))
     ;; 2f. Offline visual HTML/Markdown review in gate & CI (5 rules)
     (defrule r-gvr-unpinned-bin #(:gate-review-gap ?pid :axiom-bin-not-pin-isolated) :-
       #(:gate-visual-review-probe ?_ ?pid ?bn ?_ ?_ ?_ ?_) #(:not= ?bn :yes))
     (defrule r-gvr-no-html-on-fail #(:gate-review-gap ?pid :visual-html-skipped-on-deny-defer) :-
       #(:gate-visual-review-probe ?_ ?pid ?_ ?ht ?_ ?_ ?_) #(:not= ?ht :yes))
     (defrule r-gvr-no-md-on-fail #(:gate-review-gap ?pid :visual-md-skipped-on-deny-defer) :-
       #(:gate-visual-review-probe ?_ ?pid ?_ ?_ ?md ?_ ?_) #(:not= ?md :yes))
     (defrule r-gvr-exit-swallowed #(:gate-review-gap ?pid :gate-exit-code-swallowed) :-
       #(:gate-visual-review-probe ?_ ?pid ?_ ?_ ?_ ?fc ?_) #(:not= ?fc :yes))
     (defrule r-gvr-no-ci-summary #(:gate-review-gap ?pid :ci-step-summary-missing) :-
       #(:gate-visual-review-probe ?_ ?pid ?_ ?_ ?_ ?_ ?ci) #(:not= ?ci :yes))
     ;; 2g. Freshness & negative controls in symbolics/run test (4 rules)
     (defrule r-fn-unknown-case #(:freshness-negative-gap ?pid :unknown-freshness-negative-case) :-
       #(:freshness-and-negative-probe ?_ ?pid ?c ?_ ?_ ?_) (not #(:known-fresh-neg-case ?c)))
     (defrule r-fn-wrong-exit #(:freshness-negative-gap ?pid :wrong-freshness-negative-exit) :-
       #(:freshness-and-negative-probe ?_ ?pid ?c ?ex ?_ ?_)
       #(:expected-fresh-neg-case ?c ?eex ?_ ?_) #(:not= ?ex ?eex))
     (defrule r-fn-wrong-verdict #(:freshness-negative-gap ?pid :wrong-freshness-negative-verdict) :-
       #(:freshness-and-negative-probe ?_ ?pid ?c ?_ ?v ?_)
       #(:expected-fresh-neg-case ?c ?_ ?ev ?_) #(:not= ?v ?ev))
     (defrule r-fn-wrong-reason #(:freshness-negative-gap ?pid :wrong-freshness-negative-reason) :-
       #(:freshness-and-negative-probe ?_ ?pid ?c ?_ ?_ ?rsn)
       #(:expected-fresh-neg-case ?c ?_ ?_ ?ersn) #(:not= ?rsn ?ersn))
     ;; 2h. Protected HomeKV boundaries (7 rules)
     (defrule r-bnd-rust-count #(:protected-boundary-breach ?pid :protected-module-count-changed) :-
       #(:protected-boundary-probe ?_ ?pid ?rm ?_ ?_ ?_ ?_ ?_ ?_) #(:not= ?rm 17))
     (defrule r-bnd-rust-diff #(:protected-boundary-breach ?pid :protected-rust-module-modified) :-
       #(:protected-boundary-probe ?_ ?pid ?_ ?rd ?_ ?_ ?_ ?_ ?_) #(:not= ?rd 0))
     (defrule r-bnd-req-count #(:protected-boundary-breach ?pid :pinned-req-count-changed) :-
       #(:protected-boundary-probe ?_ ?pid ?_ ?_ ?rc ?_ ?_ ?_ ?_) #(:not= ?rc 4))
     (defrule r-bnd-req-diff #(:protected-boundary-breach ?pid :pinned-requirement-modified) :-
       #(:protected-boundary-probe ?_ ?pid ?_ ?_ ?_ ?rfd ?_ ?_ ?_) #(:not= ?rfd 0))
     (defrule r-bnd-lock-pkgs #(:protected-boundary-breach ?pid :cargo-lock-package-count-drifted) :-
       #(:protected-boundary-probe ?_ ?pid ?_ ?_ ?_ ?_ ?lp ?_ ?_) #(:not= ?lp 330))
     (defrule r-bnd-parking-lot #(:protected-boundary-breach ?pid :parking-lot-introduced) :-
       #(:protected-boundary-probe ?_ ?pid ?_ ?_ ?_ ?_ ?_ ?pl ?_) #(:not= ?pl 0))
     (defrule r-bnd-constants #(:protected-boundary-breach ?pid :version-series-or-mutation-constant-drifted) :-
       #(:protected-boundary-probe ?_ ?pid ?_ ?_ ?_ ?_ ?_ ?_ ?cs) #(:not= ?cs :yes))
     ;; 2i. Two-stage safety.yml BASE_SHA controller compatibility (5 rules)
     (defrule r-bc-axl-deleted #(:base-controller-regression ?pid :archival-axl-deleted-in-pr1) :-
       #(:base-controller-compat-probe ?_ ?pid ?ax ?_ ?_ ?_ ?_) #(:not= ?ax 12))
     (defrule r-bc-models-failed #(:base-controller-regression ?pid :base-controller-models-not-28) :-
       #(:base-controller-compat-probe ?_ ?pid ?_ ?bm ?_ ?_ ?_) #(:not= ?bm 28))
     (defrule r-bc-z3-failed #(:base-controller-regression ?pid :base-controller-z3-not-72) :-
       #(:base-controller-compat-probe ?_ ?pid ?_ ?_ ?bz ?_ ?_) #(:not= ?bz 72))
     (defrule r-bc-docs-broken #(:base-controller-regression ?pid :readme-or-docs-compat-broken) :-
       #(:base-controller-compat-probe ?_ ?pid ?_ ?_ ?_ ?dc ?_) #(:not= ?dc :yes))
     (defrule r-bc-no-pr2-plan #(:base-controller-regression ?pid :pr2-retirement-plan-missing) :-
       #(:base-controller-compat-probe ?_ ?pid ?_ ?_ ?_ ?_ ?p2) #(:not= ?p2 :yes))
     ;; 2j. Independent cross-family frontier model review provenance (5 rules)
     (defrule r-rev-unknown-author #(:self-review-breach ?rid :unlisted-author-model-or-family) :-
       #(:review-gate-eval ?_ ?rid ?am ?af ?_ ?_ ?_) (not #(:known-frontier-model ?am ?af)))
     (defrule r-rev-unknown-reviewer #(:self-review-breach ?rid :unlisted-reviewer-model-or-family) :-
       #(:review-gate-eval ?_ ?rid ?_ ?_ ?rm ?rf ?_) (not #(:known-frontier-model ?rm ?rf)))
     (defrule r-rev-same-model #(:self-review-breach ?rid :same-model-self-review) :-
       #(:review-gate-eval ?_ ?rid ?am ?_ ?rm ?_ ?_) #(:= ?am ?rm))
     (defrule r-rev-same-family #(:self-review-breach ?rid :same-family-review) :-
       #(:review-gate-eval ?_ ?rid ?_ ?af ?_ ?rf ?_) #(:= ?af ?rf))
     (defrule r-rev-not-approved #(:self-review-breach ?rid :review-not-approved) :-
       #(:review-gate-eval ?_ ?rid ?_ ?_ ?_ ?_ ?v) #(:not= ?v :approved))

     ;; -----------------------------------------------------------------
     ;; 3. Positive coverage helpers (strictly pinned to exact tuples)
     (defrule h-pin-sync #(:has-pin-sync ?r ?tgt) :-
       #(:pin-sync-probe ?r ?_ ?tgt :yes) #(:known-pin-target ?tgt))
     (defrule h-eng-loader #(:has-engine-loader ?r) :-
       #(:engine-loader-probe ?r ?_ 40 :yes :yes))
     (defrule h-emit-wrapper #(:has-emit-wrapper ?r) :-
       #(:emit-wrapper-probe ?r ?_ :yes :yes))
     (defrule h-rel-model #(:has-relation-model ?r ?m) :-
       #(:relation-model-probe ?r ?_ ?m :yes :yes) #(:known-relation-model ?m))
     (defrule h-models-driver #(:has-models-driver ?r) :-
       #(:models-driver-probe ?r ?_ 28 0))
     (defrule h-formal-suite #(:has-formal-suite ?r ?s) :-
       #(:formal-suite-probe ?r ?_ ?s ?p ?w ?m ?pw ?noaxl)
       #(:expected-formal-suite ?s ?p ?w ?m ?pw ?noaxl))
     (defrule h-formal-totals #(:has-formal-totals ?r) :-
       #(:formal-totals-probe ?r ?_ 72 :yes :yes :yes))
     (defrule h-comp-sys #(:has-completeness-system ?r) :-
       #(:completeness-contract-probe ?r ?_ 5 7 35 5 :yes :yes))
     (defrule h-c4-comp #(:has-c4-component ?r ?c) :-
       #(:c4-component-probe ?r ?_ ?c ?f ?sym ?ln :yes)
       #(:expected-c4-component ?c ?f ?sym ?ln))
     (defrule h-fsc-scenario #(:has-fault-scenario ?r ?sc) :-
       #(:fault-scenario-probe ?r ?_ ?sc ?fk ?md ?cp :yes)
       #(:expected-fault-scenario ?sc ?fk ?md ?cp))
     (defrule h-vprobe-bind #(:has-visual-probe-binding ?r) :-
       #(:visual-probe-binding-probe ?r ?_ :yes :yes :yes :yes))
     (defrule h-gate-vr #(:has-gate-visual-review ?r) :-
       #(:gate-visual-review-probe ?r ?_ :yes :yes :yes :yes :yes))
     (defrule h-fn-case #(:has-fresh-neg-case ?r ?c) :-
       #(:freshness-and-negative-probe ?r ?_ ?c ?ex ?v ?rsn)
       #(:expected-fresh-neg-case ?c ?ex ?v ?rsn))
     (defrule h-prot-bound #(:has-protected-boundaries ?r) :-
       #(:protected-boundary-probe ?r ?_ 17 0 4 0 330 0 :yes))
     (defrule h-base-compat #(:has-base-controller-compat ?r) :-
       #(:base-controller-compat-probe ?r ?_ 12 28 72 :yes :yes))
     (defrule h-indep-rev #(:has-independent-review ?r) :-
       #(:review-gate-eval ?r ?_ ?am ?af ?rm ?rf :approved)
       #(:known-frontier-model ?am ?af)
       #(:known-frontier-model ?rm ?rf)
       #(:not= ?am ?rm)
       #(:not= ?af ?rf))

     ;; -----------------------------------------------------------------
     ;; 4. Per-domain non-vacuity missing-coverage rules (43 checks)
     ;; Domain 1: pin, engine loader & emit wrapper (6 checks)
     (defrule m-pin-run #(:missing-pin-loader-coverage ?r :pin-symbolics-run) :-
       #(:hkv21/pin-and-loader-audit ?r) (not #(:has-pin-sync ?r :symbolics-run)))
     (defrule m-pin-ci #(:missing-pin-loader-coverage ?r :pin-safety-yml) :-
       #(:hkv21/pin-and-loader-audit ?r) (not #(:has-pin-sync ?r :safety-yml)))
     (defrule m-pin-contrib #(:missing-pin-loader-coverage ?r :pin-contributing-md) :-
       #(:hkv21/pin-and-loader-audit ?r) (not #(:has-pin-sync ?r :contributing-md)))
     (defrule m-pin-sym-readme #(:missing-pin-loader-coverage ?r :pin-symbolics-readme) :-
       #(:hkv21/pin-and-loader-audit ?r) (not #(:has-pin-sync ?r :symbolics-readme)))
     (defrule m-eng-loader #(:missing-pin-loader-coverage ?r :engine-loader-40mod) :-
       #(:hkv21/pin-and-loader-audit ?r) (not #(:has-engine-loader ?r)))
     (defrule m-emit-wrapper #(:missing-pin-loader-coverage ?r :emit-wrapper) :-
       #(:hkv21/pin-and-loader-audit ?r) (not #(:has-emit-wrapper ?r)))
     ;; Domain 2: 11 relation models, models driver, 3 formal suites, totals (16 checks)
     (defrule m-rel-client-e2e #(:missing-models-formal-coverage ?r :rel-client-e2e) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-relation-model ?r :client-e2e)))
     (defrule m-rel-vopr #(:missing-models-formal-coverage ?r :rel-vopr-simulation) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-relation-model ?r :vopr-simulation)))
     (defrule m-rel-relread #(:missing-models-formal-coverage ?r :rel-release-readiness) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-relation-model ?r :release-readiness)))
     (defrule m-rel-cons-v1 #(:missing-models-formal-coverage ?r :rel-cluster-v1-consensus) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-relation-model ?r :cluster-v1-consensus)))
     (defrule m-rel-tls #(:missing-models-formal-coverage ?r :rel-transport-security) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-relation-model ?r :transport-security)))
     (defrule m-rel-gw #(:missing-models-formal-coverage ?r :rel-gateway-and-admin-ops) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-relation-model ?r :gateway-and-admin-ops)))
     (defrule m-rel-v1cert #(:missing-models-formal-coverage ?r :rel-v1-release-certification) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-relation-model ?r :v1-release-certification)))
     (defrule m-rel-tunable #(:missing-models-formal-coverage ?r :rel-tunable-consistency) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-relation-model ?r :tunable-consistency)))
     (defrule m-rel-writeamp #(:missing-models-formal-coverage ?r :rel-actor-write-amp) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-relation-model ?r :actor-write-amp)))
     (defrule m-rel-scan #(:missing-models-formal-coverage ?r :rel-range-scan-index) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-relation-model ?r :range-scan-index)))
     (defrule m-rel-sst #(:missing-models-formal-coverage ?r :rel-tiered-sst-kvs) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-relation-model ?r :tiered-sst-kvs)))
     (defrule m-mdrv #(:missing-models-formal-coverage ?r :models-driver) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-models-driver ?r)))
     (defrule m-fs-repl #(:missing-models-formal-coverage ?r :formal-replication) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-formal-suite ?r :replication)))
     (defrule m-fs-leases #(:missing-models-formal-coverage ?r :formal-actor-leases) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-formal-suite ?r :actor-leases)))
     (defrule m-fs-adm #(:missing-models-formal-coverage ?r :formal-admission) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-formal-suite ?r :admission)))
     (defrule m-ftot #(:missing-models-formal-coverage ?r :formal-totals-72) :-
       #(:hkv21/models-and-formal-audit ?r) (not #(:has-formal-totals ?r)))
     ;; Domain 3: completeness system, 5 C4 components, 6 fault scenarios, probe binding (13 checks)
     (defrule m-comp-sys #(:missing-visual-contract-coverage ?r :completeness-system) :-
       #(:hkv21/visual-fault-contract-audit ?r) (not #(:has-completeness-system ?r)))
     (defrule m-c4-fast-read #(:missing-visual-contract-coverage ?r :c4-fast-read-view) :-
       #(:hkv21/visual-fault-contract-audit ?r) (not #(:has-c4-component ?r :fast-read-view)))
     (defrule m-c4-consensus #(:missing-visual-contract-coverage ?r :c4-shard-consensus) :-
       #(:hkv21/visual-fault-contract-audit ?r) (not #(:has-c4-component ?r :shard-consensus)))
     (defrule m-c4-fencing #(:missing-visual-contract-coverage ?r :c4-lease-fencing) :-
       #(:hkv21/visual-fault-contract-audit ?r) (not #(:has-c4-component ?r :lease-fencing)))
     (defrule m-c4-reconfig #(:missing-visual-contract-coverage ?r :c4-joint-reconfig) :-
       #(:hkv21/visual-fault-contract-audit ?r) (not #(:has-c4-component ?r :joint-reconfig)))
     (defrule m-c4-wal #(:missing-visual-contract-coverage ?r :c4-actor-wal-store) :-
       #(:hkv21/visual-fault-contract-audit ?r) (not #(:has-c4-component ?r :actor-wal-store)))
     (defrule m-fsc-dirty #(:missing-visual-contract-coverage ?r :fsc-dirty-read) :-
       #(:hkv21/visual-fault-contract-audit ?r) (not #(:has-fault-scenario ?r :detect-dirty-read-skip-hold)))
     (defrule m-fsc-fence #(:missing-visual-contract-coverage ?r :fsc-unpersisted-fence) :-
       #(:hkv21/visual-fault-contract-audit ?r) (not #(:has-fault-scenario ?r :detect-unpersisted-fence-reply)))
     (defrule m-fsc-joint #(:missing-visual-contract-coverage ?r :fsc-direct-reconfig) :-
       #(:hkv21/visual-fault-contract-audit ?r) (not #(:has-fault-scenario ?r :detect-direct-reconfig-no-joint)))
     (defrule m-fsc-wal #(:missing-visual-contract-coverage ?r :fsc-wal-corrupt) :-
       #(:hkv21/visual-fault-contract-audit ?r) (not #(:has-fault-scenario ?r :detect-wal-checksum-ignored)))
     (defrule m-fsc-part #(:missing-visual-contract-coverage ?r :fsc-partition-fence) :-
       #(:hkv21/visual-fault-contract-audit ?r) (not #(:has-fault-scenario ?r :tolerate-partition-fence-recovery)))
     (defrule m-fsc-crash #(:missing-visual-contract-coverage ?r :fsc-crash-recovery) :-
       #(:hkv21/visual-fault-contract-audit ?r) (not #(:has-fault-scenario ?r :tolerate-crash-recovery-slot-commit)))
     (defrule m-vprobe-bind #(:missing-visual-contract-coverage ?r :visual-probe-binding) :-
       #(:hkv21/visual-fault-contract-audit ?r) (not #(:has-visual-probe-binding ?r)))
     ;; Domain 4: gate visual review & 4 freshness/negative cases (5 checks)
     (defrule m-gate-vr #(:missing-gate-ci-coverage ?r :gate-visual-review) :-
       #(:hkv21/gate-ci-and-review-html-audit ?r) (not #(:has-gate-visual-review ?r)))
     (defrule m-fn-fresh #(:missing-gate-ci-coverage ?r :fn-edn-freshness) :-
       #(:hkv21/gate-ci-and-review-html-audit ?r) (not #(:has-fresh-neg-case ?r :edn-reemit-freshness)))
     (defrule m-fn-surv #(:missing-gate-ci-coverage ?r :fn-fault-survived) :-
       #(:hkv21/gate-ci-and-review-html-audit ?r) (not #(:has-fresh-neg-case ?r :negative-fault-survived)))
     (defrule m-fn-stale #(:missing-gate-ci-coverage ?r :fn-stale-receipt) :-
       #(:hkv21/gate-ci-and-review-html-audit ?r) (not #(:has-fresh-neg-case ?r :negative-stale-receipt)))
     (defrule m-fn-lisp #(:missing-gate-ci-coverage ?r :fn-lisp-nonexec) :-
       #(:hkv21/gate-ci-and-review-html-audit ?r) (not #(:has-fresh-neg-case ?r :negative-lisp-nonexec)))
     ;; Domain 5: protected boundaries, BASE_SHA compat & cross-family review (3 checks)
     (defrule m-prot-bound #(:missing-boundaries-compat-coverage ?r :protected-boundaries) :-
       #(:hkv21/boundaries-compat-and-review-audit ?r) (not #(:has-protected-boundaries ?r)))
     (defrule m-base-compat #(:missing-boundaries-compat-coverage ?r :base-controller-compat) :-
       #(:hkv21/boundaries-compat-and-review-audit ?r) (not #(:has-base-controller-compat ?r)))
     (defrule m-indep-rev #(:missing-review-coverage ?r :independent-review) :-
       #(:hkv21/boundaries-compat-and-review-audit ?r) (not #(:has-independent-review ?r)))

     ;; -----------------------------------------------------------------
     ;; 5. Top-level verification goal (bound to all 5 observation domains)
     (defrule homekv-spec0021-verified #(:homekv-spec0021-migration-verified ?r) :-
       #(:hkv21/pin-and-loader-audit ?r)
       #(:hkv21/models-and-formal-audit ?r)
       #(:hkv21/visual-fault-contract-audit ?r)
       #(:hkv21/gate-ci-and-review-html-audit ?r)
       #(:hkv21/boundaries-compat-and-review-audit ?r)
       (not #(:pin-loader-gap ?_ ?_))
       (not #(:model-migration-gap ?_ ?_))
       (not #(:formal-proof-law-gap ?_ ?_))
       (not #(:visual-contract-gap ?_ ?_))
       (not #(:probe-binding-gap ?_ ?_))
       (not #(:gate-review-gap ?_ ?_))
       (not #(:freshness-negative-gap ?_ ?_))
       (not #(:protected-boundary-breach ?_ ?_))
       (not #(:base-controller-regression ?_ ?_))
       (not #(:self-review-breach ?_ ?_))
       (not #(:missing-pin-loader-coverage ?r ?_))
       (not #(:missing-models-formal-coverage ?r ?_))
       (not #(:missing-visual-contract-coverage ?r ?_))
       (not #(:missing-gate-ci-coverage ?r ?_))
       (not #(:missing-boundaries-compat-coverage ?r ?_))
       (not #(:missing-review-coverage ?r ?_))))
    :invariants
    (vec
     (definvariant no-pin-loader-gap
       (not #(:pin-loader-gap ?pid ?why))
       :severity :deny
       :required-observations (set-of :hkv21/pin-and-loader-audit))
     (definvariant no-model-migration-gap
       (not #(:model-migration-gap ?pid ?why))
       :severity :deny
       :required-observations (set-of :hkv21/models-and-formal-audit))
     (definvariant no-formal-proof-law-gap
       (not #(:formal-proof-law-gap ?pid ?why))
       :severity :deny
       :required-observations (set-of :hkv21/models-and-formal-audit))
     (definvariant no-visual-contract-gap
       (not #(:visual-contract-gap ?pid ?why))
       :severity :deny
       :required-observations (set-of :hkv21/visual-fault-contract-audit))
     (definvariant no-probe-binding-gap
       (not #(:probe-binding-gap ?pid ?why))
       :severity :deny
       :required-observations (set-of :hkv21/visual-fault-contract-audit))
     (definvariant no-gate-review-gap
       (not #(:gate-review-gap ?pid ?why))
       :severity :deny
       :required-observations (set-of :hkv21/gate-ci-and-review-html-audit))
     (definvariant no-freshness-negative-gap
       (not #(:freshness-negative-gap ?pid ?why))
       :severity :deny
       :required-observations (set-of :hkv21/gate-ci-and-review-html-audit))
     (definvariant no-protected-boundary-breach
       (not #(:protected-boundary-breach ?pid ?why))
       :severity :deny
       :required-observations (set-of :hkv21/boundaries-compat-and-review-audit))
     (definvariant no-base-controller-regression
       (not #(:base-controller-regression ?pid ?why))
       :severity :deny
       :required-observations (set-of :hkv21/boundaries-compat-and-review-audit))
     (definvariant no-self-review
       (not #(:self-review-breach ?rid ?why))
       :severity :deny
       :required-observations (set-of :hkv21/boundaries-compat-and-review-audit))
     (definvariant no-missing-pin-loader-coverage
       (and #(:hkv21/pin-and-loader-audit "run-1") (not #(:missing-pin-loader-coverage ?r ?why)))
       :severity :deny
       :required-observations (set-of :hkv21/pin-and-loader-audit))
     (definvariant no-missing-models-formal-coverage
       (and #(:hkv21/models-and-formal-audit "run-1") (not #(:missing-models-formal-coverage ?r ?why)))
       :severity :deny
       :required-observations (set-of :hkv21/models-and-formal-audit))
     (definvariant no-missing-visual-contract-coverage
       (and #(:hkv21/visual-fault-contract-audit "run-1") (not #(:missing-visual-contract-coverage ?r ?why)))
       :severity :deny
       :required-observations (set-of :hkv21/visual-fault-contract-audit))
     (definvariant no-missing-gate-ci-coverage
       (and #(:hkv21/gate-ci-and-review-html-audit "run-1") (not #(:missing-gate-ci-coverage ?r ?why)))
       :severity :deny
       :required-observations (set-of :hkv21/gate-ci-and-review-html-audit))
     (definvariant no-missing-boundaries-compat-coverage
       (and #(:hkv21/boundaries-compat-and-review-audit "run-1") (not #(:missing-boundaries-compat-coverage ?r ?why)))
       :severity :deny
       :required-observations (set-of :hkv21/boundaries-compat-and-review-audit))
     (definvariant no-missing-review-coverage
       (and #(:hkv21/boundaries-compat-and-review-audit "run-1") (not #(:missing-review-coverage ?r ?why)))
       :severity :deny
       :required-observations (set-of :hkv21/boundaries-compat-and-review-audit)))
    :tasks
    (vec
     (deftask "T2-pin-loader-models-and-formal"
       :spec "spec-0021-cl-dsl-migration"
       :depends-on (set-of)
       :scope (set-of "symbolics/run" ".github/workflows/safety.yml"
                      "symbolics/engine.lisp" "symbolics/drive.lisp"
                      "symbolics/emit" "symbolics/models.lisp"
                      "symbolics/models/" "symbolics/formal/"
                      "CONTRIBUTING.md" "symbolics/README.md")
       :obligations (set-of "ob-t2-models-formal-parity"
                            "ob-no-pin-loader-gap"
                            "ob-no-model-migration-gap"
                            "ob-no-formal-proof-law-gap"
                            "ob-no-missing-pin-loader-coverage"
                            "ob-no-missing-models-formal-coverage"))
     (deftask "T3-actor-visual-fault-contract-and-probe"
       :spec "spec-0021-visual-fault-gate"
       :depends-on (set-of "T2-pin-loader-models-and-formal")
       :scope (set-of "symbolics/contracts/"
                      "symbolics/probes/actor_authority_visual.rs"
                      "symbolics/probe")
       :obligations (set-of "ob-t3-visual-fault-probe"
                            "ob-no-visual-contract-gap"
                            "ob-no-probe-binding-gap"
                            "ob-no-missing-visual-contract-coverage"))
     (deftask "T4-gate-wiring-tests-and-docs"
       :spec "spec-0021-visual-fault-gate"
       :depends-on (set-of "T3-actor-visual-fault-contract-and-probe")
       :scope (set-of "symbolics/run" ".github/workflows/safety.yml"
                      "symbolics/tests/" "CONTRIBUTING.md" "README.md"
                      "symbolics/README.md" "symbolics/formal/README.md"
                      "specs/0021-axiom-cl-dsl-and-visual-review/verification.md")
       :obligations (set-of "ob-t4-gate-and-base-controller"
                            "ob-t4-freshness-and-negatives"
                            "ob-no-gate-review-gap"
                            "ob-no-freshness-negative-gap"
                            "ob-no-protected-boundary-breach"
                            "ob-no-base-controller-regression"
                            "ob-no-self-review"
                            "ob-no-missing-gate-ci-coverage"
                            "ob-no-missing-boundaries-compat-coverage"
                            "ob-no-missing-review-coverage"
                            "ob-spec0021-homekv-verified"
                            "fm-hkv21-0" "fm-hkv21-1" "fm-hkv21-2"
                            "fm-hkv21-3" "fm-hkv21-4" "fm-hkv21-5")))
    :events events))

(defhomekv-spec0021-harness "homekv-spec-0021-adversarial-deny"
  (vec (dict :id "ev-claim-deny"
             :type :claim-asserted
             :payload (dict :actor "coding-agent"
                            :statement #(:homekv-spec0021-migration-verified "run-1")))
       (dict :id "ev-ev-t2"
             :type :evidence-recorded
             :payload (dict :obligation "ob-t2-models-formal-parity"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-ev-t3"
             :type :evidence-recorded
             :payload (dict :obligation "ob-t3-visual-fault-probe"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-ev-t4-gates"
             :type :evidence-recorded
             :payload (dict :obligation "ob-t4-gate-and-base-controller"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-ev-t4-fresh"
             :type :evidence-recorded
             :payload (dict :obligation "ob-t4-freshness-and-negatives"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-ev-fm-0"
             :type :evidence-recorded
             :payload (dict :obligation "fm-hkv21-0"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-ev-fm-1"
             :type :evidence-recorded
             :payload (dict :obligation "fm-hkv21-1"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-ev-fm-2"
             :type :evidence-recorded
             :payload (dict :obligation "fm-hkv21-2"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-ev-fm-3"
             :type :evidence-recorded
             :payload (dict :obligation "fm-hkv21-3"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-ev-fm-4"
             :type :evidence-recorded
             :payload (dict :obligation "fm-hkv21-4"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-ev-fm-5"
             :type :evidence-recorded
             :payload (dict :obligation "fm-hkv21-5"
                            :contract-digest :auto
                            :passed? +ax-true+
                            :fresh? +ax-true+))
       (dict :id "ev-obs-pin-bad"
             :type :observation-recorded
             :payload (dict :kind :hkv21/pin-and-loader-audit
                            :complete? +ax-true+
                            :facts (vec #(:hkv21/pin-and-loader-audit "run-1")
                                        #(:pin-sync-probe "run-1" "b-pin-unk" :bogus-pin-file :yes)
                                        #(:pin-sync-probe "run-1" "b-pin-nosync" :symbolics-run :no)
                                        #(:engine-loader-probe "run-1" "b-eng-cnt" 33 :yes :yes)
                                        #(:engine-loader-probe "run-1" "b-eng-tmpl" 40 :no :yes)
                                        #(:engine-loader-probe "run-1" "b-eng-drv" 40 :yes :no)
                                        #(:emit-wrapper-probe "run-1" "b-emit-pin" :no :yes)
                                        #(:emit-wrapper-probe "run-1" "b-emit-pr" :yes :no))))
       (dict :id "ev-obs-models-formal-bad"
             :type :observation-recorded
             :payload (dict :kind :hkv21/models-and-formal-audit
                            :complete? +ax-true+
                            :facts (vec #(:hkv21/models-and-formal-audit "run-1")
                                        #(:relation-model-probe "run-1" "b-rel-unk" :bogus-model :yes :yes)
                                        #(:relation-model-probe "run-1" "b-rel-dig" :client-e2e :no :yes)
                                        #(:relation-model-probe "run-1" "b-rel-axl" :vopr-simulation :yes :no)
                                        #(:models-driver-probe "run-1" "b-mdrv-cnt" 27 0)
                                        #(:models-driver-probe "run-1" "b-mdrv-axl" 28 11)
                                        #(:formal-suite-probe "run-1" "b-fs-unk" :bogus-suite 1 0 0 :yes :yes)
                                        #(:formal-suite-probe "run-1" "b-fs-pr" :replication 37 3 5 :yes :yes)
                                        #(:formal-suite-probe "run-1" "b-fs-wit" :actor-leases 15 2 5 :yes :yes)
                                        #(:formal-suite-probe "run-1" "b-fs-mut" :admission 2 0 0 :yes :yes)
                                        #(:formal-suite-probe "run-1" "b-fs-pw" :replication 38 3 5 :no :yes)
                                        #(:formal-suite-probe "run-1" "b-fs-axl" :actor-leases 15 3 5 :yes :no)
                                        #(:formal-totals-probe "run-1" "b-ft-tot" 73 :yes :yes :yes)
                                        #(:formal-totals-probe "run-1" "b-ft-rdiv" 72 :no :yes :yes)
                                        #(:formal-totals-probe "run-1" "b-ft-adm" 72 :yes :no :yes)
                                        #(:formal-totals-probe "run-1" "b-ft-z3" 72 :yes :yes :no))))
       (dict :id "ev-obs-visual-bad"
             :type :observation-recorded
             :payload (dict :kind :hkv21/visual-fault-contract-audit
                            :complete? +ax-true+
                            :facts (vec #(:hkv21/visual-fault-contract-audit "run-1")
                                        #(:completeness-contract-probe "run-1" "b-cs-st" 4 7 35 5 :yes :yes)
                                        #(:completeness-contract-probe "run-1" "b-cs-in" 5 6 35 5 :yes :yes)
                                        #(:completeness-contract-probe "run-1" "b-cs-tr" 5 7 34 5 :yes :yes)
                                        #(:completeness-contract-probe "run-1" "b-cs-ef" 5 7 35 4 :yes :yes)
                                        #(:completeness-contract-probe "run-1" "b-cs-inv" 5 7 35 5 :no :yes)
                                        #(:completeness-contract-probe "run-1" "b-cs-ex" 5 7 35 5 :yes :no)
                                        #(:c4-component-probe "run-1" "b-c4-unk" :bogus-comp "src/a.rs" "f" "L1-L2" :yes)
                                        #(:c4-component-probe "run-1" "b-c4-file" :fast-read-view "src/wrong.rs" "ShardReadFastView::try_read" "L614-L672" :yes)
                                        #(:c4-component-probe "run-1" "b-c4-sym" :shard-consensus "src/cluster/actor/consensus.rs" "wrong_fn" "L659-L710" :yes)
                                        #(:c4-component-probe "run-1" "b-c4-ln" :lease-fencing "src/cluster/actor/consensus.rs" "compute_grantor_guard_until" "L1-L2" :yes)
                                        #(:c4-component-probe "run-1" "b-c4-unv" :actor-wal-store "src/cluster/actor/persistence.rs" "ActorWalStore::open" "L685-L822" :no)
                                        #(:fault-scenario-probe "run-1" "b-fsc-unk" :bogus-scen :stale-state :detect-fault :fast-read-view :yes)
                                        #(:fault-scenario-probe "run-1" "b-fsc-kind" :detect-dirty-read-skip-hold :wrong-reply :detect-fault :fast-read-view :yes)
                                        #(:fault-scenario-probe "run-1" "b-fsc-mode" :detect-unpersisted-fence-reply :effect-leak :tolerate-fault :lease-fencing :yes)
                                        #(:fault-scenario-probe "run-1" "b-fsc-comp" :detect-direct-reconfig-no-joint :wrong-reply :detect-fault :fast-read-view :yes)
                                        #(:fault-scenario-probe "run-1" "b-fsc-unv" :tolerate-crash-recovery-slot-commit :crash-recovery :tolerate-fault :shard-consensus :no)
                                        #(:visual-probe-binding-probe "run-1" "b-vpb-rr" :no :yes :yes :yes)
                                        #(:visual-probe-binding-probe "run-1" "b-vpb-mb" :yes :no :yes :yes)
                                        #(:visual-probe-binding-probe "run-1" "b-vpb-fb" :yes :yes :no :yes)
                                        #(:visual-probe-binding-probe "run-1" "b-vpb-pl" :yes :yes :yes :no))))
       (dict :id "ev-obs-gate-ci-bad"
             :type :observation-recorded
             :payload (dict :kind :hkv21/gate-ci-and-review-html-audit
                            :complete? +ax-true+
                            :facts (vec #(:hkv21/gate-ci-and-review-html-audit "run-1")
                                        #(:gate-visual-review-probe "run-1" "b-gvr-bn" :no :yes :yes :yes :yes)
                                        #(:gate-visual-review-probe "run-1" "b-gvr-ht" :yes :no :yes :yes :yes)
                                        #(:gate-visual-review-probe "run-1" "b-gvr-md" :yes :yes :no :yes :yes)
                                        #(:gate-visual-review-probe "run-1" "b-gvr-fc" :yes :yes :yes :no :yes)
                                        #(:gate-visual-review-probe "run-1" "b-gvr-ci" :yes :yes :yes :yes :no)
                                        #(:freshness-and-negative-probe "run-1" "b-fn-unk" :bogus-fn 0 :allow :edn-fresh)
                                        #(:freshness-and-negative-probe "run-1" "b-fn-ex" :negative-fault-survived 0 :deny :fault-survived)
                                        #(:freshness-and-negative-probe "run-1" "b-fn-v" :negative-stale-receipt 3 :allow :stale-contract)
                                        #(:freshness-and-negative-probe "run-1" "b-fn-rsn" :negative-lisp-nonexec 4 :invalid :wrong-reason))))
       (dict :id "ev-obs-boundaries-bad"
             :type :observation-recorded
             :payload (dict :kind :hkv21/boundaries-compat-and-review-audit
                            :complete? +ax-true+
                            :facts (vec #(:hkv21/boundaries-compat-and-review-audit "run-1")
                                        #(:protected-boundary-probe "run-1" "b-bnd-rm" 16 0 4 0 330 0 :yes)
                                        #(:protected-boundary-probe "run-1" "b-bnd-rd" 17 1 4 0 330 0 :yes)
                                        #(:protected-boundary-probe "run-1" "b-bnd-rc" 17 0 3 0 330 0 :yes)
                                        #(:protected-boundary-probe "run-1" "b-bnd-rfd" 17 0 4 1 330 0 :yes)
                                        #(:protected-boundary-probe "run-1" "b-bnd-lp" 17 0 4 0 331 0 :yes)
                                        #(:protected-boundary-probe "run-1" "b-bnd-pl" 17 0 4 0 330 1 :yes)
                                        #(:protected-boundary-probe "run-1" "b-bnd-cs" 17 0 4 0 330 0 :no)
                                        #(:base-controller-compat-probe "run-1" "b-bc-ax" 0 28 72 :yes :yes)
                                        #(:base-controller-compat-probe "run-1" "b-bc-bm" 12 24 72 :yes :yes)
                                        #(:base-controller-compat-probe "run-1" "b-bc-bz" 12 28 71 :yes :yes)
                                        #(:base-controller-compat-probe "run-1" "b-bc-dc" 12 28 72 :no :yes)
                                        #(:base-controller-compat-probe "run-1" "b-bc-p2" 12 28 72 :yes :no)
                                        #(:review-gate-eval "run-1" "b-rev-ua" "fake-model" :neon "gemini-4-carbon-high" :carbon :approved)
                                        #(:review-gate-eval "run-1" "b-rev-ur" "gemini-4-neon-high" :neon "gemini-4-neon-high" :carbon :approved)
                                        #(:review-gate-eval "run-1" "b-rev-sm" "gemini-4-neon-high" :neon "gemini-4-neon-high" :neon :approved)
                                        #(:review-gate-eval "run-1" "b-rev-sf" "gemini-4-neon-high" :neon "gemini-4-neon-xhigh" :neon :approved)
                                        #(:review-gate-eval "run-1" "b-rev-na" "gemini-4-neon-high" :neon "gemini-4-carbon-high" :carbon :changes-requested))))))
