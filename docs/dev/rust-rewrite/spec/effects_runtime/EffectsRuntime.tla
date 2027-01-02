--------------------------- MODULE EffectsRuntime ---------------------------
\* Independent TLA+ statechart model of the BitMagnet Effects System
\* (`EffectKernel` in `bitmagnet-effects-core/src/lib.rs`, wrapped by
\* `EffectRuntime` in `bitmagnet-effects/src/runtime.rs`).
\*
\* Variable writers (code path -> TLA+ action):
\* - granted:
\*     EffectKernel::new               -> Init
\*     EffectKernel::attenuate_caps    -> AttenuateCaps
\* - phase, stop_reason:
\*     EffectKernel::new               -> Init
\*     EffectKernel::begin_drain       -> BeginDrain
\*     EffectKernel::finish            -> Finish
\* - submitted, dispatched, in_flight, permits_held, slot_*:
\*     EffectKernel::new               -> Init
\*     EffectKernel::submit (Dispatch) -> SubmitAdmit
\*     EffectKernel::submit (Refuse)   -> SubmitRefuse
\*     EffectKernel::settle            -> SettleSucceeded, SettleRetry,
\*                                        SettleTransientExhausted,
\*                                        SettlePermanentFailed,
\*                                        SettleCancelled, SettleUncertain
\*     EffectKernel::abort_in_flight   -> AbortInFlight
\* - succeeded, failed, cancelled, denied, uncertain, retried, abandoned:
\*     EffectKernel::submit (Refuse)   -> SubmitRefuse
\*     EffectKernel::settle            -> Settle*
\*     EffectKernel::abort_in_flight   -> AbortInFlight
\* - exit_verdict:
\*     EffectRuntime::finish           -> Finish
\*
\* Ghost history variables (for independent safety rules):
\* - admitted_caps_ok, retried_while_draining, uncertain_events

EXTENDS Naturals, FiniteSets

CONSTANTS
    Caps,
    InitialGranted,
    Slots,
    MaxInFlight,
    MaxPermits,
    MaxTotalDispatched,
    MaxRetries,
    MaxSubmitPermits,
    MaxSubmissions,
    Bug

VARIABLES
    granted,
    phase,
    stop_reason,
    submitted,
    dispatched,
    in_flight,
    succeeded,
    failed,
    cancelled,
    denied,
    uncertain,
    retried,
    permits_held,
    abandoned,
    exit_verdict,
    slot_used,
    slot_cap,
    slot_permits,
    slot_retryable,
    slot_attempts,
    admitted_caps_ok,
    retried_while_draining,
    uncertain_events

vars == <<
    granted, phase, stop_reason, submitted, dispatched, in_flight,
    succeeded, failed, cancelled, denied, uncertain, retried,
    permits_held, abandoned, exit_verdict,
    slot_used, slot_cap, slot_permits, slot_retryable, slot_attempts,
    admitted_caps_ok, retried_while_draining, uncertain_events
>>

ledger_unchanged == <<submitted, dispatched, in_flight, succeeded, failed, cancelled, denied, uncertain, retried, permits_held, abandoned>>
slots_unchanged == <<slot_used, slot_cap, slot_permits, slot_retryable, slot_attempts>>
ghost_unchanged == <<admitted_caps_ok, retried_while_draining, uncertain_events>>

Phases == {"Running", "Draining", "Stopped"}
StopReasons == {"NoReason", "ExternalStop", "InternalFailure", "BudgetExhausted"}
ActiveStopReasons == {"ExternalStop", "InternalFailure", "BudgetExhausted"}
Verdicts == {"None", "StillActive", "Clean", "Unclean"}

RECURSIVE SumPermits(_)
SumPermits(S) ==
    IF S = {} THEN 0
    ELSE LET s == CHOOSE x \in S : TRUE
             term == IF slot_used[s] THEN slot_permits[s] ELSE 0
         IN term + SumPermits(S \ {s})

CapOk(req) == req \subseteq granted

PhaseAllowsSubmit(is_cleanup) ==
    \/ phase = "Running"
    \/ (phase = "Draining" /\ is_cleanup)

BudgetAllowsSubmit(permits) ==
    /\ permits >= 1
    /\ in_flight < MaxInFlight
    /\ (Bug = "OverflowPermits" \/ permits_held + permits <= MaxPermits)
    /\ dispatched < MaxTotalDispatched

CanAdmit(req, permits, is_cleanup) ==
    /\ PhaseAllowsSubmit(is_cleanup)
    /\ (Bug = "UnauthorizedCap" \/ CapOk(req))
    /\ BudgetAllowsSubmit(permits)

CanRetrySlot(s) ==
    /\ (Bug = "RetryAfterDrain" \/ phase = "Running")
    /\ slot_retryable[s]
    /\ slot_attempts[s] < MaxRetries
    /\ CapOk(slot_cap[s])
    /\ dispatched < MaxTotalDispatched

ComputeVerdict(reason) ==
    IF reason = "ExternalStop"
       /\ in_flight = 0
       /\ permits_held = 0
       /\ failed = 0
       /\ (Bug = "CleanWithAbandoned" \/ (abandoned = 0 /\ uncertain = 0))
    THEN "Clean"
    ELSE "Unclean"

Init ==
    /\ granted = InitialGranted
    /\ phase = "Running"
    /\ stop_reason = "NoReason"
    /\ submitted = 0
    /\ dispatched = 0
    /\ in_flight = 0
    /\ succeeded = 0
    /\ failed = 0
    /\ cancelled = 0
    /\ denied = 0
    /\ uncertain = 0
    /\ retried = 0
    /\ permits_held = 0
    /\ abandoned = 0
    /\ exit_verdict = "None"
    /\ slot_used = [s \in Slots |-> FALSE]
    /\ slot_cap = [s \in Slots |-> {}]
    /\ slot_permits = [s \in Slots |-> 0]
    /\ slot_retryable = [s \in Slots |-> FALSE]
    /\ slot_attempts = [s \in Slots |-> 0]
    /\ admitted_caps_ok = TRUE
    /\ retried_while_draining = FALSE
    /\ uncertain_events = 0

\* Guard provenance: EffectKernel::attenuate_caps (bitmagnet-effects-core/src/lib.rs)
\* Monotonic narrowing `granted' = granted \cap allowed`.
AttenuateCaps ==
    \E allowed \in SUBSET Caps :
        LET next_granted == granted \cap allowed
        IN /\ next_granted # granted
           /\ granted' = next_granted
           /\ UNCHANGED <<phase, stop_reason, exit_verdict, ledger_unchanged, slots_unchanged, ghost_unchanged>>

\* Guard provenance: EffectKernel::submit -> check_refusal (bitmagnet-effects-core/src/lib.rs)
SubmitAdmit ==
    \E s \in Slots, req \in SUBSET Caps, permits \in 1..MaxSubmitPermits,
       retryable \in BOOLEAN, is_cleanup \in BOOLEAN :
        /\ ~slot_used[s]
        /\ submitted < MaxSubmissions
        /\ CanAdmit(req, permits, is_cleanup)
        /\ submitted' = submitted + 1
        /\ dispatched' = dispatched + 1
        /\ in_flight' = in_flight + 1
        /\ permits_held' = permits_held + permits
        /\ slot_used' = [slot_used EXCEPT ![s] = TRUE]
        /\ slot_cap' = [slot_cap EXCEPT ![s] = req]
        /\ slot_permits' = [slot_permits EXCEPT ![s] = permits]
        /\ slot_retryable' = [slot_retryable EXCEPT ![s] = retryable]
        /\ slot_attempts' = [slot_attempts EXCEPT ![s] = 0]
        /\ admitted_caps_ok' = (admitted_caps_ok /\ CapOk(req))
        /\ UNCHANGED <<granted, phase, stop_reason, exit_verdict,
                       succeeded, failed, cancelled, denied, uncertain, retried, abandoned,
                       retried_while_draining, uncertain_events>>

\* Guard provenance: EffectKernel::submit -> check_refusal returns Some(reason)
SubmitRefuse ==
    \E req \in SUBSET Caps, permits \in 0..MaxSubmitPermits, is_cleanup \in BOOLEAN :
        /\ submitted < MaxSubmissions
        /\ ~CanAdmit(req, permits, is_cleanup)
        /\ submitted' = submitted + 1
        /\ denied' = denied + 1
        /\ UNCHANGED <<granted, phase, stop_reason, exit_verdict,
                       dispatched, in_flight, succeeded, failed, cancelled, uncertain, retried, permits_held, abandoned,
                       slots_unchanged, ghost_unchanged>>

ReleaseSlot(s) ==
    /\ in_flight' = in_flight - 1
    /\ permits_held' = permits_held - slot_permits[s]
    /\ slot_used' = [slot_used EXCEPT ![s] = FALSE]
    /\ slot_cap' = [slot_cap EXCEPT ![s] = {}]
    /\ slot_permits' = [slot_permits EXCEPT ![s] = 0]
    /\ slot_retryable' = [slot_retryable EXCEPT ![s] = FALSE]
    /\ slot_attempts' = [slot_attempts EXCEPT ![s] = 0]

\* Guard provenance: EffectKernel::settle(id, Succeeded)
SettleSucceeded ==
    \E s \in Slots :
        /\ slot_used[s]
        /\ ReleaseSlot(s)
        /\ succeeded' = succeeded + 1
        /\ UNCHANGED <<granted, phase, stop_reason, exit_verdict,
                       submitted, dispatched, failed, cancelled, denied, uncertain, retried, abandoned,
                       ghost_unchanged>>

\* Guard provenance: EffectKernel::settle(id, TransientFailed) when can_retry(entry) holds
SettleRetry ==
    \E s \in Slots :
        /\ slot_used[s]
        /\ CanRetrySlot(s)
        /\ dispatched' = dispatched + 1
        /\ retried' = retried + 1
        /\ slot_attempts' = [slot_attempts EXCEPT ![s] = slot_attempts[s] + 1]
        /\ retried_while_draining' = (retried_while_draining \/ phase # "Running")
        /\ UNCHANGED <<granted, phase, stop_reason, exit_verdict,
                       submitted, in_flight, succeeded, failed, cancelled, denied, uncertain, permits_held, abandoned,
                       slot_used, slot_cap, slot_permits, slot_retryable,
                       admitted_caps_ok, uncertain_events>>

\* Guard provenance: EffectKernel::settle(id, TransientFailed) when !can_retry(entry)
SettleTransientExhausted ==
    \E s \in Slots :
        /\ slot_used[s]
        /\ ~CanRetrySlot(s)
        /\ ReleaseSlot(s)
        /\ failed' = failed + 1
        /\ UNCHANGED <<granted, phase, stop_reason, exit_verdict,
                       submitted, dispatched, succeeded, cancelled, denied, uncertain, retried, abandoned,
                       ghost_unchanged>>

\* Guard provenance: EffectKernel::settle(id, PermanentFailed)
SettlePermanentFailed ==
    \E s \in Slots :
        /\ slot_used[s]
        /\ ReleaseSlot(s)
        /\ failed' = failed + 1
        /\ UNCHANGED <<granted, phase, stop_reason, exit_verdict,
                       submitted, dispatched, succeeded, cancelled, denied, uncertain, retried, abandoned,
                       ghost_unchanged>>

\* Guard provenance: EffectKernel::settle(id, Cancelled)
SettleCancelled ==
    \E s \in Slots :
        /\ slot_used[s]
        /\ ReleaseSlot(s)
        /\ cancelled' = cancelled + 1
        /\ UNCHANGED <<granted, phase, stop_reason, exit_verdict,
                       submitted, dispatched, succeeded, failed, denied, uncertain, retried, abandoned,
                       ghost_unchanged>>

\* Guard provenance: EffectKernel::settle(id, Uncertain)
SettleUncertain ==
    \E s \in Slots :
        /\ slot_used[s]
        /\ ReleaseSlot(s)
        /\ uncertain_events' = uncertain_events + 1
        /\ IF Bug = "UncertainAsSucceeded" THEN
               /\ succeeded' = succeeded + 1
               /\ UNCHANGED <<uncertain, abandoned>>
           ELSE
               /\ uncertain' = uncertain + 1
               /\ abandoned' = abandoned + 1
               /\ UNCHANGED <<succeeded>>
        /\ UNCHANGED <<granted, phase, stop_reason, exit_verdict,
                       submitted, dispatched, failed, cancelled, denied, retried,
                       admitted_caps_ok, retried_while_draining>>

\* Guard provenance: EffectKernel::begin_drain (bitmagnet-effects-core/src/lib.rs)
\* First stop reason wins; only transitions Running -> Draining(reason).
BeginDrain ==
    \E reason \in ActiveStopReasons :
        /\ phase = "Running"
        /\ phase' = "Draining"
        /\ stop_reason' = reason
        /\ UNCHANGED <<granted, exit_verdict, ledger_unchanged, slots_unchanged, ghost_unchanged>>

\* Guard provenance: EffectKernel::abort_in_flight (bitmagnet-effects-core/src/lib.rs)
AbortInFlight ==
    /\ in_flight > 0
    /\ in_flight' = 0
    /\ permits_held' = 0
    /\ uncertain' = uncertain + in_flight
    /\ abandoned' = abandoned + in_flight
    /\ uncertain_events' = uncertain_events + in_flight
    /\ slot_used' = [s \in Slots |-> FALSE]
    /\ slot_cap' = [s \in Slots |-> {}]
    /\ slot_permits' = [s \in Slots |-> 0]
    /\ slot_retryable' = [s \in Slots |-> FALSE]
    /\ slot_attempts' = [s \in Slots |-> 0]
    /\ UNCHANGED <<granted, phase, stop_reason, exit_verdict,
                   submitted, dispatched, succeeded, failed, cancelled, denied, retried,
                   admitted_caps_ok, retried_while_draining>>

\* Guard provenance: EffectKernel::finish (bitmagnet-effects-core/src/lib.rs)
\* Requires in_flight == 0; Stopped is terminal.
Finish ==
    /\ in_flight = 0
    /\ phase # "Stopped"
    /\ LET reason == IF phase = "Running" THEN "InternalFailure" ELSE stop_reason
       IN /\ phase' = "Stopped"
          /\ stop_reason' = reason
          /\ exit_verdict' = ComputeVerdict(reason)
    /\ UNCHANGED <<granted, ledger_unchanged, slots_unchanged, ghost_unchanged>>

\* Terminal stutter so Stopped states do not trip NoDeadlock.
Done ==
    /\ phase = "Stopped"
    /\ UNCHANGED vars

Next ==
    \/ AttenuateCaps
    \/ SubmitAdmit
    \/ SubmitRefuse
    \/ SettleSucceeded
    \/ SettleRetry
    \/ SettleTransientExhausted
    \/ SettlePermanentFailed
    \/ SettleCancelled
    \/ SettleUncertain
    \/ BeginDrain
    \/ AbortInFlight
    \/ Finish
    \/ Done

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(AbortInFlight)
    /\ WF_vars(Finish)

\* ---- Invariants ----

TypeOK ==
    /\ granted \subseteq Caps
    /\ phase \in Phases
    /\ stop_reason \in StopReasons
    /\ exit_verdict \in Verdicts
    /\ submitted \in Nat
    /\ dispatched \in Nat
    /\ in_flight \in Nat
    /\ succeeded \in Nat
    /\ failed \in Nat
    /\ cancelled \in Nat
    /\ denied \in Nat
    /\ uncertain \in Nat
    /\ retried \in Nat
    /\ permits_held \in Nat
    /\ abandoned \in Nat

Conservation ==
    submitted = in_flight + succeeded + failed + cancelled + denied + uncertain

BudgetBounds ==
    /\ in_flight <= MaxInFlight
    /\ permits_held <= MaxPermits
    /\ dispatched <= MaxTotalDispatched
    /\ in_flight = Cardinality({s \in Slots : slot_used[s]})
    /\ permits_held = SumPermits(Slots)

CapsNeverEscalate ==
    granted \subseteq InitialGranted

OnlyAuthorizedActive ==
    admitted_caps_ok

NoRetryWhileDraining ==
    ~retried_while_draining

UncertainNeverSucceeded ==
    /\ uncertain = uncertain_events
    /\ abandoned = uncertain_events

CleanExitSound ==
    /\ (phase = "Running") <=> (stop_reason = "NoReason")
    /\ (phase = "Stopped") => (in_flight = 0 /\ permits_held = 0)
    /\ (exit_verdict = "Clean") =>
        (phase = "Stopped"
         /\ stop_reason = "ExternalStop"
         /\ in_flight = 0
         /\ permits_held = 0
         /\ abandoned = 0
         /\ uncertain = 0
         /\ failed = 0)
    /\ (phase = "Stopped") => (exit_verdict \in {"Clean", "Unclean"})
    /\ (phase # "Stopped") => (exit_verdict = "None")

\* ---- Liveness Properties ----

ActiveEventuallyDrains ==
    (in_flight > 0) ~> (in_flight = 0)

DrainingEventuallyStops ==
    (phase = "Draining") ~> (phase = "Stopped")
=============================================================================
