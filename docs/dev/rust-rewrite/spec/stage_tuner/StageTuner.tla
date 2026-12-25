---------------------------- MODULE StageTuner ----------------------------
\* How many places each stage of the crawler may use, if that follows its own measurements.
\* This is a design: no program does it. Today the split is fixed (`Tunes = FALSE`).
\*
\* A stage has a fixed largest number of places, the limit of its ledger, which is proven for
\* that (bitmagnet-stage-ledger). Below it is a second number, `allowed`: a work may start
\* only while fewer are taken. To lower it takes nothing away from a work that runs.
\*
\* The tuner writes `allowed` and nothing else. The limits that the crawler sets itself out of
\* politeness, such as one question a second for each address, are none of its business. A work
\* that waits for one is held back. That is no want of places, and more of them are no help.
\*
\* Variable   Written by
\* taken      the stages: a work starts or ends (Held::start, Held::end in stage/books.rs)
\* allowed    the tuner only: Propose and TakeBack lower it, Raise raises it
\* mode       the tuner, and the stop
\* target     the tuner: the split that it wants
\* before     the tuner: the split that a change on trial goes back to
\* trial      the tuner: whether the last change still has to show that it is better
\* base, now  the tuner: the rate before the change, and the last one measured
\* age        the clock, for the warm-up and the window
\* since      the clock: how long ago the last change or its taking back ended
\* failed     the tuner: the split that was taken back last. The code needs one bit of it
\* stop       the program
\* waited     the tuner: whether the window showed work that waits for a place. That is: a
\*            stage has none free, its places work, and the stage before waits for room (#204)
\* world      the network: how many torrents an hour each split really saves
\* crowded    the network: whether work really waits for a place
\* looked     only with the flaw ChecksThenStarts
\* These are for the rules, and the code has none of them:
\* quiet      how long the split has been in force, with no work left beyond it
\* fresh      whether the window began after such a time
\* drifted    whether the network changed since the numbers that are compared
\* left       the splits that a better one has replaced since the network changed
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    Costs,              \* what a place of each stage costs, in the unit of the budget
    Budget,
    Most,               \* the largest number of places of each stage
    Splits,             \* what the allocator can answer. That each is within the budget and
                        \* gives each stage a place is proven for the real one (#192, #225)
    Worlds,             \* what the network can be like
    Drifts,             \* how often it can change
    Noise,              \* a measured rate is at most so far from the true one
    Warm, Window,       \* how long to wait after a change, and how long to measure
    Least, Pause,       \* the least time between two changes, and after one that failed
    Working,            \* the stages that have work
    Tunes,              \* FALSE: today, with a fixed split
    AdviceIsRight,      \* the allocator is asked with the right numbers. If not, it can
                        \* answer any split
    \* Each of these breaks the design on purpose.
    ChecksThenStarts,   \* a stage looks whether it may start, and books it in a second step
    CutsWork,           \* a lowered stage drops the works that are too many
    RaisesAtOnce,       \* a stage gets its places before another has given them back
    NoWarmUp,           \* the window begins as soon as the change is done
    ShortWindow,        \* the window ends one tick too early
    ForgetsOldWork,     \* a change counts as done while old work still has its places
    NoLeastTime,        \* a change may follow another one at once
    KeepsAnySplit,      \* a change is never taken back
    ForgetsFailure,     \* after one that was taken back, there is no longer pause
    KeepsAnEqualSplit,  \* a change that is better by exactly the margin is kept
    RaisesInAStop,      \* a change goes on during a stop
    WaitsForTheWindow,  \* a stop is noticed when the window ends
    RaisesOnlyWhenIdle, \* a stage gets places only while no stage works
    FollowsFullPlaces,  \* a change does not need work that waits for a place
    NeverChanges        \* the tuner refuses every change

Stages == 1..Len(Costs)
\* What the configurations use for the numbers above.
OneEach == <<1, 1>>
OneAndTwo == <<1, 2>>
ThreeOnes == <<1, 1, 1>>
UpToThree == <<3, 3>>
UpToFiveAndThree == <<5, 3>>
ThreeUpToThree == <<3, 3, 3>>
Both == {1, 2}
AllThree == {1, 2, 3}

RECURSIVE Total(_, _)
Total(places, n) == IF n = 0 THEN 0 ELSE Costs[n] * places[n] + Total(places, n - 1)
Cost(places) == Total(places, Len(Costs))
Biggest == CHOOSE m \in {Most[s] : s \in Stages} : \A s \in Stages : Most[s] <= m
Possible == {x \in [Stages -> 1..Biggest] :
                (\A s \in Stages : x[s] <= Most[s]) /\ Cost(x) <= Budget}
\* Those in which no stage can get one more.
Whole == {x \in Possible : \A s \in Stages :
                x[s] = Most[s] \/ Cost(x) + Costs[s] > Budget}

\* All splits are as good, on a good day and on a bad one. Then only the places matter.
Even == {[x \in Splits |-> 10], [x \in Splits |-> 20]}
\* Every way in which the splits can differ by 0, 2, 3 and 5. With a noise of 1, a measurement
\* may miss a difference of up to 4, and has to see the one of 5.
Uneven == [Splits -> {10, 12, 15}]

ASSUME
    /\ Splits \subseteq Possible /\ Splits # {}
    /\ Warm + Window < Least /\ Least < Pause /\ Warm > 0 /\ Window > 1

None == [s \in Stages |-> 0]
Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b

VARIABLES taken, allowed, mode, target, before, trial, base, now, age, since, failed, stop,
          waited, world, crowded, looked, quiet, fresh, drifted, left, drifts
stages == <<taken, looked>>
network == <<world, crowded, drifts>>
numbers == <<base, now, waited>>
history == <<quiet, fresh, drifted, left>>
vars == <<stages, allowed, mode, target, before, trial, numbers, age, since, failed, stop,
          network, history>>

\* What a stage has or may still take.
Held(s) == Max(taken[s], allowed[s])
Promised == Cost([s \in Stages |-> Held(s)])
OldWork == \E s \in Stages : taken[s] > allowed[s]
Idle == \A s \in Stages : taken[s] = 0

\* If no work waits for a place, all splits save the same.
Network(rates, waits) ==
    /\ rates \in Worlds /\ waits \in BOOLEAN
    /\ waits \/ \A x, y \in Splits : rates[x] = rates[y]

Init ==
    /\ taken = None /\ looked = [s \in Stages |-> FALSE]
    /\ target \in Splits /\ allowed = target /\ before = target
    /\ mode = "warming up" /\ trial = FALSE /\ base = 0 /\ now = 0
    /\ age = 0 /\ since = 0 /\ failed = None /\ stop = FALSE
    /\ Network(world, crowded) /\ waited = FALSE /\ drifts = Drifts
    /\ quiet = 0 /\ fresh = FALSE /\ drifted = FALSE /\ left = {}

---------------------------------------------------------------------------
\* The outside world

\* The network is another one, or the database is silent, or it is back.
Drift ==
    /\ drifts > 0 /\ ~stop /\ drifts' = drifts - 1
    /\ Network(world', crowded') /\ <<world', crowded'>> # <<world, crowded>>
    /\ drifted' = TRUE /\ left' = {}
    /\ UNCHANGED <<stages, allowed, mode, target, before, trial, numbers, age, since, failed,
                   stop, quiet, fresh>>

Tick ==
    /\ mode \notin {"draining", "stopped"}
    /\ age' = IF mode \in {"warming up", "measuring"} THEN Min(age + 1, Max(Warm, Window))
                                                      ELSE age
    /\ since' = IF mode \in {"changing", "going back"} THEN since ELSE Min(since + 1, Pause)
    /\ quiet' = IF OldWork THEN 0 ELSE Min(quiet + 1, Warm)
    /\ UNCHANGED <<stages, allowed, mode, target, before, trial, numbers, failed, stop,
                   network, fresh, drifted, left>>

\* Whoever tunes notices a stop at once, whatever it does. What it knew is of no use any more.
Stop ==
    /\ ~stop /\ stop' = TRUE
    /\ IF WaitsForTheWindow /\ mode = "measuring"
       THEN UNCHANGED <<mode, before, trial, numbers, age, since, failed, history>>
       ELSE /\ mode' = "draining" /\ before' = target /\ trial' = FALSE
            /\ base' = 0 /\ now' = 0 /\ waited' = FALSE
            /\ age' = 0 /\ since' = 0 /\ failed' = None
            /\ quiet' = 0 /\ fresh' = FALSE /\ drifted' = FALSE /\ left' = {}
    /\ UNCHANGED <<stages, allowed, target, network>>

---------------------------------------------------------------------------
\* The stages. They look at `allowed` and book the place in one step.

others == <<allowed, mode, target, before, trial, numbers, age, since, failed, stop,
            network, history>>

Start(s) ==
    /\ mode # "stopped" /\ s \in Working /\ ~ChecksThenStarts
    /\ taken[s] < allowed[s]
    /\ taken' = [taken EXCEPT ![s] = @ + 1]
    /\ UNCHANGED <<looked, others>>

LooksFirst(s) ==
    /\ mode # "stopped" /\ s \in Working /\ ChecksThenStarts
    /\ ~looked[s] /\ taken[s] < allowed[s]
    /\ looked' = [looked EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<taken, others>>

StartsLater(s) ==
    /\ mode # "stopped" /\ looked[s] /\ taken[s] < Most[s]
    /\ looked' = [looked EXCEPT ![s] = FALSE]
    /\ taken' = [taken EXCEPT ![s] = @ + 1]
    /\ UNCHANGED others

End(s) ==
    /\ mode # "stopped" /\ taken[s] > 0
    /\ taken' = [taken EXCEPT ![s] = @ - 1]
    /\ UNCHANGED <<looked, others>>

\* The stop has a limit of its own, and what still works then is dropped.
Stopped ==
    /\ mode = "draining"
    /\ mode' = "stopped" /\ taken' = None
    /\ UNCHANGED <<looked, allowed, target, before, trial, numbers, age, since, failed, stop,
                   network, history>>

---------------------------------------------------------------------------
\* The tuner

Warmed ==
    /\ mode = "warming up" /\ age >= Warm
    /\ mode' = "measuring" /\ age' = 0
    /\ fresh' = (quiet >= Warm) /\ drifted' = (drifted /\ trial)
    /\ UNCHANGED <<stages, allowed, target, before, trial, numbers, since, failed, stop,
                   network, quiet, left>>

MeasureAgain ==
    /\ mode = "stable"
    /\ mode' = "measuring" /\ age' = 0
    /\ fresh' = (quiet >= Warm) /\ drifted' = FALSE
    /\ UNCHANGED <<stages, allowed, target, before, trial, numbers, since, failed, stop,
                   network, quiet, left>>

\* What a window can show for a split. If the network changed under way, that is anything.
Near(rate) == (rate - Noise)..(rate + Noise)
Rates == UNION {{w[x] : x \in Splits} : w \in Worlds}
Shown(x) == IF drifted THEN UNION {Near(r) : r \in Rates} ELSE Near(world[x])

Measured ==
    /\ mode = "measuring" /\ age >= (IF ShortWindow THEN Window - 1 ELSE Window)
    /\ now' \in Shown(target)
    /\ waited' \in IF drifted THEN BOOLEAN ELSE {crowded}
    /\ mode' = IF stop THEN "draining" ELSE "evaluating"
    /\ UNCHANGED <<stages, allowed, target, before, trial, base, age, since, failed, stop,
                   network, history>>

\* Two measurements of one rate can be so far apart. So only more than that says anything.
Margin == 2 * Noise
Rest == IF failed # None /\ ~ForgetsFailure THEN Pause ELSE Least
MayChange ==
    /\ Tunes /\ ~NeverChanges
    /\ since >= Rest \/ NoLeastTime
    /\ waited \/ FollowsFullPlaces

Best == {x \in Splits : \A y \in Splits : world[y] <= world[x]}
Advised(x) == AdviceIsRight => x \in Best /\ \E r \in Shown(x) : r > now + Margin
NothingIsAdvised ==
    AdviceIsRight => target \in Best \/ \E x \in Best : \E r \in Shown(x) : r <= now + Margin

\* Every change begins here: each stage that has to give places gets its lower number, and
\* the others get theirs one by one, in Raise. A flaw gives all of them at once.
Move(to) ==
    /\ target' = to
    /\ allowed' = IF RaisesAtOnce THEN to
                  ELSE [s \in Stages |-> Min(allowed[s], to[s])]
    /\ taken' = IF CutsWork THEN [s \in Stages |-> Min(taken[s], to[s])] ELSE taken
    /\ quiet' = 0 /\ age' = 0

Propose(x) ==
    /\ mode = "evaluating" /\ ~trial /\ MayChange /\ x # target /\ Advised(x)
    /\ Move(x)
    /\ mode' = "changing" /\ trial' = TRUE /\ before' = target
    /\ base' = now /\ now' = 0 /\ waited' = FALSE /\ fresh' = FALSE
    /\ UNCHANGED <<looked, since, failed, stop, network, drifted, left>>

StaysAsItIs ==
    /\ mode = "evaluating" /\ ~trial /\ (MayChange => NothingIsAdvised)
    /\ mode' = "stable" /\ age' = 0 /\ now' = 0 /\ waited' = FALSE /\ fresh' = FALSE
    /\ UNCHANGED <<stages, allowed, target, before, trial, base, since, failed, stop, network,
                   quiet, drifted, left>>

IsBetter == now > base + Margin \/ (KeepsAnEqualSplit /\ now = base + Margin)

Keep ==
    /\ mode = "evaluating" /\ trial /\ (IsBetter \/ KeepsAnySplit)
    /\ mode' = "stable" /\ trial' = FALSE /\ age' = 0 /\ failed' = None
    /\ left' = IF drifted THEN left ELSE left \cup {before}
    /\ before' = target /\ base' = 0 /\ now' = 0 /\ waited' = FALSE /\ fresh' = FALSE
    /\ UNCHANGED <<stages, allowed, target, since, stop, network, quiet, drifted>>

TakeBack ==
    /\ mode = "evaluating" /\ trial /\ ~IsBetter /\ ~KeepsAnySplit
    /\ Move(before)
    /\ mode' = "going back" /\ trial' = FALSE /\ failed' = target
    /\ base' = 0 /\ now' = 0 /\ waited' = FALSE /\ fresh' = FALSE
    /\ UNCHANGED <<looked, before, since, stop, network, drifted, left>>

\* One more place for a stage, once the budget has room for it. To see that, one adds up what
\* the stages have or may take. Only this step makes that more, so an old number is safe.
Raise(s) ==
    /\ mode \in {"changing", "going back"} \/ (RaisesInAStop /\ mode = "draining")
    /\ allowed[s] < target[s] /\ Promised + Costs[s] <= Budget
    /\ RaisesOnlyWhenIdle => Idle
    /\ allowed' = [allowed EXCEPT ![s] = @ + 1]
    /\ quiet' = 0
    /\ UNCHANGED <<stages, mode, target, before, trial, numbers, age, since, failed, stop,
                   network, fresh, drifted, left>>

\* After going back it warms up as well: the next window must not begin with old numbers.
ChangeIsDone ==
    /\ mode \in {"changing", "going back"}
    /\ allowed = target /\ (~OldWork \/ ForgetsOldWork)
    /\ mode' = IF NoWarmUp THEN "measuring" ELSE "warming up"
    /\ fresh' = (NoWarmUp /\ quiet >= Warm)
    /\ age' = 0 /\ since' = 0
    /\ UNCHANGED <<stages, allowed, target, before, trial, numbers, failed, stop, network,
                   quiet, drifted, left>>

---------------------------------------------------------------------------
TunerStep ==
    \/ Warmed \/ MeasureAgain \/ Measured
    \/ (\E x \in Splits : Propose(x)) \/ StaysAsItIs \/ Keep \/ TakeBack
    \/ (\E s \in Stages : Raise(s)) \/ ChangeIsDone

Next ==
    \/ TunerStep \/ Tick \/ Drift \/ Stop \/ Stopped
    \/ \E s \in Stages : Start(s) \/ LooksFirst(s) \/ StartsLater(s) \/ End(s)

\* Time goes on, the tuner takes its steps, each work ends at some time, and so does a stop.
\* Nobody promises that new work comes, that it stops coming, or that the network changes.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(Tick) /\ WF_vars(TunerStep) /\ WF_vars(Stopped)
    /\ \A s \in 1..Len(Costs) : WF_vars(End(s))

---------------------------------------------------------------------------
\* Rules

TypeOK ==
    /\ \A s \in Stages : taken[s] \in 0..Most[s] /\ allowed[s] \in 1..Most[s]
    /\ mode \in {"warming up", "measuring", "evaluating", "stable", "changing", "going back",
                 "draining", "stopped"}
    /\ target \in Splits /\ before \in Splits /\ failed \in Splits \cup {None}
    /\ age \in 0..Max(Warm, Window) /\ since \in 0..Pause /\ quiet \in 0..Warm
    /\ left \subseteq Splits /\ drifts \in 0..Drifts
    /\ waited \in BOOLEAN /\ crowded \in BOOLEAN

\* 1. What works never costs more than the budget, also while a change is under way.
WithinTheBudget == Cost(taken) <= Budget

\* 2. A place with work goes when the work ends, or when the stop's time is up.
NoWorkIsCut ==
    [][(\E s \in Stages : taken'[s] < taken[s]) => Stopped \/ \E s \in Stages : End(s)]_vars

\* 3. A stage gets a place only if the budget has it free, so not before whoever had it last
\* has given it back.
OnlyFreePlacesAreGiven ==
    [][(\E s \in Stages : allowed'[s] > allowed[s])
        => \E s \in Stages : allowed' = [allowed EXCEPT ![s] = @ + 1]
                             /\ Promised + Costs[s] <= Budget]_vars

\* 4. No decision on numbers from before the last change, or from too short a time.
NumbersAreFresh == mode = "evaluating" => fresh
NumbersAreEnough == mode = "evaluating" => age >= Window

Begins == mode # "changing" /\ mode' = "changing"
\* 5. A least time between two changes.
TimeBetweenChanges == [][Begins => since >= Least]_vars

\* 6. A change that made it slower is taken back, and not tried again at once. That it is seen
\* needs a network that stays the same meanwhile.
Keeps == mode = "evaluating" /\ trial /\ mode' = "stable"
SlowerIsTakenBack == [][Keeps /\ ~drifted => world[target] >= world[before]]_vars
NotAgainAtOnce == [][Begins /\ target' = failed => since >= Pause]_vars

\* 7. No swinging: no split is kept again that a better one has replaced, unless the network
\* has changed since.
NoSwinging == [][Keeps /\ ~drifted => target \notin left]_vars

\* 8. A stop ends every change where it is, and never waits for whoever tunes.
NothingChangesInAStop == [][stop => allowed' = allowed]_vars
StopDoesNotWait == stop /\ Idle => mode \in {"draining", "stopped"}
StopsWhenTold == stop ~> mode = "stopped"

\* 9. When the network stays as it is and the allocator is asked with the right numbers, the
\* crawler gets to a split that no other one beats by more than four times the noise.
GoodEnough == \A x \in Splits : world[x] <= world[target] + 4 * Noise
GetsThere == <>stop \/ <>[]GoodEnough

\* 10. No change unless work waits for a place. If the brake is somewhere else, such as a
\* limit that the crawler sets itself, then no split is better, and trying one only costs.
OnlyForWantOfPlaces == [][Begins /\ ~drifted => crowded]_vars

\* Not rules: what must be possible. A configuration `reaches_...` ends in a violation.
NeverKeepsAChange == ~(mode = "stable" /\ left # {})
NeverTakesOneBack == ~(mode = "stable" /\ failed # None)
NeverWaitsForOldWork == ~(mode = "changing" /\ OldWork)
NeverStopsInAChange == ~(mode = "draining" /\ allowed # target /\ OldWork)
=============================================================================
