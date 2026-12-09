------------------------ MODULE RetryCancellation ------------------------
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Tasks, MaxAttempts

ASSUME /\ Tasks # {}
       /\ MaxAttempts \in Nat \ {0}

\* Include an overflow attempt so AttemptBound can fail independently of TypeOK.
Slots == 1..(2 * MaxAttempts + 1)
IsAttempt(c) == c % 2 = 1
Statuses == {"Absent", "New", "Recorded", "Completed"}
Results == {"Pending", "Succeeded", "Failed", "Canceled"}
Outcomes == {"None", "Success", "RetryableFailure", "StopFailure", "Fired"}
CompletionValues(c) ==
    IF IsAttempt(c)
    THEN {"Success", "RetryableFailure", "StopFailure"}
    ELSE {"Fired"}

\* Slots abstract global action IDs: odd slots are attempts, even slots backoffs.
InitialTask ==
    [current |-> 1,
     status |-> [c \in Slots |-> IF c = 1 THEN "New" ELSE "Absent"],
     outcome |-> [c \in Slots |-> "None"],
     suppressed |-> {},
     result |-> "Pending",
     resolutions |-> 0,
     cancelAt |-> 0]

InitialLocal == [t \in Tasks |-> InitialTask]
ZeroPositions == [t \in Tasks |-> 0]

VARIABLES local, history, recovering, positions, saved, restarted, duplicateSafe
vars == <<local, history, recovering, positions, saved, restarted, duplicateSafe>>

Emitted(s) == {c \in Slots : s.status[c] = "New" /\ c \notin s.suppressed}

Allocate(s, c) == [s EXCEPT !.current = c, !.status[c] = "New"]
Resolve(s, value) ==
    [s EXCEPT !.result = value, !.resolutions = @ + 1]

\* complete_action records a late completion even after its retry was canceled.
Complete(s, c, value) ==
    IF s.status[c] = "Completed"
    THEN s
    ELSE LET done == [s EXCEPT !.status[c] = "Completed", !.outcome[c] = value]
         IN IF s.result # "Pending"
            THEN done
            ELSE IF IsAttempt(c)
                 THEN IF value = "Success"
                      THEN Resolve(done, "Succeeded")
                      ELSE IF value = "StopFailure" \/ c = 2 * MaxAttempts - 1
                           THEN Resolve(done, "Failed")
                           ELSE Allocate(done, c + 1)
                 ELSE Allocate(done, c + 1)

\* Cancellation suppresses backoff timers, not already scheduled activities.
Cancel(s) ==
    IF s.result # "Pending"
    THEN s
    ELSE LET canceled == Resolve(s, "Canceled")
         IN [canceled EXCEPT
                 !.cancelAt = s.current,
                 !.suppressed = IF IsAttempt(s.current)
                                THEN @
                                ELSE @ \cup {s.current}]

Event(kind, slot, value) == [kind |-> kind, slot |-> slot, value |-> value]
Apply(s, e) ==
    CASE e.kind = "Record" -> [s EXCEPT !.status[e.slot] = "Recorded"]
      [] e.kind = "Complete" -> Complete(s, e.slot, e.value)
      [] e.kind = "Cancel" -> Cancel(s)

Init ==
    /\ local = InitialLocal
    /\ history = [t \in Tasks |-> <<>>]
    /\ recovering = FALSE
    /\ positions = ZeroPositions
    /\ saved = InitialLocal
    /\ restarted = FALSE
    /\ duplicateSafe = TRUE

Accept(t, e) ==
    /\ local' = [local EXCEPT ![t] = Apply(@, e)]
    /\ history' = [history EXCEPT ![t] = Append(@, e)]
    /\ UNCHANGED <<recovering, positions, saved, restarted, duplicateSafe>>

RecordCommand(t, c) ==
    /\ ~recovering
    /\ c \in Emitted(local[t])
    /\ Accept(t, Event("Record", c, "None"))

DeliverCompletion(t, c) ==
    /\ ~recovering
    /\ local[t].status[c] = "Recorded"
    /\ \E value \in CompletionValues(c) :
           Accept(t, Event("Complete", c, value))

CancelTask(t) ==
    /\ ~recovering
    /\ local[t].result = "Pending"
    /\ Accept(t, Event("Cancel", 0, "None"))

\* Identical duplicates may repeat arbitrarily. Keep a canonical journal without
\* them, but check that processing one really leaves the entire task unchanged.
DuplicateCompletion(t, c) ==
    /\ ~recovering
    /\ local[t].status[c] = "Completed"
    /\ LET next == Complete(local[t], c, local[t].outcome[c])
       IN /\ local' = [local EXCEPT ![t] = next]
          /\ duplicateSafe' = (duplicateSafe /\ (next = local[t]))
    /\ UNCHANGED <<history, recovering, positions, saved, restarted>>

\* A cancellation entry represents a persisted input whose deterministic
\* workflow continuation calls cancel, not a scheduler cancellation event.
Restart ==
    /\ ~recovering
    /\ ~restarted
    /\ saved' = local
    /\ local' = InitialLocal
    /\ positions' = ZeroPositions
    /\ recovering' = TRUE
    /\ restarted' = TRUE
    /\ UNCHANGED <<history, duplicateSafe>>

ReplayEvent(t) ==
    /\ recovering
    /\ positions[t] < Len(history[t])
    /\ local' = [local EXCEPT ![t] = Apply(@, history[t][positions[t] + 1])]
    /\ positions' = [positions EXCEPT ![t] = @ + 1]
    /\ UNCHANGED <<history, recovering, saved, restarted, duplicateSafe>>

CaughtUp == \A t \in Tasks : positions[t] = Len(history[t])

Resume ==
    /\ recovering
    /\ CaughtUp
    /\ recovering' = FALSE
    /\ saved' = InitialLocal
    /\ positions' = ZeroPositions
    /\ UNCHANGED <<local, history, restarted, duplicateSafe>>

Next ==
    \/ \E t \in Tasks, c \in Slots :
           RecordCommand(t, c) \/ DeliverCompletion(t, c) \/ DuplicateCompletion(t, c)
    \/ \E t \in Tasks : CancelTask(t) \/ ReplayEvent(t)
    \/ Restart
    \/ Resume

Spec == Init /\ [][Next]_vars

TaskStates ==
    [current : Slots,
     status : [Slots -> Statuses],
     outcome : [Slots -> Outcomes],
     suppressed : SUBSET Slots,
     result : Results,
     resolutions : Nat,
     cancelAt : 0..(2 * MaxAttempts + 1)]

Events ==
    [kind : {"Record", "Complete", "Cancel"},
     slot : 0..(2 * MaxAttempts + 1),
     value : Outcomes]

TypeOK ==
    /\ local \in [Tasks -> TaskStates]
    /\ saved \in [Tasks -> TaskStates]
    /\ history \in [Tasks -> Seq(Events)]
    /\ positions \in [Tasks -> 0..(4 * MaxAttempts + 3)]
    /\ recovering \in BOOLEAN
    /\ restarted \in BOOLEAN
    /\ duplicateSafe \in BOOLEAN

AllocatedInOrder ==
    \A t \in Tasks : \A c \in Slots :
        (local[t].status[c] # "Absent") <=> (c <= local[t].current)

OneResolution ==
    \A t \in Tasks :
        local[t].resolutions = (IF local[t].result = "Pending" THEN 0 ELSE 1)

RetryRequiresPredecessor ==
    \A t \in Tasks : \A c \in Slots \ {1} :
        local[t].status[c] # "Absent" =>
            /\ local[t].status[c - 1] = "Completed"
            /\ local[t].outcome[c - 1] =
                   (IF IsAttempt(c) THEN "Fired" ELSE "RetryableFailure")

AttemptBound ==
    \A t \in Tasks :
        Cardinality({c \in Slots :
            IsAttempt(c) /\ local[t].status[c] # "Absent"}) <= MaxAttempts

CancellationStopsRetries ==
    \A t \in Tasks :
        local[t].cancelAt # 0 =>
            /\ local[t].current = local[t].cancelAt
            /\ local[t].result = "Canceled"

CanceledTimerSuppressed ==
    \A t \in Tasks :
        local[t].result = "Canceled" /\ ~IsAttempt(local[t].current) =>
            /\ local[t].current \in local[t].suppressed
            /\ local[t].current \notin Emitted(local[t])

CanceledAttemptNotRecalled ==
    \A t \in Tasks :
        /\ local[t].result = "Canceled"
        /\ IsAttempt(local[t].current)
        /\ local[t].status[local[t].current] = "New"
        => local[t].current \in Emitted(local[t])

DuplicateCompletionIsIdempotent == duplicateSafe

ReplayReconstructsState == (recovering /\ CaughtUp) => local = saved
=============================================================================
