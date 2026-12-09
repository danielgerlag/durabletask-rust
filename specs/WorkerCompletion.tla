------------------------- MODULE WorkerCompletion -------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS MaxDeliveries, MaxCompletionAttempts, MaxGenerations

ASSUME /\ MaxDeliveries \in Nat \ {0}
       /\ MaxCompletionAttempts \in Nat \ {0}
       /\ MaxGenerations \in Nat \ {0}

Tokens == 1..MaxDeliveries
\* An overflow RPC slot makes the retry-limit invariant independently falsifiable.
Requests == Tokens \X (1..(MaxCompletionAttempts + 1))
Payloads == {"Success", "Failure"}
Phases == {"Unused", "Executing", "Ready", "Sending", "RetryDelay",
           "Abandoning", "Done", "Aborted"}
EmptyResponse == [token |-> 0, payload |-> "None"]
InitialJob ==
    [phase |-> "Unused", executions |-> 0, attempts |-> 0,
     result |-> "None", response |-> "None", cooperative |-> FALSE,
     generation |-> 0]

VARIABLES worker, scheduler, jobs, wire, pending, revoked
vars == <<worker, scheduler, jobs, wire, pending, revoked>>

Init ==
    /\ worker = [mode |-> "Running", reason |-> "None", generation |-> 1,
                 fault |-> FALSE, drainFence |-> 0, shutdownAt |-> 0,
                 shutdownResult |-> "None"]
    /\ scheduler = [issued |-> 0, active |-> 0, committed |-> FALSE,
                    commits |-> 0, accepted |-> EmptyResponse]
    /\ jobs = [t \in Tokens |-> InitialJob]
    /\ wire = [q \in Requests |-> EmptyResponse]
    /\ pending = {}
    /\ revoked = {}

WasSent(q) == q[2] <= jobs[q[1]].attempts
Finished == \A t \in Tokens : jobs[t].phase \in {"Unused", "Done", "Aborted"}
AfterDrain == IF worker.reason = "Shutdown" THEN "Stopped" ELSE "Reconnecting"

\* Replies to old RPCs cannot complete a newer RPC or revive an aborted job.
Reply(q, value) ==
    IF /\ jobs[q[1]].phase = "Sending"
       /\ jobs[q[1]].attempts = q[2]
       /\ jobs[q[1]].response = "None"
    THEN [jobs EXCEPT ![q[1]].response = value]
    ELSE jobs

Deliver ==
    /\ worker.mode = "Running"
    /\ ~scheduler.committed
    /\ scheduler.active = 0
    /\ scheduler.issued < MaxDeliveries
    /\ LET t == scheduler.issued + 1
       IN /\ scheduler' = [scheduler EXCEPT !.issued = t, !.active = t]
          /\ jobs' = [jobs EXCEPT ![t] =
               [@ EXCEPT !.phase = "Executing", !.executions = @ + 1,
                         !.generation = worker.generation]]
    /\ UNCHANGED <<worker, wire, pending, revoked>>

FinishHandler(t, value) ==
    /\ jobs[t].phase = "Executing"
    /\ jobs' = [jobs EXCEPT ![t].phase = "Ready", ![t].result = value]
    /\ UNCHANGED <<worker, scheduler, wire, pending, revoked>>

CancelCooperatively(t) ==
    /\ worker.mode = "Draining"
    /\ jobs[t].phase = "Executing"
    /\ jobs' = [jobs EXCEPT ![t].phase = "Abandoning", ![t].cooperative = TRUE]
    /\ UNCHANGED <<worker, scheduler, wire, pending, revoked>>

BeginSend(t) ==
    /\ jobs[t].phase = "Ready"
    /\ LET attempt == jobs[t].attempts + 1
           q == <<t, attempt>>
       IN /\ jobs' = [jobs EXCEPT ![t].phase = "Sending",
                                  ![t].attempts = attempt, ![t].response = "None"]
          /\ wire' = [wire EXCEPT ![q] = [token |-> t, payload |-> jobs[t].result]]
          /\ pending' = pending \cup {q}
    /\ UNCHANGED <<worker, scheduler, revoked>>

\* The scheduler atomically accepts a valid token once. An accepted response
\* can be lost; a client timeout is not evidence that the commit did not happen.
Commit(q, loseAcknowledgment) ==
    /\ q \in pending
    /\ ~scheduler.committed
    /\ scheduler.active = q[1]
    /\ scheduler' = [scheduler EXCEPT !.active = 0, !.committed = TRUE,
                                     !.commits = @ + 1, !.accepted = wire[q]]
    /\ jobs' = Reply(q, IF loseAcknowledgment THEN "None" ELSE "Ok")
    /\ pending' = pending \ {q}
    /\ UNCHANGED <<worker, wire, revoked>>

RejectStale(q) ==
    /\ q \in pending
    /\ (scheduler.committed \/ scheduler.active # q[1])
    /\ jobs' = Reply(q, "NotFound")
    /\ pending' = pending \ {q}
    /\ UNCHANGED <<worker, scheduler, wire, revoked>>

DropRequest(q) ==
    /\ q \in pending
    /\ pending' = pending \ {q}
    /\ UNCHANGED <<worker, scheduler, jobs, wire, revoked>>

ObserveReply(t) ==
    /\ jobs[t].phase = "Sending"
    /\ jobs[t].response \in {"Ok", "NotFound"}
    /\ jobs' = [jobs EXCEPT ![t].phase = "Done"]
    /\ UNCHANGED <<worker, scheduler, wire, pending, revoked>>

\* Requests remain deliverable after a client timeout, including after drain
\* timeout. This permits late server commits and overlapping RPC retries.
ClientTimeout(t) ==
    /\ jobs[t].phase = "Sending"
    /\ jobs[t].response = "None"
    /\ jobs' = [jobs EXCEPT ![t].phase =
          IF jobs[t].attempts < MaxCompletionAttempts THEN "RetryDelay" ELSE "Abandoning"]
    /\ worker' = [worker EXCEPT !.fault =
          @ \/ (jobs[t].attempts >= MaxCompletionAttempts)]
    /\ UNCHANGED <<scheduler, wire, pending, revoked>>

RetryReady(t) ==
    /\ jobs[t].phase = "RetryDelay"
    /\ jobs' = [jobs EXCEPT ![t].phase = "Ready"]
    /\ UNCHANGED <<worker, scheduler, wire, pending, revoked>>

ExpireToken ==
    /\ scheduler.active # 0
    /\ ~scheduler.committed
    /\ revoked' = revoked \cup {scheduler.active}
    /\ scheduler' = [scheduler EXCEPT !.active = 0]
    /\ UNCHANGED <<worker, jobs, wire, pending>>

\* A failed abandon leaves the lease to expire. NotFound needs no local retry.
AbandonJob(t, release) ==
    /\ jobs[t].phase = "Abandoning"
    /\ jobs' = [jobs EXCEPT ![t].phase = "Done"]
    /\ IF scheduler.active = t /\ release
       THEN /\ scheduler' = [scheduler EXCEPT !.active = 0]
            /\ revoked' = revoked \cup {t}
       ELSE UNCHANGED <<scheduler, revoked>>
    /\ UNCHANGED <<worker, wire, pending>>

StartDrain(reason) ==
    /\ worker.mode = "Running"
    /\ (reason # "Fault" \/ worker.fault)
    /\ worker' = [worker EXCEPT !.mode = "Draining", !.reason = reason,
                                !.drainFence = scheduler.issued,
                                !.shutdownAt =
                 IF reason = "Shutdown" THEN worker.generation ELSE @]
    /\ UNCHANGED <<scheduler, jobs, wire, pending, revoked>>

ShutdownDuringRecovery ==
    /\ worker.shutdownAt = 0
    /\ worker.mode \in {"Draining", "Reconnecting"}
    /\ worker' = [worker EXCEPT !.reason = "Shutdown",
                                !.shutdownAt = worker.generation,
                                !.mode =
                 IF worker.mode = "Reconnecting" THEN "Stopped" ELSE @,
                                !.shutdownResult =
                 IF worker.mode = "Reconnecting" THEN "Drained" ELSE @]
    /\ UNCHANGED <<scheduler, jobs, wire, pending, revoked>>

DrainComplete ==
    /\ worker.mode = "Draining"
    /\ Finished
    /\ worker' = [worker EXCEPT !.mode = AfterDrain,
                                !.shutdownResult =
                 IF worker.reason = "Shutdown" THEN "Drained" ELSE @]
    /\ UNCHANGED <<scheduler, jobs, wire, pending, revoked>>

DrainTimeout ==
    /\ worker.mode = "Draining"
    /\ ~Finished
    /\ worker' = [worker EXCEPT !.mode = AfterDrain,
                                !.shutdownResult =
                 IF worker.reason = "Shutdown" THEN "Timeout" ELSE @]
    /\ jobs' = [t \in Tokens |->
          IF jobs[t].phase \in {"Unused", "Done", "Aborted"}
          THEN jobs[t]
          ELSE [jobs[t] EXCEPT !.phase = "Aborted"]]
    /\ UNCHANGED <<scheduler, wire, pending, revoked>>

Reconnect ==
    /\ worker.mode = "Reconnecting"
    /\ worker.generation < MaxGenerations
    /\ worker.shutdownAt = 0
    /\ worker' = [worker EXCEPT !.mode = "Running", !.reason = "None",
                                !.generation = @ + 1, !.fault = FALSE,
                                !.drainFence = 0]
    /\ UNCHANGED <<scheduler, jobs, wire, pending, revoked>>

Next ==
    \/ Deliver
    \/ \E t \in Tokens, value \in Payloads : FinishHandler(t, value)
    \/ \E t \in Tokens :
           CancelCooperatively(t) \/ BeginSend(t) \/ ObserveReply(t) \/
           ClientTimeout(t) \/ RetryReady(t)
    \/ \E t \in Tokens, release \in BOOLEAN : AbandonJob(t, release)
    \/ \E q \in Requests, lose \in BOOLEAN : Commit(q, lose)
    \/ \E q \in Requests : RejectStale(q) \/ DropRequest(q)
    \/ ExpireToken
    \/ \E reason \in {"Disconnect", "Shutdown", "Fault"} : StartDrain(reason)
    \/ ShutdownDuringRecovery
    \/ DrainComplete
    \/ DrainTimeout
    \/ Reconnect

Spec == Init /\ [][Next]_vars

ResponseValues == [token : 0..MaxDeliveries, payload : Payloads \cup {"None"}]
JobValues ==
    [phase : Phases, executions : Nat, attempts : 0..(MaxCompletionAttempts + 1),
     result : Payloads \cup {"None"}, response : {"None", "Ok", "NotFound"},
     cooperative : BOOLEAN, generation : 0..MaxGenerations]

TypeOK ==
    /\ worker \in
         [mode : {"Running", "Draining", "Reconnecting", "Stopped"},
          reason : {"None", "Disconnect", "Shutdown", "Fault"},
          generation : 1..MaxGenerations, fault : BOOLEAN,
          drainFence : 0..MaxDeliveries, shutdownAt : 0..MaxGenerations,
          shutdownResult : {"None", "Drained", "Timeout"}]
    /\ scheduler \in
         [issued : 0..MaxDeliveries, active : 0..MaxDeliveries,
          committed : BOOLEAN, commits : Nat, accepted : ResponseValues]
    /\ jobs \in [Tokens -> JobValues]
    /\ wire \in [Requests -> ResponseValues]
    /\ pending \subseteq Requests
    /\ revoked \subseteq Tokens

OneExecutionPerDelivery == \A t \in Tokens : jobs[t].executions <= 1
CompletionAttemptBound ==
    \A t \in Tokens : jobs[t].attempts <= MaxCompletionAttempts

StableCompletion ==
    \A q \in Requests : WasSent(q) =>
        wire[q] = [token |-> q[1], payload |-> jobs[q[1]].result]

PendingRequestsWereSent == \A q \in pending : WasSent(q)

CooperativeCancellationDoesNotFail ==
    \A t \in Tokens : jobs[t].cooperative =>
        /\ jobs[t].result = "None"
        /\ jobs[t].attempts = 0

NoIntakeDuringDrain ==
    worker.mode # "Running" => scheduler.issued = worker.drainFence

NoReconnectAfterShutdown ==
    worker.shutdownAt # 0 =>
        /\ worker.generation = worker.shutdownAt
        /\ worker.mode \in {"Draining", "Stopped"}

AtMostOneCommit == scheduler.commits <= 1

CommitHasValidRequest ==
    /\ (scheduler.committed <=> (scheduler.commits = 1))
    /\ (scheduler.committed =>
        /\ scheduler.active = 0
        /\ scheduler.accepted.token \notin revoked
        /\ \E q \in Requests : WasSent(q) /\ wire[q] = scheduler.accepted)

TokenOwnership ==
    /\ scheduler.active <= scheduler.issued
    /\ (scheduler.active = 0 \/ scheduler.active \notin revoked)
    /\ \A t \in Tokens :
           (jobs[t].executions = 0) <=> (t > scheduler.issued)
=============================================================================
