------------------------- MODULE RetryConformance -------------------------
EXTENDS RetryCancellation, TLC, Json

\* Export observations from TLC itself, not a second implementation of retries.
ExportConformance ==
    IF ~recovering /\ ~restarted
    THEN \A t \in Tasks :
        PrintT("RETRY_CONFORMANCE " \o ToJson(
            [max_attempts |-> MaxAttempts,
             history |-> history[t],
             emitted |-> Emitted(local[t]),
             result |-> local[t].result]))
    ELSE TRUE
=============================================================================
