---------------------- MODULE ConsumerHandlerDrain ----------------------
EXTENDS Naturals, Sequences, FiniteSets

\* Formal model of Consumer message execution lifecycle:
\* - handler concurrency + FIFO handlerQueue + pre-handler queueing
\* - async onDiscard (occupies activeHandlers slot, FIN on resolve, REQ on reject)
\* - Message idempotency (at most one FIN/REQ, no TOUCH after response or timeout)
\* - autoTouch timer lifecycle + disableAutoResponse() + manual finish/requeue
\* - CLS -> in-transit arrival -> CLOSE_WAIT -> graceful stop() drain

CONSTANTS
  Msgs,        \* Bounded set of message IDs, e.g. {"m1", "m2", "m3"}
  Concurrency  \* Handler concurrency limit, e.g. 1 or 2

VARIABLES
  hasHandler,        \* BOOLEAN: whether consumer.handle() is registered
  clsSent,           \* BOOLEAN: CLS sent to nsqd
  closeWait,         \* BOOLEAN: CLOSE_WAIT received (no more messages can arrive)
  stopping,          \* BOOLEAN: consumer.stop() initiated
  stopped,           \* BOOLEAN: consumer.stop() completed
  forcedAbort,       \* BOOLEAN: stop({ signal }) aborted drain early
  activeHandlers,    \* Nat: currently running handlers + async onDiscard callbacks
  handlerSlots,      \* Nat: currently running normal (non-discard) handlers <= Concurrency
  discardSlots,      \* Nat: currently running async onDiscard callbacks <= Concurrency
  handlerQueue,      \* Seq(Msgs): FIFO queue of pending non-discard messages
  discardQueue,      \* Seq(Msgs): FIFO queue of pending onDiscard messages

  \* Per-message state
  msgPhase,          \* [Msgs -> {"unseen", "queued", "running", "discard_queued", "discarding", "done"}]
  finCount,          \* [Msgs -> 0..2]: number of FIN commands emitted
  reqCount,          \* [Msgs -> 0..2]: number of REQ commands emitted
  responded,         \* [Msgs -> BOOLEAN]: msg.#responded flag
  timedOut,          \* [Msgs -> BOOLEAN]: msg.#timedOut flag
  autoRespDisabled,  \* [Msgs -> BOOLEAN]: msg.disableAutoResponse() called
  autoTouchActive,   \* [Msgs -> BOOLEAN]: autoTouch interval timer active

  \* Safety violation counters (must always remain 0)
  touchAfterResp,    \* Nat
  touchAfterTimeout  \* Nat

vars == <<hasHandler, clsSent, closeWait, stopping, stopped, forcedAbort, activeHandlers,
          handlerSlots, discardSlots, handlerQueue, discardQueue, msgPhase, finCount,
          reqCount, responded, timedOut, autoRespDisabled, autoTouchActive,
          touchAfterResp, touchAfterTimeout>>

Init ==
  /\ hasHandler \in BOOLEAN
  /\ clsSent = FALSE
  /\ closeWait = FALSE
  /\ stopping = FALSE
  /\ stopped = FALSE
  /\ forcedAbort = FALSE
  /\ activeHandlers = 0
  /\ handlerSlots = 0
  /\ discardSlots = 0
  /\ handlerQueue = <<>>
  /\ discardQueue = <<>>
  /\ msgPhase = [m \in Msgs |-> "unseen"]
  /\ finCount = [m \in Msgs |-> 0]
  /\ reqCount = [m \in Msgs |-> 0]
  /\ responded = [m \in Msgs |-> FALSE]
  /\ timedOut = [m \in Msgs |-> FALSE]
  /\ autoRespDisabled = [m \in Msgs |-> FALSE]
  /\ autoTouchActive = [m \in Msgs |-> FALSE]
  /\ touchAfterResp = 0
  /\ touchAfterTimeout = 0

\* Attach handler (may happen after messages were already queued; pumps up to Concurrency)
AttachHandler ==
  /\ ~hasHandler /\ ~stopping /\ ~stopped
  /\ hasHandler' = TRUE
  /\ LET nPump == IF Len(handlerQueue) < Concurrency THEN Len(handlerQueue) ELSE Concurrency
         pumped == {handlerQueue[i] : i \in 1..nPump}
     IN /\ handlerQueue' = SubSeq(handlerQueue, nPump + 1, Len(handlerQueue))
        /\ handlerSlots' = handlerSlots + nPump
        /\ activeHandlers' = activeHandlers + nPump
        /\ msgPhase' = [m \in Msgs |-> IF m \in pumped THEN "running" ELSE msgPhase[m]]
        /\ autoTouchActive' = [m \in Msgs |-> IF m \in pumped THEN TRUE ELSE autoTouchActive[m]]
  /\ UNCHANGED <<clsSent, closeWait, stopping, stopped, forcedAbort, discardSlots,
                 discardQueue, finCount, reqCount, responded, timedOut, autoRespDisabled,
                 touchAfterResp, touchAfterTimeout>>

\* Receive a normal message (attempts <= maxAttempts); may arrive even after clsSent until closeWait!
ReceiveNormal(m) ==
  /\ ~closeWait /\ ~stopped
  /\ msgPhase[m] = "unseen"
  /\ IF hasHandler /\ handlerSlots < Concurrency /\ Len(handlerQueue) = 0 THEN
       /\ handlerSlots' = handlerSlots + 1
       /\ activeHandlers' = activeHandlers + 1
       /\ msgPhase' = [msgPhase EXCEPT ![m] = "running"]
       /\ autoTouchActive' = [autoTouchActive EXCEPT ![m] = TRUE]
       /\ UNCHANGED handlerQueue
     ELSE
       /\ handlerQueue' = Append(handlerQueue, m)
       /\ msgPhase' = [msgPhase EXCEPT ![m] = "queued"]
       /\ UNCHANGED <<handlerSlots, activeHandlers, autoTouchActive>>
  /\ UNCHANGED <<hasHandler, clsSent, closeWait, stopping, stopped, forcedAbort,
                 discardSlots, discardQueue, finCount, reqCount, responded, timedOut,
                 autoRespDisabled, touchAfterResp, touchAfterTimeout>>

\* Receive a message exceeding maxAttempts -> bounded async onDiscard (<= Concurrency) + FIFO discardQueue
ReceiveDiscard(m) ==
  /\ ~closeWait /\ ~stopped
  /\ msgPhase[m] = "unseen"
  /\ IF discardSlots < Concurrency /\ Len(discardQueue) = 0 THEN
       /\ discardSlots' = discardSlots + 1
       /\ activeHandlers' = activeHandlers + 1
       /\ msgPhase' = [msgPhase EXCEPT ![m] = "discarding"]
       /\ UNCHANGED discardQueue
     ELSE
       /\ discardQueue' = Append(discardQueue, m)
       /\ msgPhase' = [msgPhase EXCEPT ![m] = "discard_queued"]
       /\ UNCHANGED <<discardSlots, activeHandlers>>
  /\ UNCHANGED <<hasHandler, clsSent, closeWait, stopping, stopped, forcedAbort,
                 handlerSlots, handlerQueue, finCount, reqCount, responded, timedOut,
                 autoRespDisabled, autoTouchActive, touchAfterResp, touchAfterTimeout>>

\* Handler calls msg.disableAutoResponse()
DisableAutoResponse(m) ==
  /\ msgPhase[m] = "running"
  /\ ~autoRespDisabled[m]
  /\ autoRespDisabled' = [autoRespDisabled EXCEPT ![m] = TRUE]
  /\ UNCHANGED <<hasHandler, clsSent, closeWait, stopping, stopped, forcedAbort,
                 activeHandlers, handlerSlots, discardSlots, handlerQueue, discardQueue,
                 msgPhase, finCount, reqCount, responded, timedOut, autoTouchActive,
                 touchAfterResp, touchAfterTimeout>>

\* Handler or onDiscard manually calls msg.finish() (idempotent)
ManualFinish(m) ==
  /\ msgPhase[m] \in {"running", "discarding"}
  /\ ~responded[m]
  /\ responded' = [responded EXCEPT ![m] = TRUE]
  /\ finCount' = [finCount EXCEPT ![m] = @ + 1]
  /\ UNCHANGED <<hasHandler, clsSent, closeWait, stopping, stopped, forcedAbort,
                 activeHandlers, handlerSlots, discardSlots, handlerQueue, discardQueue,
                 msgPhase, reqCount, timedOut, autoRespDisabled, autoTouchActive,
                 touchAfterResp, touchAfterTimeout>>

\* Handler or onDiscard manually calls msg.requeue() (idempotent)
ManualRequeue(m) ==
  /\ msgPhase[m] \in {"running", "discarding"}
  /\ ~responded[m]
  /\ responded' = [responded EXCEPT ![m] = TRUE]
  /\ reqCount' = [reqCount EXCEPT ![m] = @ + 1]
  /\ UNCHANGED <<hasHandler, clsSent, closeWait, stopping, stopped, forcedAbort,
                 activeHandlers, handlerSlots, discardSlots, handlerQueue, discardQueue,
                 msgPhase, finCount, timedOut, autoRespDisabled, autoTouchActive,
                 touchAfterResp, touchAfterTimeout>>

\* Message soft/hard deadline expires while running
MsgTimesOut(m) ==
  /\ msgPhase[m] = "running"
  /\ ~responded[m] /\ ~timedOut[m]
  /\ timedOut' = [timedOut EXCEPT ![m] = TRUE]
  /\ UNCHANGED <<hasHandler, clsSent, closeWait, stopping, stopped, forcedAbort,
                 activeHandlers, handlerSlots, discardSlots, handlerQueue, discardQueue,
                 msgPhase, finCount, reqCount, responded, autoRespDisabled, autoTouchActive,
                 touchAfterResp, touchAfterTimeout>>

\* autoTouch interval tick fires for running message m
AutoTouchTick(m) ==
  /\ autoTouchActive[m]
  /\ IF responded[m] \/ timedOut[m] \/ clsSent \/ stopping \/ stopped THEN
       \* Guard stops timer without emitting TOUCH
       /\ autoTouchActive' = [autoTouchActive EXCEPT ![m] = FALSE]
       /\ UNCHANGED <<touchAfterResp, touchAfterTimeout>>
     ELSE
       \* Emit TOUCH; check guards did not allow touch after response or timeout
       /\ touchAfterResp' = IF responded[m] THEN touchAfterResp + 1 ELSE touchAfterResp
       /\ touchAfterTimeout' = IF timedOut[m] THEN touchAfterTimeout + 1 ELSE touchAfterTimeout
       /\ UNCHANGED autoTouchActive
  /\ UNCHANGED <<hasHandler, clsSent, closeWait, stopping, stopped, forcedAbort,
                 activeHandlers, handlerSlots, discardSlots, handlerQueue, discardQueue,
                 msgPhase, finCount, reqCount, responded, timedOut, autoRespDisabled>>

\* Normal handler resolves -> auto-FIN unless already responded or auto-response disabled
HandlerResolve(m) ==
  /\ msgPhase[m] = "running"
  /\ LET doFin == ~responded[m] /\ ~autoRespDisabled[m]
         nextFin == IF doFin THEN [finCount EXCEPT ![m] = @ + 1] ELSE finCount
         nextResp == IF doFin THEN [responded EXCEPT ![m] = TRUE] ELSE responded
     IN /\ finCount' = nextFin
        /\ reqCount' = reqCount
        /\ responded' = nextResp
        /\ IF hasHandler /\ Len(handlerQueue) > 0 THEN
             LET nxt == Head(handlerQueue)
             IN /\ handlerQueue' = Tail(handlerQueue)
                /\ msgPhase' = [msgPhase EXCEPT ![m] = "done", ![nxt] = "running"]
                /\ autoTouchActive' = [autoTouchActive EXCEPT ![m] = FALSE, ![nxt] = TRUE]
                /\ UNCHANGED <<activeHandlers, handlerSlots>>
           ELSE
             /\ msgPhase' = [msgPhase EXCEPT ![m] = "done"]
             /\ autoTouchActive' = [autoTouchActive EXCEPT ![m] = FALSE]
             /\ activeHandlers' = activeHandlers - 1
             /\ handlerSlots' = handlerSlots - 1
             /\ UNCHANGED handlerQueue
  /\ UNCHANGED <<hasHandler, clsSent, closeWait, stopping, stopped, forcedAbort,
                 discardSlots, discardQueue, timedOut, autoRespDisabled,
                 touchAfterResp, touchAfterTimeout>>

\* Normal handler throws -> auto-REQ unless already responded or auto-response disabled
HandlerReject(m) ==
  /\ msgPhase[m] = "running"
  /\ LET doReq == ~responded[m] /\ ~autoRespDisabled[m]
         nextReq == IF doReq THEN [reqCount EXCEPT ![m] = @ + 1] ELSE reqCount
         nextResp == IF doReq THEN [responded EXCEPT ![m] = TRUE] ELSE responded
     IN /\ finCount' = finCount
        /\ reqCount' = nextReq
        /\ responded' = nextResp
        /\ IF hasHandler /\ Len(handlerQueue) > 0 THEN
             LET nxt == Head(handlerQueue)
             IN /\ handlerQueue' = Tail(handlerQueue)
                /\ msgPhase' = [msgPhase EXCEPT ![m] = "done", ![nxt] = "running"]
                /\ autoTouchActive' = [autoTouchActive EXCEPT ![m] = FALSE, ![nxt] = TRUE]
                /\ UNCHANGED <<activeHandlers, handlerSlots>>
           ELSE
             /\ msgPhase' = [msgPhase EXCEPT ![m] = "done"]
             /\ autoTouchActive' = [autoTouchActive EXCEPT ![m] = FALSE]
             /\ activeHandlers' = activeHandlers - 1
             /\ handlerSlots' = handlerSlots - 1
             /\ UNCHANGED handlerQueue
  /\ UNCHANGED <<hasHandler, clsSent, closeWait, stopping, stopped, forcedAbort,
                 discardSlots, discardQueue, timedOut, autoRespDisabled,
                 touchAfterResp, touchAfterTimeout>>

\* Async onDiscard resolves -> auto-FIN unless already responded; pumps discardQueue!
DiscardResolve(m) ==
  /\ msgPhase[m] = "discarding"
  /\ LET doFin == ~responded[m]
     IN /\ finCount' = IF doFin THEN [finCount EXCEPT ![m] = @ + 1] ELSE finCount
        /\ responded' = IF doFin THEN [responded EXCEPT ![m] = TRUE] ELSE responded
        /\ IF Len(discardQueue) > 0 THEN
             LET nxt == Head(discardQueue)
             IN /\ discardQueue' = Tail(discardQueue)
                /\ msgPhase' = [msgPhase EXCEPT ![m] = "done", ![nxt] = "discarding"]
                /\ UNCHANGED <<activeHandlers, discardSlots>>
           ELSE
             /\ msgPhase' = [msgPhase EXCEPT ![m] = "done"]
             /\ activeHandlers' = activeHandlers - 1
             /\ discardSlots' = discardSlots - 1
             /\ UNCHANGED discardQueue
  /\ UNCHANGED <<hasHandler, clsSent, closeWait, stopping, stopped, forcedAbort,
                 handlerSlots, handlerQueue, reqCount, timedOut, autoRespDisabled,
                 autoTouchActive, touchAfterResp, touchAfterTimeout>>

\* Async onDiscard rejects -> auto-REQ unless already responded; pumps discardQueue!
DiscardReject(m) ==
  /\ msgPhase[m] = "discarding"
  /\ LET doReq == ~responded[m]
     IN /\ reqCount' = IF doReq THEN [reqCount EXCEPT ![m] = @ + 1] ELSE reqCount
        /\ responded' = IF doReq THEN [responded EXCEPT ![m] = TRUE] ELSE responded
        /\ IF Len(discardQueue) > 0 THEN
             LET nxt == Head(discardQueue)
             IN /\ discardQueue' = Tail(discardQueue)
                /\ msgPhase' = [msgPhase EXCEPT ![m] = "done", ![nxt] = "discarding"]
                /\ UNCHANGED <<activeHandlers, discardSlots>>
           ELSE
             /\ msgPhase' = [msgPhase EXCEPT ![m] = "done"]
             /\ activeHandlers' = activeHandlers - 1
             /\ discardSlots' = discardSlots - 1
             /\ UNCHANGED discardQueue
  /\ UNCHANGED <<hasHandler, clsSent, closeWait, stopping, stopped, forcedAbort,
                 handlerSlots, handlerQueue, finCount, timedOut, autoRespDisabled,
                 autoTouchActive, touchAfterResp, touchAfterTimeout>>

\* stop() begins: sends CLS (note: messages already on the wire may arrive until CloseWait!)
BeginStop ==
  /\ ~stopping /\ ~stopped
  /\ stopping' = TRUE
  /\ clsSent' = TRUE
  /\ UNCHANGED <<hasHandler, closeWait, stopped, forcedAbort, activeHandlers, handlerSlots,
                 discardSlots, handlerQueue, discardQueue, msgPhase, finCount, reqCount,
                 responded, timedOut, autoRespDisabled, autoTouchActive,
                 touchAfterResp, touchAfterTimeout>>

\* Server acknowledges CLS with CLOSE_WAIT: no more messages will arrive
ReceiveCloseWait ==
  /\ clsSent /\ ~closeWait /\ ~stopped
  /\ closeWait' = TRUE
  /\ UNCHANGED <<hasHandler, clsSent, stopping, stopped, forcedAbort, activeHandlers,
                 handlerSlots, discardSlots, handlerQueue, discardQueue, msgPhase,
                 finCount, reqCount, responded, timedOut, autoRespDisabled,
                 autoTouchActive, touchAfterResp, touchAfterTimeout>>

\* stop({ signal }) external abort forces immediate stop even if handlers/discards are still running
ForceAbortStop ==
  /\ stopping /\ closeWait /\ ~stopped
  /\ (activeHandlers > 0 \/ Len(discardQueue) > 0 \/ (hasHandler /\ Len(handlerQueue) > 0))
  /\ forcedAbort' = TRUE
  /\ stopped' = TRUE
  /\ autoTouchActive' = [m \in Msgs |-> FALSE]
  /\ UNCHANGED <<hasHandler, clsSent, closeWait, stopping, activeHandlers, handlerSlots,
                 discardSlots, handlerQueue, discardQueue, msgPhase, finCount, reqCount,
                 responded, timedOut, autoRespDisabled, touchAfterResp, touchAfterTimeout>>

\* stop() finishes draining once CLOSE_WAIT arrived and all active/runnable work finished.
CompleteStop ==
  /\ stopping /\ closeWait /\ ~stopped
  /\ activeHandlers = 0
  /\ Len(discardQueue) = 0
  /\ (~hasHandler \/ Len(handlerQueue) = 0)
  /\ stopped' = TRUE
  /\ autoTouchActive' = [m \in Msgs |-> FALSE]
  /\ UNCHANGED <<hasHandler, clsSent, closeWait, stopping, forcedAbort, activeHandlers,
                 handlerSlots, discardSlots, handlerQueue, discardQueue, msgPhase,
                 finCount, reqCount, responded, timedOut, autoRespDisabled,
                 touchAfterResp, touchAfterTimeout>>

Next ==
  \/ AttachHandler
  \/ \E m \in Msgs : ReceiveNormal(m)
  \/ \E m \in Msgs : ReceiveDiscard(m)
  \/ \E m \in Msgs : DisableAutoResponse(m)
  \/ \E m \in Msgs : ManualFinish(m)
  \/ \E m \in Msgs : ManualRequeue(m)
  \/ \E m \in Msgs : MsgTimesOut(m)
  \/ \E m \in Msgs : AutoTouchTick(m)
  \/ \E m \in Msgs : HandlerResolve(m)
  \/ \E m \in Msgs : HandlerReject(m)
  \/ \E m \in Msgs : DiscardResolve(m)
  \/ \E m \in Msgs : DiscardReject(m)
  \/ BeginStop
  \/ ReceiveCloseWait
  \/ ForceAbortStop
  \/ CompleteStop

Fairness ==
  /\ WF_vars(ReceiveCloseWait)
  /\ WF_vars(CompleteStop)
  /\ \A m \in Msgs : WF_vars(HandlerResolve(m) \/ HandlerReject(m))
  /\ \A m \in Msgs : WF_vars(DiscardResolve(m) \/ DiscardReject(m))

Spec == Init /\ [][Next]_vars /\ Fairness

\* ======================== SAFETY INVARIANTS ========================

TypeOK ==
  /\ hasHandler \in BOOLEAN
  /\ clsSent \in BOOLEAN
  /\ closeWait \in BOOLEAN
  /\ stopping \in BOOLEAN
  /\ stopped \in BOOLEAN
  /\ forcedAbort \in BOOLEAN
  /\ activeHandlers \in 0..Cardinality(Msgs)
  /\ handlerSlots \in 0..Concurrency
  /\ discardSlots \in 0..Concurrency
  /\ Len(handlerQueue) <= Cardinality(Msgs)
  /\ Len(discardQueue) <= Cardinality(Msgs)
  /\ \A m \in Msgs : msgPhase[m] \in {"unseen", "queued", "running", "discard_queued", "discarding", "done"}
  /\ \A m \in Msgs : finCount[m] \in 0..2
  /\ \A m \in Msgs : reqCount[m] \in 0..2
  /\ \A m \in Msgs : responded[m] \in BOOLEAN
  /\ \A m \in Msgs : timedOut[m] \in BOOLEAN
  /\ \A m \in Msgs : autoRespDisabled[m] \in BOOLEAN
  /\ \A m \in Msgs : autoTouchActive[m] \in BOOLEAN

\* Idempotency: at most ONE terminal response (FIN or REQ) per message
AtMostOneTerminalResponse ==
  \A m \in Msgs : finCount[m] + reqCount[m] <= 1

\* Never emit TOUCH after a message has responded or timed out
NoInvalidTouch ==
  touchAfterResp = 0 /\ touchAfterTimeout = 0

\* Running non-discard handlers AND running onDiscard callbacks each stay <= Concurrency
ConcurrencyBounded ==
  handlerSlots <= Concurrency /\ discardSlots <= Concurrency

\* activeHandlers matches exact count of running + discarding messages (never leaks!)
ActiveHandlersExact ==
  activeHandlers = Cardinality({m \in Msgs : msgPhase[m] \in {"running", "discarding"}})

\* Gracefully stopped consumer (without forced signal abort) has drained all active work & queues
StoppedClean ==
  (stopped /\ ~forcedAbort) =>
    /\ activeHandlers = 0
    /\ handlerSlots = 0
    /\ discardSlots = 0
    /\ Len(discardQueue) = 0
    /\ (~hasHandler \/ Len(handlerQueue) = 0)
    /\ \A m \in Msgs : ~autoTouchActive[m]

\* ======================== LIVENESS PROPERTIES ========================

\* stop() ALWAYS drains and terminates (even with async onDiscard, queued pre-handler msgs, or in-transit CLS msgs)
StopAlwaysDrains ==
  stopping ~> stopped

=============================================================================
