------------------------ MODULE ProducerLifecycle ------------------------
EXTENDS Naturals, Sequences, FiniteSets

\* Formal model of Producer lazy single-flight connect, pipelined FIFO PUB/MPUB/DPUB,
\* interleaved _heartbeat_ frames, fatal vs non-fatal errors, disconnect/reconnect,
\* flush(), stop({ drain }), and ProducerPool failover across multiple nsqd nodes.

CONSTANTS
  Nodes,        \* Set of nsqd producer nodes, e.g. {"p1", "p2"}
  Calls,        \* Bounded set of publish call IDs, e.g. {"m1", "m2"}
  MaxAttempts   \* ProducerPool maxAttempts, e.g. 2

VARIABLES
  \* Per-producer connection state
  connPhase,      \* [Nodes -> {"idle", "connecting", "ready", "closed"}]
  draining,       \* [Nodes -> BOOLEAN]: stop({ drain: true }) waiting for flush
  stopped,        \* [Nodes -> BOOLEAN]: producer permanently stopped
  stopping,       \* [Nodes -> BOOLEAN]: stop() invoked (even while connecting/draining)
  inFlightCount,  \* [Nodes -> 0..Cardinality(Calls)]: #inFlightPublishes counter
  pipeQueue,      \* [Nodes -> Seq(Calls)]: FIFO pending pipelined commands on wire
  flushWaiters,   \* [Nodes -> BOOLEAN]: at least one flush() caller waiting
  cooling,        \* SUBSET Nodes: ProducerPool unhealthy cooldown set

  \* Per-publish call state (ProducerPool round-robin failover)
  callState,      \* [Calls -> {"init", "awaiting_conn", "pipelined", "resolved", "rejected"}]
  callNode,       \* [Calls -> Nodes \cup {"none"}]
  callAttempts,   \* [Calls -> 0..MaxAttempts]
  triedNodes,     \* [Calls -> SUBSET Nodes]
  committed,      \* [Calls -> 0..MaxAttempts]: nodes that accepted call (models at-least-once duplicates)

  \* Protocol / safety tracking
  writesAfterStop \* Nat: must always stay 0 (no wire writes after stop() completes)

vars == <<connPhase, draining, stopped, stopping, inFlightCount, pipeQueue,
          flushWaiters, cooling, callState, callNode, callAttempts, triedNodes,
          committed, writesAfterStop>>

Init ==
  /\ connPhase = [n \in Nodes |-> "idle"]
  /\ draining = [n \in Nodes |-> FALSE]
  /\ stopped = [n \in Nodes |-> FALSE]
  /\ stopping = [n \in Nodes |-> FALSE]
  /\ inFlightCount = [n \in Nodes |-> 0]
  /\ pipeQueue = [n \in Nodes |-> <<>>]
  /\ flushWaiters = [n \in Nodes |-> FALSE]
  /\ cooling = {}
  /\ callState = [m \in Calls |-> "init"]
  /\ callNode = [m \in Calls |-> "none"]
  /\ callAttempts = [m \in Calls |-> 0]
  /\ triedNodes = [m \in Calls |-> {}]
  /\ committed = [m \in Calls |-> 0]
  /\ writesAfterStop = 0

\* Helper: check whether call m appears in sequence s
InSeq(s, m) == \E i \in 1..Len(s) : s[i] = m

\* Pool picks an untried node (preferring healthy non-cooling nodes first!) and starts a publish attempt
StartPublish(m, n) ==
  /\ callState[m] = "init"
  /\ callAttempts[m] < MaxAttempts
  /\ n \notin triedNodes[m]
  \* Prefer healthy (non-cooling) untried nodes first when any exist
  /\ LET untriedHealthy == (Nodes \ triedNodes[m]) \ cooling
     IN (untriedHealthy # {} => n \in untriedHealthy)
  /\ IF stopped[n] \/ draining[n] THEN
       \* Producer immediately rejects with ERR_NSQ_CLOSED; pool marks node cooling & may retry another node
       LET nextAttempts == callAttempts[m] + 1
           nextTried == triedNodes[m] \cup {n}
       IN /\ callAttempts' = [callAttempts EXCEPT ![m] = nextAttempts]
          /\ triedNodes' = [triedNodes EXCEPT ![m] = nextTried]
          /\ cooling' = cooling \cup {n}
          /\ callState' = [callState EXCEPT ![m] =
                IF nextAttempts >= MaxAttempts \/ nextTried = Nodes
                THEN "rejected" ELSE "init"]
          /\ UNCHANGED <<connPhase, draining, stopped, stopping, inFlightCount,
                         pipeQueue, flushWaiters, callNode, committed, writesAfterStop>>
     ELSE
       \* Accepted by producer n: increment inFlightCount; trigger lazy connect if idle
       /\ inFlightCount' = [inFlightCount EXCEPT ![n] = @ + 1]
       /\ callAttempts' = [callAttempts EXCEPT ![m] = @ + 1]
       /\ triedNodes' = [triedNodes EXCEPT ![m] = @ \cup {n}]
       /\ callNode' = [callNode EXCEPT ![m] = n]
       /\ IF connPhase[n] = "ready" THEN
            /\ callState' = [callState EXCEPT ![m] = "pipelined"]
            /\ pipeQueue' = [pipeQueue EXCEPT ![n] = Append(@, m)]
            /\ UNCHANGED connPhase
          ELSE
            \* Either already connecting (single-flight) or start connecting now
            /\ callState' = [callState EXCEPT ![m] = "awaiting_conn"]
            /\ connPhase' = [connPhase EXCEPT ![n] = "connecting"]
            /\ UNCHANGED pipeQueue
       /\ UNCHANGED <<draining, stopped, stopping, flushWaiters, cooling, committed, writesAfterStop>>

\* Unhealthy cooldown timer expires on node n
ExpireCooldown(n) ==
  /\ n \in cooling
  /\ cooling' = cooling \ {n}
  /\ UNCHANGED <<connPhase, draining, stopped, stopping, inFlightCount, pipeQueue,
                 flushWaiters, callState, callNode, callAttempts, triedNodes,
                 committed, writesAfterStop>>

\* Single-flight lazy connect succeeds on producer n
ConnectSucceeds(n) ==
  /\ connPhase[n] = "connecting"
  /\ IF stopped[n] THEN
       \* Producer was stopped mid-connect: close immediately and fail awaiting calls
       /\ connPhase' = [connPhase EXCEPT ![n] = "closed"]
       /\ LET waiting == {m \in Calls : callState[m] = "awaiting_conn" /\ callNode[m] = n}
          IN /\ inFlightCount' = [inFlightCount EXCEPT ![n] = @ - Cardinality(waiting)]
             /\ callState' = [m \in Calls |->
                  IF m \in waiting THEN
                    IF callAttempts[m] >= MaxAttempts \/ triedNodes[m] = Nodes
                    THEN "rejected" ELSE "init"
                  ELSE callState[m]]
             /\ callNode' = [m \in Calls |-> IF m \in waiting THEN "none" ELSE callNode[m]]
             /\ flushWaiters' = [flushWaiters EXCEPT ![n] =
                  IF inFlightCount[n] - Cardinality(waiting) = 0 THEN FALSE ELSE @]
       /\ UNCHANGED <<draining, stopped, stopping, pipeQueue, cooling, callAttempts,
                      triedNodes, committed, writesAfterStop>>
     ELSE
       /\ connPhase' = [connPhase EXCEPT ![n] = "ready"]
       /\ UNCHANGED <<draining, stopped, stopping, inFlightCount, pipeQueue,
                      flushWaiters, cooling, callState, callNode, callAttempts, triedNodes,
                      committed, writesAfterStop>>

\* Single-flight lazy connect fails (dial/handshake error or aborted by stop)
ConnectFails(n) ==
  /\ connPhase[n] = "connecting"
  /\ connPhase' = [connPhase EXCEPT ![n] = IF stopped[n] THEN "closed" ELSE "idle"]
  /\ cooling' = cooling \cup {n}
  /\ LET waiting == {m \in Calls : callState[m] = "awaiting_conn" /\ callNode[m] = n}
     IN /\ inFlightCount' = [inFlightCount EXCEPT ![n] = @ - Cardinality(waiting)]
        /\ callState' = [m \in Calls |->
             IF m \in waiting THEN
               IF callAttempts[m] >= MaxAttempts \/ triedNodes[m] = Nodes
               THEN "rejected" ELSE "init"
             ELSE callState[m]]
        /\ callNode' = [m \in Calls |-> IF m \in waiting THEN "none" ELSE callNode[m]]
        /\ flushWaiters' = [flushWaiters EXCEPT ![n] =
             IF inFlightCount[n] - Cardinality(waiting) = 0 THEN FALSE ELSE @]
  /\ UNCHANGED <<draining, stopped, stopping, pipeQueue, callAttempts,
                 triedNodes, committed, writesAfterStop>>

\* A call waiting on lazy connect writes its PUB command once connPhase = "ready"
SendAfterConnect(m, n) ==
  /\ callState[m] = "awaiting_conn"
  /\ callNode[m] = n
  /\ connPhase[n] = "ready"
  /\ IF stopped[n] THEN
       \* Safety check: must never write after stopped
       /\ writesAfterStop' = writesAfterStop + 1
       /\ UNCHANGED <<connPhase, draining, stopped, stopping, inFlightCount,
                      pipeQueue, flushWaiters, cooling, callState, callNode,
                      callAttempts, triedNodes, committed>>
     ELSE
       /\ callState' = [callState EXCEPT ![m] = "pipelined"]
       /\ pipeQueue' = [pipeQueue EXCEPT ![n] = Append(@, m)]
       /\ UNCHANGED <<connPhase, draining, stopped, stopping, inFlightCount,
                      flushWaiters, cooling, callNode, callAttempts, triedNodes,
                      committed, writesAfterStop>>

\* Server replies OK to the HEAD of pipeQueue[n] (strict FIFO); clears cooldown on n
ServerReplyOk(n) ==
  /\ connPhase[n] = "ready"
  /\ Len(pipeQueue[n]) > 0
  /\ LET head == Head(pipeQueue[n])
         nextInf == inFlightCount[n] - 1
     IN /\ pipeQueue' = [pipeQueue EXCEPT ![n] = Tail(@)]
        /\ inFlightCount' = [inFlightCount EXCEPT ![n] = nextInf]
        /\ callState' = [callState EXCEPT ![head] = "resolved"]
        /\ callNode' = [callNode EXCEPT ![head] = "none"]
        /\ committed' = [committed EXCEPT ![head] = IF @ < MaxAttempts THEN @ + 1 ELSE @]
        /\ cooling' = cooling \ {n}
        /\ flushWaiters' = [flushWaiters EXCEPT ![n] = IF nextInf = 0 THEN FALSE ELSE @]
  /\ UNCHANGED <<connPhase, draining, stopped, stopping, callAttempts,
                 triedNodes, writesAfterStop>>

\* Server replies with a fatal retryable error (e.g. E_PUB_FAILED) to HEAD:
\* Matches real nsqd & conn.ts: closes socket immediately, fails all remaining pipelined calls
\* on node n, cools down node n, and lets ProducerPool retry on another healthy node!
ServerReplyFatalRetryableError(n) ==
  /\ connPhase[n] = "ready"
  /\ Len(pipeQueue[n]) > 0
  /\ connPhase' = [connPhase EXCEPT ![n] = IF stopped[n] THEN "closed" ELSE "idle"]
  /\ cooling' = cooling \cup {n}
  /\ LET affected == {m \in Calls : callNode[m] = n /\ callState[m] \in {"awaiting_conn", "pipelined"}}
         nextInf == inFlightCount[n] - Cardinality(affected)
     IN /\ pipeQueue' = [pipeQueue EXCEPT ![n] = <<>>]
        /\ inFlightCount' = [inFlightCount EXCEPT ![n] = nextInf]
        /\ callState' = [m \in Calls |->
             IF m \in affected THEN
               IF callAttempts[m] >= MaxAttempts \/ triedNodes[m] = Nodes
               THEN "rejected" ELSE "init"
             ELSE callState[m]]
        /\ callNode' = [m \in Calls |-> IF m \in affected THEN "none" ELSE callNode[m]]
        /\ flushWaiters' = [flushWaiters EXCEPT ![n] = IF nextInf = 0 THEN FALSE ELSE @]
  /\ UNCHANGED <<draining, stopped, stopping, callAttempts, triedNodes, committed, writesAfterStop>>

\* Server replies with a fatal NON-retryable error (e.g. E_BAD_MESSAGE / E_UNAUTHORIZED) to HEAD:
\* Rejects HEAD permanently without burning pool retries or cooling healthy nodes, AND closes socket
\* immediately (failing any innocent trailing pipelined calls with retryable ERR_NSQ_CLOSED)!
ServerReplyFatalNonRetryableError(n) ==
  /\ connPhase[n] = "ready"
  /\ Len(pipeQueue[n]) > 0
  /\ connPhase' = [connPhase EXCEPT ![n] = IF stopped[n] THEN "closed" ELSE "idle"]
  /\ LET head == Head(pipeQueue[n])
         others == {m \in Calls : m # head /\ callNode[m] = n /\ callState[m] \in {"awaiting_conn", "pipelined"}}
         affected == others \cup {head}
         nextInf == inFlightCount[n] - Cardinality(affected)
     IN /\ pipeQueue' = [pipeQueue EXCEPT ![n] = <<>>]
        /\ inFlightCount' = [inFlightCount EXCEPT ![n] = nextInf]
        /\ callState' = [m \in Calls |->
             IF m = head THEN "rejected"
             ELSE IF m \in others THEN
               IF callAttempts[m] >= MaxAttempts \/ triedNodes[m] = Nodes
               THEN "rejected" ELSE "init"
             ELSE callState[m]]
        /\ callNode' = [m \in Calls |-> IF m \in affected THEN "none" ELSE callNode[m]]
        /\ flushWaiters' = [flushWaiters EXCEPT ![n] = IF nextInf = 0 THEN FALSE ELSE @]
  /\ UNCHANGED <<draining, stopped, stopping, cooling, callAttempts, triedNodes, committed, writesAfterStop>>

\* Interleaved _heartbeat_ frame while pipelining (must not disturb pipeQueue)
ServerHeartbeat(n) ==
  /\ connPhase[n] = "ready"
  /\ UNCHANGED vars

\* Write timeout on a backpressured pipelined write: MUST close the socket and fail
\* all in-flight calls on node n so partially buffered TCP bytes cannot desync FIFO responses.
WriteTimeout(n) ==
  /\ connPhase[n] = "ready"
  /\ Len(pipeQueue[n]) > 0
  /\ connPhase' = [connPhase EXCEPT ![n] = IF stopped[n] THEN "closed" ELSE "idle"]
  /\ cooling' = cooling \cup {n}
  /\ LET affected == {m \in Calls : callNode[m] = n /\ callState[m] \in {"awaiting_conn", "pipelined"}}
         nextInf == inFlightCount[n] - Cardinality(affected)
     IN /\ pipeQueue' = [pipeQueue EXCEPT ![n] = <<>>]
        /\ inFlightCount' = [inFlightCount EXCEPT ![n] = nextInf]
        /\ callState' = [m \in Calls |->
             IF m \in affected THEN
               IF callAttempts[m] >= MaxAttempts \/ triedNodes[m] = Nodes
               THEN "rejected" ELSE "init"
             ELSE callState[m]]
        /\ callNode' = [m \in Calls |-> IF m \in affected THEN "none" ELSE callNode[m]]
        /\ flushWaiters' = [flushWaiters EXCEPT ![n] = IF nextInf = 0 THEN FALSE ELSE @]
  /\ UNCHANGED <<draining, stopped, stopping, callAttempts, triedNodes, committed, writesAfterStop>>

\* Unexpected socket drop / fatal error on ready connection (may occur AFTER nsqd committed HEAD
\* before OK reached client -> two-generals at-least-once failover):
\* Rejects ALL pipelined calls, marks n cooling, and resets connPhase to "idle" (allowing lazy reconnect)
SocketDrop(n) ==
  /\ connPhase[n] = "ready"
  /\ connPhase' = [connPhase EXCEPT ![n] = IF stopped[n] THEN "closed" ELSE "idle"]
  /\ cooling' = cooling \cup {n}
  /\ LET affected == {m \in Calls : callNode[m] = n /\ callState[m] \in {"awaiting_conn", "pipelined"}}
         nextInf == inFlightCount[n] - Cardinality(affected)
     IN /\ pipeQueue' = [pipeQueue EXCEPT ![n] = <<>>]
        /\ inFlightCount' = [inFlightCount EXCEPT ![n] = nextInf]
        /\ callState' = [m \in Calls |->
             IF m \in affected THEN
               IF callAttempts[m] >= MaxAttempts \/ triedNodes[m] = Nodes
               THEN "rejected" ELSE "init"
             ELSE callState[m]]
        /\ callNode' = [m \in Calls |-> IF m \in affected THEN "none" ELSE callNode[m]]
        /\ flushWaiters' = [flushWaiters EXCEPT ![n] = IF nextInf = 0 THEN FALSE ELSE @]
  /\ UNCHANGED <<draining, stopped, stopping, callAttempts, triedNodes, committed, writesAfterStop>>

\* Caller invokes flush() while in-flight publishes exist
StartFlush(n) ==
  /\ inFlightCount[n] > 0
  /\ ~flushWaiters[n]
  /\ flushWaiters' = [flushWaiters EXCEPT ![n] = TRUE]
  /\ UNCHANGED <<connPhase, draining, stopped, stopping, inFlightCount, pipeQueue,
                 cooling, callState, callNode, callAttempts, triedNodes, committed, writesAfterStop>>

\* Caller invokes stop({ drain: true }): stops accepting new publishes and waits for flush
BeginStopDrain(n) ==
  /\ ~stopping[n] /\ ~stopped[n]
  /\ stopping' = [stopping EXCEPT ![n] = TRUE]
  /\ draining' = [draining EXCEPT ![n] = TRUE]
  /\ UNCHANGED <<connPhase, stopped, inFlightCount, pipeQueue, flushWaiters, cooling,
                 callState, callNode, callAttempts, triedNodes, committed, writesAfterStop>>

\* Caller invokes immediate stop() (or overrides an ongoing drain): closes socket/pending connect immediately
BeginStopImmediate(n) ==
  /\ ~stopped[n]
  /\ stopping' = [stopping EXCEPT ![n] = TRUE]
  /\ draining' = [draining EXCEPT ![n] = FALSE]
  /\ stopped' = [stopped EXCEPT ![n] = TRUE]
  /\ connPhase' = [connPhase EXCEPT ![n] = "closed"]
  /\ LET affected == {m \in Calls : callNode[m] = n /\ callState[m] \in {"awaiting_conn", "pipelined"}}
     IN /\ pipeQueue' = [pipeQueue EXCEPT ![n] = <<>>]
        /\ inFlightCount' = [inFlightCount EXCEPT ![n] = 0]
        /\ callState' = [m \in Calls |->
             IF m \in affected THEN
               IF callAttempts[m] >= MaxAttempts \/ triedNodes[m] = Nodes
               THEN "rejected" ELSE "init"
             ELSE callState[m]]
        /\ callNode' = [m \in Calls |-> IF m \in affected THEN "none" ELSE callNode[m]]
        /\ flushWaiters' = [flushWaiters EXCEPT ![n] = FALSE]
  /\ UNCHANGED <<cooling, callAttempts, triedNodes, committed, writesAfterStop>>

\* Draining stop completes once inFlightCount reaches 0
CompleteStopDrain(n) ==
  /\ draining[n] /\ ~stopped[n]
  /\ inFlightCount[n] = 0
  /\ draining' = [draining EXCEPT ![n] = FALSE]
  /\ stopped' = [stopped EXCEPT ![n] = TRUE]
  /\ connPhase' = [connPhase EXCEPT ![n] = "closed"]
  /\ flushWaiters' = [flushWaiters EXCEPT ![n] = FALSE]
  /\ UNCHANGED <<stopping, inFlightCount, pipeQueue, cooling, callState, callNode,
                 callAttempts, triedNodes, committed, writesAfterStop>>

Next ==
  \/ \E m \in Calls, n \in Nodes : StartPublish(m, n)
  \/ \E n \in Nodes : ExpireCooldown(n)
  \/ \E n \in Nodes : ConnectSucceeds(n)
  \/ \E n \in Nodes : ConnectFails(n)
  \/ \E m \in Calls, n \in Nodes : SendAfterConnect(m, n)
  \/ \E n \in Nodes : ServerReplyOk(n)
  \/ \E n \in Nodes : ServerReplyFatalRetryableError(n)
  \/ \E n \in Nodes : ServerReplyFatalNonRetryableError(n)
  \/ \E n \in Nodes : ServerHeartbeat(n)
  \/ \E n \in Nodes : WriteTimeout(n)
  \/ \E n \in Nodes : SocketDrop(n)
  \/ \E n \in Nodes : StartFlush(n)
  \/ \E n \in Nodes : BeginStopDrain(n)
  \/ \E n \in Nodes : BeginStopImmediate(n)
  \/ \E n \in Nodes : CompleteStopDrain(n)

\* Fairness: connects complete, awaiting calls write once ready, server replies,
\* retries progress, and draining stops finish.
Fairness ==
  /\ \A n \in Nodes : WF_vars(ConnectSucceeds(n) \/ ConnectFails(n))
  /\ \A m \in Calls, n \in Nodes : WF_vars(SendAfterConnect(m, n))
  /\ \A n \in Nodes : WF_vars(ServerReplyOk(n) \/ ServerReplyFatalRetryableError(n) \/ ServerReplyFatalNonRetryableError(n) \/ SocketDrop(n))
  /\ \A n \in Nodes : WF_vars(CompleteStopDrain(n))
  /\ \A m \in Calls : WF_vars(\E n \in Nodes : StartPublish(m, n))

Spec == Init /\ [][Next]_vars /\ Fairness

\* ======================== SAFETY INVARIANTS ========================

TypeOK ==
  /\ \A n \in Nodes : connPhase[n] \in {"idle", "connecting", "ready", "closed"}
  /\ \A n \in Nodes : draining[n] \in BOOLEAN
  /\ \A n \in Nodes : stopped[n] \in BOOLEAN
  /\ \A n \in Nodes : stopping[n] \in BOOLEAN
  /\ \A n \in Nodes : inFlightCount[n] \in 0..Cardinality(Calls)
  /\ \A n \in Nodes : Len(pipeQueue[n]) <= Cardinality(Calls)
  /\ \A n \in Nodes : flushWaiters[n] \in BOOLEAN
  /\ cooling \subseteq Nodes
  /\ \A m \in Calls : callState[m] \in {"init", "awaiting_conn", "pipelined", "resolved", "rejected"}
  /\ \A m \in Calls : callNode[m] \in Nodes \cup {"none"}
  /\ \A m \in Calls : callAttempts[m] \in 0..MaxAttempts
  /\ \A m \in Calls : triedNodes[m] \subseteq Nodes
  /\ \A m \in Calls : committed[m] \in 0..MaxAttempts

\* Never write to a socket after producer has stopped
NoWritesAfterStop ==
  writesAfterStop = 0

\* Every resolved publish was actually acknowledged by at least one nsqd node
ResolvedImpliesCommitted ==
  \A m \in Calls : callState[m] = "resolved" => committed[m] >= 1

\* inFlightCount matches exact count of active calls assigned to node n
InFlightCountExact ==
  \A n \in Nodes :
    inFlightCount[n] = Cardinality({m \in Calls : callNode[m] = n /\ callState[m] \in {"awaiting_conn", "pipelined"}})

\* Every call in pipeQueue[n] is in "pipelined" state for node n, with no duplicates
PipeQueueConsistent ==
  \A n \in Nodes :
    /\ \A i \in 1..Len(pipeQueue[n]) :
         /\ callState[pipeQueue[n][i]] = "pipelined"
         /\ callNode[pipeQueue[n][i]] = n
    /\ \A i, j \in 1..Len(pipeQueue[n]) : i # j => pipeQueue[n][i] # pipeQueue[n][j]
    /\ \A m \in Calls : (callState[m] = "pipelined" /\ callNode[m] = n) => InSeq(pipeQueue[n], m)

\* Stopped producer has closed socket, empty pipeline, zero in-flight, and no flush waiters
StoppedClean ==
  \A n \in Nodes :
    stopped[n] => (connPhase[n] = "closed" /\ pipeQueue[n] = <<>> /\ inFlightCount[n] = 0 /\ ~flushWaiters[n])

\* ======================== LIVENESS PROPERTIES ========================

\* Every publish call eventually settles (never hangs unsettled)
AllPublishesSettle ==
  \A m \in Calls :
    <>(callState[m] \in {"resolved", "rejected"})

\* Every flush() waiter eventually wakes up
FlushAlwaysCompletes ==
  \A n \in Nodes :
    flushWaiters[n] ~> ~flushWaiters[n]

\* Every stop() (immediate or drain) eventually reaches stopped
StopAlwaysCompletes ==
  \A n \in Nodes :
    stopping[n] ~> stopped[n]

=============================================================================
