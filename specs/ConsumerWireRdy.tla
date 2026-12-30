------------------------ MODULE ConsumerWireRdy ------------------------
EXTENDS Naturals, Sequences, FiniteSets

\* Formal model of asynchronous TCP wire-lagged RDY across multiple nsqds,
\* heterogeneous server max_rdy_count caps, and CLS -> CLOSE_WAIT transitions.
\*
\* Specifically models the real-world NSQ protocol race where clientRdy[c] and
\* serverRdy[c] diverge temporarily while RDY frames are in flight on TCP and
\* nsqd concurrently dispatches messages under its previous RDY count.

CONSTANTS
  Conns,       \* e.g. {"c1", "c2"}
  MaxMif       \* Max dynamic maxInFlight, e.g. 2

\* Heterogeneous server max_rdy_count caps: c1 caps at 1, others cap at MaxMif
CapOf(c) == IF c = "c1" THEN 1 ELSE MaxMif

Min(a, b) == IF a < b THEN a ELSE b

RECURSIVE SumOver(_, _)
SumOver(f, S) ==
  IF S = {} THEN 0
  ELSE LET x == CHOOSE y \in S : TRUE
       IN f[x] + SumOver(f, S \ {x})

VARIABLES
  connState,    \* [Conns -> {"down", "ready", "closing"}]
  maxInFlight,  \* 0..MaxMif
  clientRdy,    \* [Conns -> 0..MaxMif]: consumer's local RDY estimate
  serverRdy,    \* [Conns -> 0..MaxMif]: nsqd's actual RDY count
  wireRdy,      \* [Conns -> Seq(0..MaxMif)]: in-flight RDY frames client -> server
  inFlight,     \* [Conns -> Nat]: unacknowledged messages dispatched by nsqd
  paused,       \* BOOLEAN
  inBackoff,    \* BOOLEAN
  backoffTimer  \* BOOLEAN

vars == <<connState, maxInFlight, clientRdy, serverRdy, wireRdy, inFlight,
          paused, inBackoff, backoffTimer>>

ActiveConns == {c \in Conns : connState[c] = "ready"}
TotalInFlight == SumOver(inFlight, Conns)
TotalClientRdy == SumOver(clientRdy, ActiveConns)
AllWireDelivered == \A c \in ActiveConns : wireRdy[c] = <<>>

\* Bound on wire queue depth to keep TLC state space finite (TCP coalesces/delivers)
MaxWireLen == 2

\* Append an RDY command to the TCP wire queue (coalescing latest when at MaxWireLen
\* so control actions like Pause/Backoff/CloseConn are never artificially blocked)
AppendWire(q, v) ==
  IF Len(q) < MaxWireLen THEN Append(q, v)
  ELSE <<Head(q), v>>

\* Enqueue a clamped RDY command on active connections
EnqueueRdyMap(targets) ==
  [c \in Conns |->
    IF c \in ActiveConns THEN
      AppendWire(wireRdy[c], Min(targets[c], CapOf(c)))
    ELSE wireRdy[c]]

ClampedClientRdy(targets) ==
  [c \in Conns |->
    IF c \in ActiveConns THEN Min(targets[c], CapOf(c)) ELSE 0]

\* Water-fill `budget` across `conns` respecting heterogeneous `CapOf(c)` caps,
\* conserving Min(budget, Sum(CapOf)) and prioritizing idle connections for remainder slots.
RECURSIVE WaterFill(_, _, _)
WaterFill(S, rem, alloc) ==
  IF S = {} \/ rem = 0 THEN alloc
  ELSE
    LET n == Cardinality(S)
        base == rem \div n
        mod == rem % n
        chosen == IF mod = 0 THEN {} ELSE CHOOSE X \in SUBSET S : Cardinality(X) = mod
        step(c) == base + (IF c \in chosen THEN 1 ELSE 0)
        capped == {c \in S : step(c) >= CapOf(c) - alloc[c]}
    IN IF capped # {} THEN
         LET nextAlloc == [c \in Conns |-> IF c \in capped THEN CapOf(c) ELSE alloc[c]]
             used == SumOver([c \in Conns |-> CapOf(c) - alloc[c]], capped)
         IN WaterFill(S \ capped, rem - used, nextAlloc)
       ELSE
         [c \in Conns |-> IF c \in S THEN alloc[c] + step(c) ELSE alloc[c]]

\* Desired target RDY map for ActiveConns (water-filled respecting CapOf)
DesiredRebalance(conns, mif, inf) ==
  LET totalInf == SumOver(inf, conns)
      budget == IF mif > totalInf THEN mif - totalInf ELSE 0
  IN WaterFill(conns, budget, [c \in Conns |-> 0])

Init ==
  /\ connState = [c \in Conns |-> "down"]
  /\ maxInFlight = MaxMif
  /\ clientRdy = [c \in Conns |-> 0]
  /\ serverRdy = [c \in Conns |-> 0]
  /\ wireRdy = [c \in Conns |-> <<>>]
  /\ inFlight = [c \in Conns |-> 0]
  /\ paused = FALSE
  /\ inBackoff = FALSE
  /\ backoffTimer = FALSE

\* Connect an nsqd and enqueue initial/rebalanced RDY frames
Connect(c) ==
  /\ connState[c] = "down"
  /\ LET nextActive == ActiveConns \cup {c}
     IN /\ connState' = [connState EXCEPT ![c] = "ready"]
        /\ IF paused THEN
             /\ clientRdy' = [clientRdy EXCEPT ![c] = 0]
             /\ wireRdy' = [wireRdy EXCEPT ![c] = AppendWire(@, 0)]
           ELSE IF inBackoff THEN
             LET probeThis == ~backoffTimer /\ TotalClientRdy = 0 /\ TotalInFlight < maxInFlight
                 val == IF probeThis THEN Min(1, CapOf(c)) ELSE 0
             IN /\ clientRdy' = [clientRdy EXCEPT ![c] = val]
                /\ wireRdy' = [wireRdy EXCEPT ![c] = AppendWire(@, val)]
           ELSE
             LET targets == DesiredRebalance(nextActive, maxInFlight, inFlight)
             IN /\ clientRdy' = [x \in Conns |-> IF x \in nextActive THEN Min(targets[x], CapOf(x)) ELSE 0]
                /\ wireRdy' = [x \in Conns |-> IF x \in nextActive THEN AppendWire(wireRdy[x], Min(targets[x], CapOf(x))) ELSE wireRdy[x]]
  /\ UNCHANGED <<maxInFlight, serverRdy, inFlight, paused, inBackoff, backoffTimer>>

\* Server receives the next RDY command from TCP wire (absolute overwrite!)
ServerReceiveRdy(c) ==
  /\ connState[c] \in {"ready", "closing"}
  /\ Len(wireRdy[c]) > 0
  /\ serverRdy' = [serverRdy EXCEPT ![c] = Head(wireRdy[c])]
  /\ wireRdy' = [wireRdy EXCEPT ![c] = Tail(@)]
  /\ UNCHANGED <<connState, maxInFlight, clientRdy, inFlight, paused, inBackoff, backoffTimer>>

\* nsqd dispatches a message using serverRdy[c] (even if client already sent RDY 0 or CLS!).
\* Client clamps local clientRdy[c] at 0 (matches conn.ts: if (this.#rdyCount > 0) this.#rdyCount--).
ServerDispatchMessage(c) ==
  /\ connState[c] \in {"ready", "closing"}
  /\ serverRdy[c] > 0
  \* Bound total inFlight to avoid infinite queue in model when RDY frames are constantly re-enqueued
  /\ inFlight[c] < MaxMif + CapOf(c)
  /\ serverRdy' = [serverRdy EXCEPT ![c] = @ - 1]
  /\ clientRdy' = [clientRdy EXCEPT ![c] = IF @ > 0 THEN @ - 1 ELSE 0]
  /\ inFlight' = [inFlight EXCEPT ![c] = @ + 1]
  /\ UNCHANGED <<connState, maxInFlight, wireRdy, paused, inBackoff, backoffTimer>>

\* Client finishes an in-flight message (FIN)
FinishMessage(c) ==
  /\ connState[c] \in {"ready", "closing"}
  /\ inFlight[c] > 0
  /\ LET nextInf == [inFlight EXCEPT ![c] = @ - 1]
     IN /\ inFlight' = nextInf
        /\ IF paused \/ connState[c] = "closing" THEN
             UNCHANGED <<clientRdy, wireRdy, inBackoff, backoffTimer>>
           ELSE IF inBackoff THEN
             /\ inBackoff' = FALSE
             /\ backoffTimer' = FALSE
             /\ LET targets == DesiredRebalance(ActiveConns, maxInFlight, nextInf)
                IN /\ clientRdy' = ClampedClientRdy(targets)
                   /\ wireRdy' = EnqueueRdyMap(targets)
           ELSE
             /\ UNCHANGED <<inBackoff, backoffTimer>>
             /\ IF ActiveConns # {} /\ maxInFlight >= Cardinality(ActiveConns) THEN
                  LET targets == DesiredRebalance(ActiveConns, maxInFlight, nextInf)
                  IN /\ clientRdy' = ClampedClientRdy(targets)
                     /\ wireRdy' = EnqueueRdyMap(targets)
                ELSE
                  UNCHANGED <<clientRdy, wireRdy>>
  /\ UNCHANGED <<connState, maxInFlight, serverRdy, paused>>

\* Client requeues with backoff -> sends RDY 0 on all active conns
RequeueWithBackoff(c) ==
  /\ connState[c] \in {"ready", "closing"}
  /\ inFlight[c] > 0
  /\ inFlight' = [inFlight EXCEPT ![c] = @ - 1]
  /\ IF paused \/ backoffTimer THEN
       UNCHANGED <<clientRdy, wireRdy, inBackoff, backoffTimer>>
     ELSE
       /\ inBackoff' = TRUE
       /\ backoffTimer' = TRUE
       /\ clientRdy' = [x \in Conns |-> 0]
       /\ wireRdy' = EnqueueRdyMap([x \in Conns |-> 0])
  /\ UNCHANGED <<connState, maxInFlight, serverRdy, paused>>

\* Backoff timer fires -> probes ONE active conn with RDY 1
BackoffTimerFire ==
  /\ backoffTimer /\ ~paused
  /\ backoffTimer' = FALSE
  /\ IF ActiveConns = {} THEN
       /\ inBackoff' = FALSE
       /\ UNCHANGED <<clientRdy, wireRdy>>
     ELSE IF TotalInFlight < maxInFlight THEN
       \E probe \in ActiveConns :
         /\ clientRdy' = [x \in Conns |-> IF x = probe THEN Min(1, CapOf(x)) ELSE 0]
         /\ wireRdy' = [wireRdy EXCEPT ![probe] = AppendWire(@, Min(1, CapOf(probe)))]
         /\ UNCHANGED inBackoff
     ELSE
       UNCHANGED <<clientRdy, wireRdy, inBackoff>>
  /\ UNCHANGED <<connState, maxInFlight, serverRdy, inFlight, paused>>

\* Pause sends RDY 0 to all active conns
Pause ==
  /\ ~paused
  /\ paused' = TRUE
  /\ backoffTimer' = FALSE
  /\ clientRdy' = [c \in Conns |-> 0]
  /\ wireRdy' = EnqueueRdyMap([c \in Conns |-> 0])
  /\ UNCHANGED <<connState, maxInFlight, serverRdy, inFlight, inBackoff>>

\* Unpause clears backoff and rebalances RDY across active conns
Unpause ==
  /\ paused
  /\ paused' = FALSE
  /\ inBackoff' = FALSE
  /\ backoffTimer' = FALSE
  /\ LET targets == DesiredRebalance(ActiveConns, maxInFlight, inFlight)
     IN /\ clientRdy' = ClampedClientRdy(targets)
        /\ wireRdy' = EnqueueRdyMap(targets)
  /\ UNCHANGED <<connState, maxInFlight, serverRdy, inFlight>>

\* Dynamic changeMaxInFlight
ChangeMaxInFlight(newMif) ==
  /\ newMif \in 0..MaxMif
  /\ newMif # maxInFlight
  /\ maxInFlight' = newMif
  /\ IF paused THEN
       UNCHANGED <<clientRdy, wireRdy>>
     ELSE IF inBackoff THEN
       IF newMif = 0 \/ TotalInFlight >= newMif THEN
         /\ clientRdy' = [c \in Conns |-> 0]
         /\ wireRdy' = EnqueueRdyMap([c \in Conns |-> 0])
       ELSE IF ~backoffTimer /\ TotalClientRdy = 0 /\ ActiveConns # {} THEN
         \E probe \in ActiveConns :
           /\ clientRdy' = [x \in Conns |-> IF x = probe THEN Min(1, CapOf(x)) ELSE 0]
           /\ wireRdy' = [wireRdy EXCEPT ![probe] = AppendWire(@, Min(1, CapOf(probe)))]
       ELSE
         UNCHANGED <<clientRdy, wireRdy>>
     ELSE
       LET targets == DesiredRebalance(ActiveConns, newMif, inFlight)
       IN /\ clientRdy' = ClampedClientRdy(targets)
          /\ wireRdy' = EnqueueRdyMap(targets)
  /\ UNCHANGED <<connState, serverRdy, inFlight, paused, inBackoff, backoffTimer>>

\* Server-side msg_timeout expires an unmanaged in-flight message when RDY is exhausted,
\* and periodic reclaim frees the slot and restores RDY without breaking caps or quiescence.
ServerTimeoutMessage(c) ==
  /\ connState[c] = "ready"
  /\ inFlight[c] > 0
  /\ clientRdy[c] = 0
  /\ wireRdy[c] = <<>>
  /\ LET nextInf == [inFlight EXCEPT ![c] = @ - 1]
     IN /\ inFlight' = nextInf
        /\ IF paused \/ inBackoff THEN
             UNCHANGED <<clientRdy, wireRdy>>
           ELSE IF ActiveConns # {} /\ maxInFlight >= Cardinality(ActiveConns) THEN
             LET targets == DesiredRebalance(ActiveConns, maxInFlight, nextInf)
             IN /\ clientRdy' = ClampedClientRdy(targets)
                /\ wireRdy' = EnqueueRdyMap(targets)
           ELSE
             UNCHANGED <<clientRdy, wireRdy>>
  /\ UNCHANGED <<connState, maxInFlight, serverRdy, paused, inBackoff, backoffTimer>>

\* Initiate graceful CLS on connection c (marks closing; no new RDY sent on c)
BeginCls(c) ==
  /\ connState[c] = "ready"
  /\ connState' = [connState EXCEPT ![c] = "closing"]
  /\ UNCHANGED <<maxInFlight, clientRdy, serverRdy, wireRdy, inFlight,
                 paused, inBackoff, backoffTimer>>

\* Complete CLS (CLOSE_WAIT + socket close) or abrupt drop on c; rebalance remaining conns
CloseConn(c) ==
  /\ connState[c] \in {"ready", "closing"}
  /\ LET nextActive == ActiveConns \ {c}
         nextInf == [inFlight EXCEPT ![c] = 0]
     IN /\ connState' = [connState EXCEPT ![c] = "down"]
        /\ serverRdy' = [serverRdy EXCEPT ![c] = 0]
        /\ inFlight' = nextInf
        /\ IF paused THEN
             /\ clientRdy' = [clientRdy EXCEPT ![c] = 0]
             /\ wireRdy' = [wireRdy EXCEPT ![c] = <<>>]
           ELSE IF inBackoff THEN
             LET remRdy == SumOver(clientRdy, nextActive)
                 nextTotInf == SumOver(nextInf, nextActive)
             IN IF ~backoffTimer /\ remRdy = 0 /\ nextActive # {} /\ nextTotInf < maxInFlight THEN
                  \E probe \in nextActive :
                    /\ clientRdy' = [x \in Conns |-> IF x = probe THEN Min(1, CapOf(x)) ELSE 0]
                    /\ wireRdy' = [x \in Conns |-> IF x = probe THEN AppendWire(wireRdy[x], Min(1, CapOf(x)))
                                                   ELSE IF x = c THEN <<>> ELSE wireRdy[x]]
                ELSE
                  /\ clientRdy' = [clientRdy EXCEPT ![c] = 0]
                  /\ wireRdy' = [wireRdy EXCEPT ![c] = <<>>]
           ELSE
             LET targets == DesiredRebalance(nextActive, maxInFlight, nextInf)
             IN /\ clientRdy' = [x \in Conns |-> IF x \in nextActive THEN Min(targets[x], CapOf(x)) ELSE 0]
                /\ wireRdy' = [x \in Conns |-> IF x \in nextActive THEN AppendWire(wireRdy[x], Min(targets[x], CapOf(x)))
                                               ELSE IF x = c THEN <<>> ELSE wireRdy[x]]
  /\ UNCHANGED <<maxInFlight, paused, inBackoff, backoffTimer>>

Next ==
  \/ \E c \in Conns : Connect(c)
  \/ \E c \in Conns : ServerReceiveRdy(c)
  \/ \E c \in Conns : ServerDispatchMessage(c)
  \/ \E c \in Conns : ServerTimeoutMessage(c)
  \/ \E c \in Conns : FinishMessage(c)
  \/ \E c \in Conns : RequeueWithBackoff(c)
  \/ BackoffTimerFire
  \/ Pause
  \/ Unpause
  \/ \E m \in 0..MaxMif : ChangeMaxInFlight(m)
  \/ \E c \in Conns : BeginCls(c)
  \/ \E c \in Conns : CloseConn(c)

Fairness ==
  /\ \A c \in Conns : WF_vars(ServerReceiveRdy(c))
  /\ \A c \in Conns : WF_vars(FinishMessage(c))
  /\ \A c \in Conns : WF_vars(CloseConn(c))
  /\ WF_vars(BackoffTimerFire)

Spec == Init /\ [][Next]_vars /\ Fairness

\* ======================== SAFETY INVARIANTS ========================

TypeOK ==
  /\ \A c \in Conns : connState[c] \in {"down", "ready", "closing"}
  /\ maxInFlight \in 0..MaxMif
  /\ \A c \in Conns : clientRdy[c] \in 0..CapOf(c)
  /\ \A c \in Conns : serverRdy[c] \in 0..CapOf(c)
  /\ \A c \in Conns : Len(wireRdy[c]) <= MaxWireLen
  /\ \A c \in Conns : inFlight[c] <= MaxMif + CapOf(c)
  /\ paused \in BOOLEAN
  /\ inBackoff \in BOOLEAN
  /\ backoffTimer \in BOOLEAN

\* Conservation invariant: DesiredRebalance ALWAYS conserves Min(budget, sum(CapOf))
DesiredRebalanceConservesBudget ==
  \A m \in 0..MaxMif :
    LET targets == DesiredRebalance(ActiveConns, m, inFlight)
        totalInf == SumOver(inFlight, ActiveConns)
        budget == IF m > totalInf THEN m - totalInf ELSE 0
        capSum == SumOver([c \in Conns |-> CapOf(c)], ActiveConns)
    IN SumOver(targets, ActiveConns) = Min(budget, capSum)

\* Both client and server RDY always respect each nsqd's negotiated max_rdy_count cap
RdyRespectsServerCap ==
  \A c \in Conns : clientRdy[c] <= CapOf(c) /\ serverRdy[c] <= CapOf(c)

\* Down connections have zero client/server RDY, empty wire queue, and zero in-flight
DownConnsClean ==
  \A c \in Conns :
    connState[c] = "down" => (clientRdy[c] = 0 /\ serverRdy[c] = 0 /\ wireRdy[c] = <<>> /\ inFlight[c] = 0)

\* Once wire RDY frames drain while paused, nsqd's serverRdy is guaranteed 0 on every active conn
PausedQuiescentServerRdyZero ==
  (paused /\ AllWireDelivered) => (\A c \in ActiveConns : serverRdy[c] = 0)

\* Once wire RDY frames drain while backoff timer is ticking, serverRdy is guaranteed 0
BackoffTimerQuiescentServerRdyZero ==
  (backoffTimer /\ AllWireDelivered) => (\A c \in ActiveConns : serverRdy[c] = 0)

\* ======================== LIVENESS PROPERTIES ========================

\* Every wire RDY command is eventually delivered (or conn closes)
WireRdyDrains ==
  \A c \in Conns : (Len(wireRdy[c]) > 0) ~> (Len(wireRdy[c]) = 0)

\* Every closing connection (CLS sent) eventually reaches "down"
ClosingAlwaysCompletes ==
  \A c \in Conns : (connState[c] = "closing") ~> (connState[c] = "down")

\* Even with wire-lagged messages arriving during backoff, backoff never stalls
BackoffRecoversWithWireLag ==
  (inBackoff /\ ~paused /\ ActiveConns # {} /\ maxInFlight > 0)
    ~> (~inBackoff \/ paused \/ ActiveConns = {} \/ maxInFlight = 0 \/ TotalClientRdy > 0)

=============================================================================
