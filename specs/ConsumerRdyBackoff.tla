------------------------ MODULE ConsumerRdyBackoff ------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS
  Conns,            \* Set of possible nsqd connection IDs, e.g. {"c1", "c2", "c3"}
  InitMaxInFlight,  \* Initial maxInFlight, e.g. 2
  MaxMaxInFlight,   \* Upper bound for dynamic changeMaxInFlight, e.g. 3
  MaxBackoffLevel   \* Bound on backoff counter for finite model checking, e.g. 2

VARIABLES
  lookupdConns,     \* Subset of Conns currently advertised by nsqlookupd
  activeConns,      \* Subset of Conns currently open
  hasMessages,      \* [Conns -> BOOLEAN]: whether each nsqd currently has queued messages
  maxInFlight,      \* Current maxInFlight setting (0..MaxMaxInFlight)
  rdy,              \* [Conns -> Nat]: remaining RDY count per connection
  inFlight,         \* [Conns -> Nat]: in-flight messages per connection
  paused,           \* BOOLEAN: consumer.pause() active
  inBackoff,        \* BOOLEAN: consumer backoff state active
  backoffCounter,   \* 0..MaxBackoffLevel
  backoffTimer,     \* BOOLEAN: backoff delay timer currently ticking
  stopping,         \* BOOLEAN: stop() initiated (CLS sent)
  stopped,          \* BOOLEAN: stop() completed
  mode,             \* "handler" or "iterator"
  iterActive        \* BOOLEAN: whether messages() iterator is still open

vars == <<lookupdConns, activeConns, hasMessages, maxInFlight, rdy, inFlight, paused,
          inBackoff, backoffCounter, backoffTimer, stopping, stopped,
          mode, iterActive>>

RECURSIVE SumOver(_, _)
SumOver(f, S) ==
  IF S = {} THEN 0
  ELSE LET x == CHOOSE y \in S : TRUE
       IN f[x] + SumOver(f, S \ {x})

Min(a, b) == IF a < b THEN a ELSE b

TotalRdy == SumOver(rdy, Conns)
TotalInFlight == SumOver(inFlight, Conns)

ZeroMap == [c \in Conns |-> 0]

\* Rebalance RDY across activeConns respecting maxInFlight and in-flight budget,
\* distributing any `budget % n` remainder (+1 slots) prioritizing idle conns (go-nsq#378).
RebalancedRdy(conns, mif, inf) ==
  LET totalInf == SumOver(inf, conns)
      budget == IF mif > totalInf THEN mif - totalInf ELSE 0
      n == Cardinality(conns)
  IN IF n = 0 \/ budget = 0 THEN ZeroMap
     ELSE
       LET base == budget \div n
           rem == budget % n
           idle == {c \in conns : inf[c] = 0}
           extra ==
             IF rem = 0 THEN {}
             ELSE IF Cardinality(idle) >= rem THEN
               CHOOSE S \in SUBSET idle : Cardinality(S) = rem
             ELSE
               idle \cup (CHOOSE S \in SUBSET (conns \ idle) :
                            Cardinality(S) = rem - Cardinality(idle))
       IN [c \in Conns |->
             IF c \in conns THEN base + (IF c \in extra THEN 1 ELSE 0)
             ELSE 0]

\* Single-connection post-message RDY refresh (models maybeUpdateRdyAfterMessage):
\* In normal mode (mif >= n), refreshes the finishing conn up to perConn budget,
\* and rebalances if a sibling conn was starved at RDY 0 / inFlight 0 while budget > 0.
AfterMessageRdy(conn, conns, mif, curRdy, nextInf) ==
  LET n == Cardinality(conns)
      totalInf == SumOver(nextInf, conns)
      budget == IF mif > totalInf THEN mif - totalInf ELSE 0
  IN IF n = 0 \/ mif < n \/ budget = 0 THEN curRdy
     ELSE
       LET perConn == budget \div n
       IN IF perConn = 0 THEN curRdy
          ELSE IF \E s \in conns : curRdy[s] = 0 /\ nextInf[s] = 0 THEN
            RebalancedRdy(conns, mif, nextInf)
          ELSE
            LET otherRdy == SumOver(curRdy, conns \ {conn})
                maxAllowed == IF mif > totalInf + otherRdy
                              THEN mif - totalInf - otherRdy
                              ELSE 0
                target == Min(perConn, maxAllowed)
            IN IF target > curRdy[conn]
               THEN [curRdy EXCEPT ![conn] = target]
               ELSE curRdy

Init ==
  /\ lookupdConns = {}
  /\ activeConns = {}
  /\ mode \in {"handler", "iterator"}
  /\ iterActive = (mode = "iterator")
  \* Covers all empty/partial/full active topologies in handler mode (0-non-empty {c2,c3},
  \* 1-of-2 {c1,c2}, 1-of-3 {c1,c2,c3}, and all-non-empty) plus iterator mode without
  \* taking the redundant Cartesian product of iterator x partial-empty topologies.
  /\ hasMessages \in IF mode = "handler"
                     THEN {[c \in Conns |-> c = "c1"], [c \in Conns |-> TRUE]}
                     ELSE {[c \in Conns |-> TRUE]}
  /\ maxInFlight = InitMaxInFlight
  /\ rdy = ZeroMap
  /\ inFlight = ZeroMap
  /\ paused = FALSE
  /\ inBackoff = FALSE
  /\ backoffCounter = 0
  /\ backoffTimer = FALSE
  /\ stopping = FALSE
  /\ stopped = FALSE

\* An nsqd registers with nsqlookupd
LookupdAdd(c) ==
  /\ ~stopping /\ ~stopped
  /\ c \notin lookupdConns
  /\ lookupdConns' = lookupdConns \cup {c}
  /\ UNCHANGED <<activeConns, hasMessages, maxInFlight, rdy, inFlight, paused, inBackoff,
                 backoffCounter, backoffTimer, stopping, stopped, mode, iterActive>>

\* An nsqd unregisters / disappears from nsqlookupd.
\* Matches go-nsq: does NOT actively close existing TCP connections because
\* lookupd instances are eventually consistent and uncoordinated.
LookupdRemove(c) ==
  /\ ~stopping /\ ~stopped
  /\ c \in lookupdConns
  /\ lookupdConns' = lookupdConns \ {c}
  /\ UNCHANGED <<activeConns, hasMessages, maxInFlight, rdy, inFlight, paused, inBackoff,
                 backoffCounter, backoffTimer, stopping, stopped, mode, iterActive>>

\* Consumer discovers a lookupd-registered nsqd and completes IDENTIFY + SUB
Connect(c) ==
  /\ ~stopping /\ ~stopped
  /\ c \in lookupdConns
  /\ c \notin activeConns
  /\ LET nextConns == activeConns \cup {c}
     IN /\ activeConns' = nextConns
        /\ rdy' = IF paused THEN [rdy EXCEPT ![c] = 0]
                  ELSE IF inBackoff THEN
                    IF ~backoffTimer /\ TotalRdy = 0 /\ TotalInFlight < maxInFlight
                    THEN [rdy EXCEPT ![c] = 1]
                    ELSE [rdy EXCEPT ![c] = 0]
                  ELSE RebalancedRdy(nextConns, maxInFlight, inFlight)
  /\ UNCHANGED <<lookupdConns, hasMessages, maxInFlight, inFlight, paused, inBackoff,
                 backoffCounter, backoffTimer, stopping, stopped, mode, iterActive>>

\* An active nsqd connection drops (crash, shutdown, or explicit disconnectFromNSQD)
Disconnect(c) ==
  /\ ~stopped
  /\ c \in activeConns
  /\ LET nextConns == activeConns \ {c}
         nextInf == [inFlight EXCEPT ![c] = 0]
         nextTotalInf == SumOver(nextInf, nextConns)
         remRdy == [rdy EXCEPT ![c] = 0]
     IN /\ activeConns' = nextConns
        /\ inFlight' = nextInf
        /\ IF stopping \/ paused THEN
             rdy' = remRdy
           ELSE IF inBackoff THEN
             IF ~backoffTimer /\ SumOver(remRdy, nextConns) = 0 /\ nextConns # {} /\ nextTotalInf < maxInFlight THEN
               \E probe \in nextConns :
                 rdy' = [x \in Conns |-> IF x = probe THEN 1 ELSE 0]
             ELSE
               rdy' = remRdy
           ELSE
             rdy' = RebalancedRdy(nextConns, maxInFlight, nextInf)
  /\ UNCHANGED <<lookupdConns, hasMessages, maxInFlight, paused, inBackoff, backoffCounter,
                 backoffTimer, stopping, stopped, mode, iterActive>>

\* Dynamic changeMaxInFlight(newMif) while running (including 0, low-RDY, and backoff)
ChangeMaxInFlight(newMif) ==
  /\ ~stopping /\ ~stopped
  /\ newMif \in 0..MaxMaxInFlight
  /\ newMif # maxInFlight
  /\ maxInFlight' = newMif
  /\ IF paused THEN
       rdy' = ZeroMap
     ELSE IF inBackoff THEN
       IF newMif = 0 \/ TotalInFlight >= newMif THEN
         rdy' = ZeroMap
       ELSE IF ~backoffTimer /\ TotalRdy = 0 /\ activeConns # {} THEN
         \E probe \in activeConns :
           rdy' = [x \in Conns |-> IF x = probe THEN 1 ELSE 0]
       ELSE
         UNCHANGED rdy
     ELSE
       rdy' = RebalancedRdy(activeConns, newMif, inFlight)
  /\ UNCHANGED <<lookupdConns, activeConns, hasMessages, inFlight, paused, inBackoff,
                 backoffCounter, backoffTimer, stopping, stopped, mode, iterActive>>

\* nsqd dispatches a message on connection c ONLY if that nsqd actually has queued messages
ReceiveMessage(c) ==
  /\ ~stopping /\ ~stopped
  /\ c \in activeConns
  /\ hasMessages[c]
  /\ rdy[c] > 0
  /\ rdy' = [rdy EXCEPT ![c] = @ - 1]
  /\ inFlight' = [inFlight EXCEPT ![c] = @ + 1]
  /\ UNCHANGED <<lookupdConns, activeConns, hasMessages, maxInFlight, paused, inBackoff,
                 backoffCounter, backoffTimer, stopping, stopped, mode, iterActive>>

\* Server-side msg_timeout expires an unmanaged (iterator/manual) in-flight message and
\* periodic reclamation releases its in-flight slot so budget never wedges at 0.
ServerTimeoutReclaim(c) ==
  /\ ~stopping /\ ~stopped
  /\ c \in activeConns
  /\ inFlight[c] > 0
  /\ LET nextInf == [inFlight EXCEPT ![c] = @ - 1]
     IN /\ inFlight' = nextInf
        /\ IF paused \/ inBackoff THEN
             UNCHANGED rdy
           ELSE IF maxInFlight >= Cardinality(activeConns) THEN
             rdy' = RebalancedRdy(activeConns, maxInFlight, nextInf)
           ELSE
             UNCHANGED rdy
  /\ UNCHANGED <<lookupdConns, activeConns, hasMessages, maxInFlight, paused, inBackoff,
                 backoffCounter, backoffTimer, stopping, stopped, mode, iterActive>>

\* Message finishes (FIN): recovers backoff or refreshes RDY on c (unstarving siblings)
FinishMessage(c) ==
  /\ ~stopped
  /\ c \in activeConns
  /\ inFlight[c] > 0
  /\ LET nextInf == [inFlight EXCEPT ![c] = @ - 1]
     IN /\ inFlight' = nextInf
        /\ IF stopping \/ paused THEN
             UNCHANGED <<rdy, inBackoff, backoffCounter, backoffTimer>>
           ELSE IF backoffCounter > 0 THEN
             LET nextCounter == backoffCounter - 1
             IN /\ backoffCounter' = nextCounter
                /\ IF nextCounter = 0 THEN
                     /\ inBackoff' = FALSE
                     /\ backoffTimer' = FALSE
                     /\ rdy' = RebalancedRdy(activeConns, maxInFlight, nextInf)
                   ELSE
                     /\ inBackoff' = TRUE
                     /\ backoffTimer' = TRUE
                     /\ rdy' = ZeroMap
           ELSE
             /\ UNCHANGED <<inBackoff, backoffCounter, backoffTimer>>
             /\ rdy' = AfterMessageRdy(c, activeConns, maxInFlight, rdy, nextInf)
  /\ UNCHANGED <<lookupdConns, activeConns, hasMessages, maxInFlight, paused, stopping, stopped,
                 mode, iterActive>>

\* Message requeues WITH backoff (REQ): does not stack while backoffTimer is already ticking
RequeueWithBackoff(c) ==
  /\ ~stopped
  /\ c \in activeConns
  /\ inFlight[c] > 0
  /\ LET nextInf == [inFlight EXCEPT ![c] = @ - 1]
     IN /\ inFlight' = nextInf
        /\ IF stopping \/ paused THEN
             UNCHANGED <<rdy, inBackoff, backoffCounter, backoffTimer>>
           ELSE IF backoffTimer THEN
             \* Already backing off: do not stack counter or restart timer
             UNCHANGED <<rdy, inBackoff, backoffCounter, backoffTimer>>
           ELSE
             /\ backoffCounter' = IF backoffCounter < MaxBackoffLevel
                                  THEN backoffCounter + 1
                                  ELSE MaxBackoffLevel
             /\ inBackoff' = TRUE
             /\ backoffTimer' = TRUE
             /\ rdy' = ZeroMap
  /\ UNCHANGED <<lookupdConns, activeConns, hasMessages, maxInFlight, paused, stopping, stopped,
                 mode, iterActive>>

\* Message requeues WITHOUT backoff (REQ): if in backoff probe, preserve counter & re-arm timer
RequeueWithoutBackoff(c) ==
  /\ ~stopped
  /\ c \in activeConns
  /\ inFlight[c] > 0
  /\ LET nextInf == [inFlight EXCEPT ![c] = @ - 1]
     IN /\ inFlight' = nextInf
        /\ IF stopping \/ paused THEN
             UNCHANGED <<rdy, inBackoff, backoffCounter, backoffTimer>>
           ELSE IF inBackoff THEN
             /\ UNCHANGED <<inBackoff, backoffCounter>>
             /\ IF ~backoffTimer THEN
                  /\ backoffTimer' = TRUE
                  /\ rdy' = ZeroMap
                ELSE
                  UNCHANGED <<rdy, backoffTimer>>
           ELSE
             /\ UNCHANGED <<inBackoff, backoffCounter, backoffTimer>>
             /\ rdy' = AfterMessageRdy(c, activeConns, maxInFlight, rdy, nextInf)
  /\ UNCHANGED <<lookupdConns, activeConns, hasMessages, maxInFlight, paused, stopping, stopped,
                 mode, iterActive>>

\* Backoff timer fires: pick ONE active connection and send RDY 1 probe
BackoffTimerFire ==
  /\ backoffTimer
  /\ ~paused /\ ~stopping /\ ~stopped
  /\ backoffTimer' = FALSE
  /\ IF activeConns = {} THEN
       /\ inBackoff' = FALSE
       /\ rdy' = ZeroMap
     ELSE IF TotalInFlight < maxInFlight THEN
       \E probe \in activeConns :
         /\ rdy' = [c \in Conns |-> IF c = probe THEN 1 ELSE 0]
         /\ UNCHANGED inBackoff
     ELSE
       \* All maxInFlight slots are currently occupied (or maxInFlight = 0)
       /\ rdy' = ZeroMap
       /\ UNCHANGED inBackoff
  /\ UNCHANGED <<lookupdConns, activeConns, hasMessages, maxInFlight, inFlight, paused,
                 backoffCounter, stopping, stopped, mode, iterActive>>

\* Periodic backoff probe rescue/rotation (models #redistributeBackoffProbe):
\* If the RDY 1 probe landed on an empty nsqd (or stalled at TotalRdy = 0 while budget freed),
\* rotate it to a zero-RDY sibling so queued messages on other nsqds cannot livelock backoff.
RotateBackoffProbeTo(target) ==
  /\ inBackoff /\ ~backoffTimer /\ ~paused /\ ~stopping /\ ~stopped
  /\ target \in activeConns
  /\ maxInFlight > 0
  /\ TotalInFlight < maxInFlight
  /\ rdy[target] = 0
  /\ \/ /\ TotalRdy = 0
        /\ rdy' = [c \in Conns |-> IF c = target THEN 1 ELSE 0]
     \/ /\ \E idle \in activeConns :
             /\ idle # target
             /\ rdy[idle] > 0
             /\ inFlight[idle] = 0
             /\ ~hasMessages[idle]
             /\ rdy' = [rdy EXCEPT ![idle] = 0, ![target] = 1]
  /\ UNCHANGED <<lookupdConns, activeConns, hasMessages, maxInFlight, inFlight, paused,
                 inBackoff, backoffCounter, backoffTimer, stopping, stopped,
                 mode, iterActive>>

\* Periodic RDY redistribution:
\* (a) In low-RDY mode, allocate unused budget to a zero-RDY conn, OR rotate RDY 1 from an idle conn
\*     strictly excluding the just-reclaimed idle conn when siblings exist (target # idle)
\* (b) In normal mode, unstarve any zero-RDY zero-inFlight conn when budget permits
RedistributeLowRdy ==
  /\ ~paused /\ ~inBackoff /\ ~stopping /\ ~stopped
  /\ activeConns # {}
  /\ maxInFlight > 0
  /\ \/ /\ Cardinality(activeConns) > maxInFlight
        /\ \/ \* Allocate a newly freed budget slot to a zero-RDY conn
              /\ TotalRdy + TotalInFlight < maxInFlight
              /\ \E target \in activeConns :
                   /\ rdy[target] = 0
                   /\ rdy' = [rdy EXCEPT ![target] = 1]
           \/ \* Rotate RDY 1 from an idle conn to a zero-RDY sibling (target # idle)
              /\ \E idle \in activeConns :
                   /\ rdy[idle] > 0
                   /\ \E target \in activeConns :
                        /\ target # idle
                        /\ rdy[target] = 0
                        /\ TotalRdy + TotalInFlight <= maxInFlight
                        /\ rdy' = [rdy EXCEPT ![idle] = 0, ![target] = 1]
     \/ /\ Cardinality(activeConns) <= maxInFlight
        /\ TotalRdy + TotalInFlight < maxInFlight
        /\ LET starved == {c \in activeConns : rdy[c] = 0 /\ inFlight[c] = 0}
               avail == maxInFlight - TotalRdy - TotalInFlight
           IN /\ starved # {}
              /\ LET chosen ==
                       IF Cardinality(starved) <= avail THEN starved
                       ELSE CHOOSE S \in SUBSET starved : Cardinality(S) = avail
                 IN rdy' = [c \in Conns |-> IF c \in chosen THEN 1 ELSE rdy[c]]
  /\ UNCHANGED <<lookupdConns, activeConns, hasMessages, maxInFlight, inFlight, paused,
                 inBackoff, backoffCounter, backoffTimer, stopping, stopped,
                 mode, iterActive>>

Pause ==
  /\ ~paused /\ ~stopping /\ ~stopped
  /\ paused' = TRUE
  /\ backoffTimer' = FALSE
  /\ rdy' = ZeroMap
  /\ UNCHANGED <<lookupdConns, activeConns, hasMessages, maxInFlight, inFlight, inBackoff,
                 backoffCounter, stopping, stopped, mode, iterActive>>

Unpause ==
  /\ paused /\ ~stopping /\ ~stopped
  /\ paused' = FALSE
  /\ inBackoff' = FALSE
  /\ backoffCounter' = 0
  /\ backoffTimer' = FALSE
  /\ rdy' = RebalancedRdy(activeConns, maxInFlight, inFlight)
  /\ UNCHANGED <<lookupdConns, activeConns, hasMessages, maxInFlight, inFlight, stopping,
                 stopped, mode, iterActive>>

BreakIterator ==
  /\ mode = "iterator" /\ iterActive /\ ~stopping /\ ~stopped
  /\ iterActive' = FALSE
  /\ UNCHANGED <<lookupdConns, activeConns, hasMessages, maxInFlight, rdy, inFlight, paused,
                 inBackoff, backoffCounter, backoffTimer, stopping, stopped, mode>>

BeginStop ==
  /\ ~stopping /\ ~stopped
  /\ stopping' = TRUE
  /\ backoffTimer' = FALSE
  /\ rdy' = ZeroMap
  /\ UNCHANGED <<lookupdConns, activeConns, hasMessages, maxInFlight, inFlight, paused,
                 inBackoff, backoffCounter, stopped, mode, iterActive>>

\* Stop completes once in-flight handlers drain (or immediately in iterator mode)
CompleteStop ==
  /\ stopping /\ ~stopped
  /\ (mode = "iterator" \/ TotalInFlight = 0)
  /\ stopped' = TRUE
  /\ activeConns' = {}
  /\ inFlight' = ZeroMap
  /\ rdy' = ZeroMap
  /\ iterActive' = FALSE
  /\ UNCHANGED <<lookupdConns, hasMessages, maxInFlight, paused, inBackoff, backoffCounter,
                 backoffTimer, stopping, mode>>

\* Adaptive normal-mode RDY redistribution:
\* Reclaim surplus RDY down to floor 1 from any subset of idle (zero-inFlight) connections
\* and lend the remaining budget evenly across active peers (preserving floor >= 1 everywhere).
AdaptiveRedistribute ==
  /\ ~paused /\ ~inBackoff /\ ~stopping /\ ~stopped
  /\ Cardinality(activeConns) > 1
  /\ maxInFlight >= Cardinality(activeConns)
  /\ LET totalInf == TotalInFlight
         budget == IF maxInFlight > totalInf THEN maxInFlight - totalInf ELSE 0
     IN /\ budget >= Cardinality(activeConns)
        /\ \E idle \in SUBSET {c \in activeConns : inFlight[c] = 0} :
             LET active == activeConns \ idle
             IN /\ idle # {} /\ active # {}
                /\ LET activeBudget == budget - Cardinality(idle)
                       base == activeBudget \div Cardinality(active)
                       rem == activeBudget % Cardinality(active)
                       extra == IF rem = 0 THEN {}
                                ELSE CHOOSE S \in SUBSET active : Cardinality(S) = rem
                   IN rdy' = [c \in Conns |->
                                IF c \in idle THEN 1
                                ELSE IF c \in active THEN base + (IF c \in extra THEN 1 ELSE 0)
                                ELSE 0]
  /\ UNCHANGED <<lookupdConns, activeConns, hasMessages, maxInFlight, inFlight, paused,
                 inBackoff, backoffCounter, backoffTimer, stopping, stopped,
                 mode, iterActive>>

Next ==
  \/ \E c \in Conns : LookupdAdd(c)
  \/ \E c \in Conns : LookupdRemove(c)
  \/ \E c \in Conns : Connect(c)
  \/ \E c \in Conns : Disconnect(c)
  \/ \E m \in 0..MaxMaxInFlight : ChangeMaxInFlight(m)
  \/ \E c \in Conns : ReceiveMessage(c)
  \/ \E c \in Conns : ServerTimeoutReclaim(c)
  \/ \E c \in Conns : FinishMessage(c)
  \/ \E c \in Conns : RequeueWithBackoff(c)
  \/ \E c \in Conns : RequeueWithoutBackoff(c)
  \/ BackoffTimerFire
  \/ \E c \in Conns : RotateBackoffProbeTo(c)
  \/ RedistributeLowRdy
  \/ AdaptiveRedistribute
  \/ Pause
  \/ Unpause
  \/ BreakIterator
  \/ BeginStop
  \/ CompleteStop

\* Fairness: in-flight handlers eventually finish, backoff timers fire,
\* periodic RDY redistribution & backoff probe rotation run, lookupd eventually
\* discovers new nsqds, and stop completes.
Fairness ==
  /\ WF_vars(BackoffTimerFire)
  /\ WF_vars(RedistributeLowRdy)
  /\ WF_vars(CompleteStop)
  /\ \A c \in Conns : WF_vars(FinishMessage(c))
  /\ \A c \in Conns : WF_vars(Connect(c))
  /\ \A c \in Conns : WF_vars(RotateBackoffProbeTo(c))

Spec == Init /\ [][Next]_vars /\ Fairness

\* ======================== SAFETY INVARIANTS ========================

TypeOK ==
  /\ lookupdConns \subseteq Conns
  /\ activeConns \subseteq Conns
  /\ hasMessages \in [Conns -> BOOLEAN]
  /\ maxInFlight \in 0..MaxMaxInFlight
  /\ \A c \in Conns : rdy[c] \in 0..MaxMaxInFlight
  /\ \A c \in Conns : inFlight[c] \in 0..MaxMaxInFlight
  /\ paused \in BOOLEAN
  /\ inBackoff \in BOOLEAN
  /\ backoffCounter \in 0..MaxBackoffLevel
  /\ backoffTimer \in BOOLEAN
  /\ stopping \in BOOLEAN
  /\ stopped \in BOOLEAN
  /\ mode \in {"handler", "iterator"}
  /\ iterActive \in BOOLEAN

\* Whenever RDY > 0 is handed out, total RDY + in-flight never exceeds maxInFlight.
\* (If maxInFlight is dynamically lowered below current TotalInFlight, TotalRdy MUST be 0.)
InFlightAndRdyBounded ==
  TotalRdy = 0 \/ TotalInFlight + TotalRdy <= maxInFlight

\* Zero maxInFlight always means zero RDY on every connection
ZeroMaxInFlightMeansZeroRdy ==
  maxInFlight = 0 => (\A c \in Conns : rdy[c] = 0)

\* Inactive connections never hold RDY or in-flight messages
InactiveConnsClean ==
  \A c \in Conns : c \notin activeConns => (rdy[c] = 0 /\ inFlight[c] = 0)

\* While paused, every connection has RDY = 0
PausedMeansZeroRdy ==
  paused => (\A c \in Conns : rdy[c] = 0)

\* While backoff delay timer is ticking, every connection has RDY = 0
BackoffTimerMeansZeroRdy ==
  backoffTimer => (\A c \in Conns : rdy[c] = 0)

\* During backoff probe (timer fired, not paused/stopping), at most 1 connection gets RDY 1
BackoffProbeAtMostOne ==
  (inBackoff /\ ~backoffTimer /\ ~paused /\ ~stopping) => TotalRdy <= 1

\* Stopped consumer has no active connections and zero RDY
StoppedClean ==
  stopped => (activeConns = {} /\ TotalRdy = 0 /\ TotalInFlight = 0)

\* ======================== LIVENESS PROPERTIES ========================

\* Once stop() begins, it always terminates (never deadlocks in handler or iterator mode)
StopAlwaysTerminates ==
  stopping ~> stopped

\* A backing-off consumer with active connections and positive maxInFlight never stalls at RDY 0
BackoffNeverStalls ==
  (inBackoff /\ ~paused /\ ~stopping /\ activeConns # {} /\ maxInFlight > 0)
    ~> (~inBackoff \/ paused \/ stopping \/ activeConns = {} \/ maxInFlight = 0 \/ TotalRdy > 0)

\* Even when some nsqds are completely empty, a backoff RDY 1 probe rotates off empty
\* nsqds and eventually reaches a sibling nsqd that actually has queued messages!
BackoffProbeReachesNonEmpty ==
  (inBackoff /\ ~paused /\ ~stopping /\ maxInFlight > 0 /\ (\E c \in activeConns : hasMessages[c]))
    ~> (~inBackoff \/ paused \/ stopping \/ maxInFlight = 0
        \/ ~(\E c \in activeConns : hasMessages[c])
        \/ (\E c \in activeConns : hasMessages[c] /\ rdy[c] > 0))

\* Every lookupd-registered nsqd is eventually connected (unless unregistered or stopping)
LookupdEventuallyConnects ==
  \A c \in Conns :
    (c \in lookupdConns /\ ~stopping /\ ~stopped)
      ~> (c \in activeConns \/ c \notin lookupdConns \/ stopping \/ stopped)

\* In normal mode (maxInFlight >= |activeConns|), no active nsqd is permanently starved at RDY 0
NoNormalModeStarvation ==
  \A c \in Conns :
    (c \in activeConns /\ ~paused /\ ~inBackoff /\ ~stopping /\ maxInFlight >= Cardinality(activeConns))
      ~> (c \notin activeConns \/ paused \/ inBackoff \/ stopping \/ maxInFlight < Cardinality(activeConns) \/ rdy[c] > 0 \/ inFlight[c] > 0)

\* Whenever active conns exist with positive maxInFlight (not paused/backoff/stopping),
\* the consumer never wedges at TotalRdy = 0 /\ TotalInFlight = 0 (covers low-RDY too)
ActiveConsumerNeverWedges ==
  (activeConns # {} /\ ~paused /\ ~inBackoff /\ ~stopping /\ maxInFlight > 0)
    ~> (activeConns = {} \/ paused \/ inBackoff \/ stopping \/ maxInFlight = 0 \/ TotalRdy > 0 \/ TotalInFlight > 0)

=============================================================================
