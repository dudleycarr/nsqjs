-------------------- MODULE ConsumerConnMembership --------------------
EXTENDS Naturals, FiniteSets

\* Formal model of Consumer connection membership & lifecycle races:
\* - direct connectToNSQD() / disconnectFromNSQD() (#directNsqds + #reconnectTimers)
\* - nsqlookupd background discovery (#lookupdConns)
\* - in-flight handshakes (#pendingConns: Map<addr, conn>)
\* - concurrent disconnectFromNSQD() or stop() aborting pending handshakes
\* - preventing ghost connections, duplicate sockets, or leaked #pendingConns

CONSTANTS
  Addrs  \* Set of nsqd addresses, e.g. {"a1", "a2"}

VARIABLES
  conns,           \* SUBSET Addrs: active open connections (#conns)
  pendingConns,    \* SUBSET Addrs: in-flight connect/subscribe handshakes (#pendingConns)
  pendingAborted,  \* SUBSET Addrs: pending handshakes aborted by disconnect/stop
  directNsqds,     \* SUBSET Addrs: direct reconnect set (#directNsqds)
  reconnectTimers, \* SUBSET Addrs: scheduled reconnect timers (#reconnectTimers)
  lookupdAddrs,    \* SUBSET Addrs: addresses currently advertised by nsqlookupd
  lookupdPolling,  \* BOOLEAN: async HTTP lookupd query currently in flight
  stopping,        \* BOOLEAN: consumer.stop() initiated
  stopped          \* BOOLEAN: consumer.stop() completed

vars == <<conns, pendingConns, pendingAborted, directNsqds, reconnectTimers,
          lookupdAddrs, lookupdPolling, stopping, stopped>>

Init ==
  /\ conns = {}
  /\ pendingConns = {}
  /\ pendingAborted = {}
  /\ directNsqds = {}
  /\ reconnectTimers = {}
  /\ lookupdAddrs = {}
  /\ lookupdPolling = FALSE
  /\ stopping = FALSE
  /\ stopped = FALSE

\* User calls connectToNSQD(a): registers in directNsqds immediately and starts handshake
\* if not already connected or pending (and clears any pending reconnect timer).
DirectConnectStart(a) ==
  /\ ~stopping /\ ~stopped
  /\ directNsqds' = directNsqds \cup {a}
  /\ reconnectTimers' = reconnectTimers \ {a}
  /\ IF a \notin conns /\ a \notin pendingConns THEN
       /\ pendingConns' = pendingConns \cup {a}
       /\ pendingAborted' = pendingAborted \ {a}
     ELSE
       UNCHANGED <<pendingConns, pendingAborted>>
  /\ UNCHANGED <<conns, lookupdAddrs, lookupdPolling, stopping, stopped>>

\* nsqlookupd registers / unregisters address a
LookupdRegister(a) ==
  /\ ~stopping /\ ~stopped
  /\ a \notin lookupdAddrs
  /\ lookupdAddrs' = lookupdAddrs \cup {a}
  /\ UNCHANGED <<conns, pendingConns, pendingAborted, directNsqds,
                 reconnectTimers, lookupdPolling, stopping, stopped>>

LookupdUnregister(a) ==
  /\ ~stopping /\ ~stopped
  /\ a \in lookupdAddrs
  /\ lookupdAddrs' = lookupdAddrs \ {a}
  /\ UNCHANGED <<conns, pendingConns, pendingAborted, directNsqds,
                 reconnectTimers, lookupdPolling, stopping, stopped>>

\* Background lookupd HTTP poll starts
LookupdPollStart ==
  /\ ~stopping /\ ~stopped
  /\ ~lookupdPolling
  /\ lookupdPolling' = TRUE
  /\ UNCHANGED <<conns, pendingConns, pendingAborted, directNsqds,
                 reconnectTimers, lookupdAddrs, stopping, stopped>>

\* Background lookupd HTTP poll completes:
\* If stop() began while fetch was in flight, suppresses connecting/erroring (no ghost conns!).
LookupdPollFinish(a) ==
  /\ lookupdPolling
  /\ lookupdPolling' = FALSE
  /\ IF ~stopping /\ ~stopped /\ a \in lookupdAddrs /\ a \notin conns /\ a \notin pendingConns THEN
       /\ pendingConns' = pendingConns \cup {a}
       /\ pendingAborted' = pendingAborted \ {a}
       /\ reconnectTimers' = reconnectTimers \ {a}
     ELSE
       UNCHANGED <<pendingConns, pendingAborted, reconnectTimers>>
  /\ UNCHANGED <<conns, directNsqds, lookupdAddrs, stopping, stopped>>

\* Pending handshake completes connect() + subscribe():
\* If aborted by disconnectFromNSQD(a) or stop(), discard socket immediately (no ghost conn!).
HandshakeComplete(a) ==
  /\ a \in pendingConns
  /\ pendingConns' = pendingConns \ {a}
  /\ pendingAborted' = pendingAborted \ {a}
  /\ IF stopping \/ stopped \/ a \in pendingAborted THEN
       UNCHANGED conns
     ELSE
       conns' = conns \cup {a}
  /\ UNCHANGED <<directNsqds, reconnectTimers, lookupdAddrs, lookupdPolling, stopping, stopped>>

\* Pending handshake fails (TCP dial/auth/TLS error):
\* Clears pendingConns; if still a directNsqd (and not aborted/stopping), schedules reconnect!
HandshakeFail(a) ==
  /\ a \in pendingConns
  /\ pendingConns' = pendingConns \ {a}
  /\ pendingAborted' = pendingAborted \ {a}
  /\ IF ~stopping /\ ~stopped /\ a \in directNsqds /\ a \notin pendingAborted /\ a \notin conns THEN
       reconnectTimers' = reconnectTimers \cup {a}
     ELSE
       UNCHANGED reconnectTimers
  /\ UNCHANGED <<conns, directNsqds, lookupdAddrs, lookupdPolling, stopping, stopped>>

\* User calls disconnectFromNSQD(a): removes from directNsqds, cancels timer,
\* closes active conn, AND aborts any in-flight pending handshake for a!
DisconnectFromNSQD(a) ==
  /\ ~stopped
  /\ (a \in directNsqds \/ a \in reconnectTimers \/ a \in conns \/ a \in pendingConns)
  /\ directNsqds' = directNsqds \ {a}
  /\ reconnectTimers' = reconnectTimers \ {a}
  /\ conns' = conns \ {a}
  /\ pendingAborted' = IF a \in pendingConns THEN pendingAborted \cup {a} ELSE pendingAborted
  /\ UNCHANGED <<pendingConns, lookupdAddrs, lookupdPolling, stopping, stopped>>

\* Unexpected socket close on active connection a:
\* Removes from conns; schedules reconnect timer ONLY if still in directNsqds and not stopping
UnexpectedDrop(a) ==
  /\ a \in conns
  /\ conns' = conns \ {a}
  /\ IF ~stopping /\ ~stopped /\ a \in directNsqds /\ a \notin pendingConns THEN
       reconnectTimers' = reconnectTimers \cup {a}
     ELSE
       UNCHANGED reconnectTimers
  /\ UNCHANGED <<pendingConns, pendingAborted, directNsqds, lookupdAddrs,
                 lookupdPolling, stopping, stopped>>

\* Scheduled direct reconnect timer fires
ReconnectTimerFire(a) ==
  /\ a \in reconnectTimers
  /\ ~stopping /\ ~stopped
  /\ reconnectTimers' = reconnectTimers \ {a}
  /\ IF a \in directNsqds /\ a \notin conns /\ a \notin pendingConns THEN
       /\ pendingConns' = pendingConns \cup {a}
       /\ pendingAborted' = pendingAborted \ {a}
     ELSE
       UNCHANGED <<pendingConns, pendingAborted>>
  /\ UNCHANGED <<conns, directNsqds, lookupdAddrs, lookupdPolling, stopping, stopped>>

\* stop() initiated: cancels all timers, clears directNsqds, aborts all pending handshakes
BeginStop ==
  /\ ~stopping /\ ~stopped
  /\ stopping' = TRUE
  /\ directNsqds' = {}
  /\ reconnectTimers' = {}
  /\ pendingAborted' = pendingConns
  /\ UNCHANGED <<conns, pendingConns, lookupdAddrs, lookupdPolling, stopped>>

\* stop() completes: closes all active conns once pending handshakes have aborted/unwound
CompleteStop ==
  /\ stopping /\ ~stopped
  /\ pendingConns = {}
  /\ stopped' = TRUE
  /\ conns' = {}
  /\ pendingAborted' = {}
  /\ UNCHANGED <<pendingConns, directNsqds, reconnectTimers, lookupdAddrs, lookupdPolling, stopping>>

Next ==
  \/ \E a \in Addrs : DirectConnectStart(a)
  \/ \E a \in Addrs : LookupdRegister(a)
  \/ \E a \in Addrs : LookupdUnregister(a)
  \/ LookupdPollStart
  \/ \E a \in Addrs : LookupdPollFinish(a)
  \/ \E a \in Addrs : HandshakeComplete(a)
  \/ \E a \in Addrs : HandshakeFail(a)
  \/ \E a \in Addrs : DisconnectFromNSQD(a)
  \/ \E a \in Addrs : UnexpectedDrop(a)
  \/ \E a \in Addrs : ReconnectTimerFire(a)
  \/ BeginStop
  \/ CompleteStop

Fairness ==
  /\ \A a \in Addrs : WF_vars(HandshakeComplete(a) \/ HandshakeFail(a))
  /\ \A a \in Addrs : WF_vars(ReconnectTimerFire(a))
  /\ WF_vars(\E a \in Addrs : LookupdPollFinish(a))
  /\ WF_vars(CompleteStop)

Spec == Init /\ [][Next]_vars /\ Fairness

\* ======================== SAFETY INVARIANTS ========================

TypeOK ==
  /\ conns \subseteq Addrs
  /\ pendingConns \subseteq Addrs
  /\ pendingAborted \subseteq pendingConns
  /\ directNsqds \subseteq Addrs
  /\ reconnectTimers \subseteq Addrs
  /\ lookupdAddrs \subseteq Addrs
  /\ lookupdPolling \in BOOLEAN
  /\ stopping \in BOOLEAN
  /\ stopped \in BOOLEAN

\* Never have both an active socket AND a pending handshake for the same address
NoDuplicateSocket ==
  conns \cap pendingConns = {}

\* Reconnect timers only exist for registered directNsqds not currently connected/pending
ReconnectTimersClean ==
  /\ reconnectTimers \subseteq directNsqds
  /\ reconnectTimers \cap conns = {}
  /\ reconnectTimers \cap pendingConns = {}

\* After stop() completes, zero active conns, zero pending handshakes, zero direct/timers
StoppedCompletelyClean ==
  stopped => (conns = {} /\ pendingConns = {} /\ directNsqds = {} /\ reconnectTimers = {})

\* ======================== LIVENESS PROPERTIES ========================

\* #pendingConns never leaks: every in-flight handshake eventually clears
PendingNeverLeaks ==
  \A a \in Addrs : (a \in pendingConns) ~> (a \notin pendingConns)

\* stop() always finishes cleanly even when handshakes/timers/lookupd were active
StopAlwaysFinishes ==
  stopping ~> stopped

=============================================================================
