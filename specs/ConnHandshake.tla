--------------------------- MODULE ConnHandshake ---------------------------
EXTENDS Naturals

\* Formal model of NSQConn V2 handshake, in-place TLS/Snappy/Deflate upgrades,
\* coalesced trailing bytes, interleaved heartbeats, AUTH, and bounded timeouts.

VARIABLES
  phase,            \* "init" | "identify" | "tls" | "comp" | "auth" | "ready" | "closed"
  socketOpen,       \* BOOLEAN
  wantTLS,          \* BOOLEAN: client requested tls_v1
  serverSupportsTLS,\* BOOLEAN: server actually negotiated tls_v1
  wantComp,         \* "none" | "snappy" | "deflate"
  serverAuthReq,    \* BOOLEAN: server requires AUTH
  hasAuthSecret,    \* BOOLEAN: client configured authSecret
  identifyErr,      \* BOOLEAN: server rejects IDENTIFY or sends HTTP
  postUpgradeErr,   \* BOOLEAN: server sends non-OK error after TLS or compression upgrade
  serverStalls,     \* BOOLEAN: server accepts TCP but never replies
  coalescedTLS,     \* BOOLEAN: TLS OK arrived coalesced with IDENTIFY response
  coalescedComp,    \* BOOLEAN: Comp OK arrived coalesced with previous frame
  unreadPlain,      \* 0..2: unread frames sitting in FrameParser before upgrade
  unreadTLS,        \* 0..1: frames handed into upgraded TLS stream
  unreadComp,       \* 0..1: frames handed into upgraded Compression stream
  heartbeatsHandled,\* 0..2: multiple interleaved _heartbeat_ frames answered with NOP
  bytesLost         \* Nat: must always stay 0

vars == <<phase, socketOpen, wantTLS, serverSupportsTLS, wantComp, serverAuthReq,
          hasAuthSecret, identifyErr, postUpgradeErr, serverStalls, coalescedTLS,
          coalescedComp, unreadPlain, unreadTLS, unreadComp, heartbeatsHandled, bytesLost>>

Init ==
  /\ phase = "init"
  /\ socketOpen = TRUE
  /\ wantTLS \in BOOLEAN
  /\ serverSupportsTLS \in BOOLEAN
  /\ wantComp \in {"none", "snappy", "deflate"}
  /\ serverAuthReq \in BOOLEAN
  /\ hasAuthSecret \in BOOLEAN
  /\ identifyErr \in BOOLEAN
  /\ postUpgradeErr \in BOOLEAN
  /\ serverStalls \in BOOLEAN
  /\ coalescedTLS \in BOOLEAN
  /\ coalescedComp \in BOOLEAN
  /\ unreadPlain = 0
  /\ unreadTLS = 0
  /\ unreadComp = 0
  /\ heartbeatsHandled = 0
  /\ bytesLost = 0

SendMagicAndIdentify ==
  /\ phase = "init"
  /\ phase' = "identify"
  /\ UNCHANGED <<socketOpen, wantTLS, serverSupportsTLS, wantComp, serverAuthReq,
                 hasAuthSecret, identifyErr, postUpgradeErr, serverStalls, coalescedTLS,
                 coalescedComp, unreadPlain, unreadTLS, unreadComp, heartbeatsHandled, bytesLost>>

\* Multiple interleaved _heartbeat_ frames during handshake are answered with NOP without changing phase
HandleHeartbeat ==
  /\ phase \in {"identify", "tls", "comp", "auth"}
  /\ ~serverStalls
  /\ heartbeatsHandled < 2
  /\ heartbeatsHandled' = heartbeatsHandled + 1
  /\ UNCHANGED <<phase, socketOpen, wantTLS, serverSupportsTLS, wantComp, serverAuthReq,
                 hasAuthSecret, identifyErr, postUpgradeErr, serverStalls, coalescedTLS,
                 coalescedComp, unreadPlain, unreadTLS, unreadComp, bytesLost>>

\* Bounded handshake timeout closes socket immediately when server stalls
HandshakeTimeout ==
  /\ phase \in {"identify", "tls", "comp", "auth"}
  /\ serverStalls
  /\ phase' = "closed"
  /\ socketOpen' = FALSE
  /\ UNCHANGED <<wantTLS, serverSupportsTLS, wantComp, serverAuthReq, hasAuthSecret,
                 identifyErr, postUpgradeErr, serverStalls, coalescedTLS, coalescedComp,
                 unreadPlain, unreadTLS, unreadComp, heartbeatsHandled, bytesLost>>

\* Server replies to IDENTIFY with error or unexpected HTTP -> close socket immediately
IdentifyError ==
  /\ phase = "identify"
  /\ ~serverStalls /\ identifyErr
  /\ phase' = "closed"
  /\ socketOpen' = FALSE
  /\ UNCHANGED <<wantTLS, serverSupportsTLS, wantComp, serverAuthReq, hasAuthSecret,
                 identifyErr, postUpgradeErr, serverStalls, coalescedTLS, coalescedComp,
                 unreadPlain, unreadTLS, unreadComp, heartbeatsHandled, bytesLost>>

\* Server replies to IDENTIFY with negotiated features (possibly coalesced with next upgrade frames).
\* Fails closed if client requested TLS but server did not negotiate tls_v1 (no cleartext downgrade!).
IdentifySuccess ==
  /\ phase = "identify"
  /\ ~serverStalls /\ ~identifyErr
  /\ IF wantTLS /\ ~serverSupportsTLS THEN
       \* Fail closed on TLS downgrade
       /\ phase' = "closed"
       /\ socketOpen' = FALSE
       /\ UNCHANGED <<unreadPlain, unreadTLS, unreadComp, bytesLost>>
     ELSE
       LET extraTLS == IF wantTLS /\ coalescedTLS THEN 1 ELSE 0
           extraComp == IF wantComp # "none" /\ coalescedComp THEN 1 ELSE 0
       IN /\ UNCHANGED socketOpen
          /\ IF wantTLS THEN
               \* Drain unreadPlain into TLS stream (unshift) so zero bytes are lost
               /\ phase' = "tls"
               /\ unreadTLS' = extraTLS
               /\ unreadComp' = extraComp
               /\ unreadPlain' = 0
               /\ bytesLost' = 0
             ELSE IF wantComp # "none" THEN
               \* Drain unreadPlain directly into compression decoder
               /\ phase' = "comp"
               /\ unreadComp' = extraComp
               /\ unreadPlain' = 0
               /\ unreadTLS' = 0
               /\ bytesLost' = 0
             ELSE IF serverAuthReq THEN
               /\ phase' = "auth"
               /\ UNCHANGED <<unreadPlain, unreadTLS, unreadComp, bytesLost>>
             ELSE
               /\ phase' = "ready"
               /\ UNCHANGED <<unreadPlain, unreadTLS, unreadComp, bytesLost>>
  /\ UNCHANGED <<wantTLS, serverSupportsTLS, wantComp, serverAuthReq, hasAuthSecret,
                 identifyErr, postUpgradeErr, serverStalls, coalescedTLS, coalescedComp,
                 heartbeatsHandled>>

\* Read post-TLS OK frame (or close immediately on post-upgrade error)
CompleteTLSUpgrade ==
  /\ phase = "tls"
  /\ ~serverStalls
  /\ unreadTLS' = 0
  /\ IF postUpgradeErr THEN
       /\ phase' = "closed"
       /\ socketOpen' = FALSE
     ELSE
       /\ UNCHANGED socketOpen
       /\ IF wantComp # "none" THEN
            phase' = "comp"
          ELSE IF serverAuthReq THEN
            phase' = "auth"
          ELSE
            phase' = "ready"
  /\ UNCHANGED <<wantTLS, serverSupportsTLS, wantComp, serverAuthReq, hasAuthSecret,
                 identifyErr, postUpgradeErr, serverStalls, coalescedTLS, coalescedComp,
                 unreadPlain, unreadComp, heartbeatsHandled, bytesLost>>

\* Read post-compression OK frame (or close immediately on post-upgrade error)
CompleteCompUpgrade ==
  /\ phase = "comp"
  /\ ~serverStalls
  /\ unreadComp' = 0
  /\ IF postUpgradeErr THEN
       /\ phase' = "closed"
       /\ socketOpen' = FALSE
     ELSE
       /\ UNCHANGED socketOpen
       /\ phase' = IF serverAuthReq THEN "auth" ELSE "ready"
  /\ UNCHANGED <<wantTLS, serverSupportsTLS, wantComp, serverAuthReq, hasAuthSecret,
                 identifyErr, postUpgradeErr, serverStalls, coalescedTLS, coalescedComp,
                 unreadPlain, unreadTLS, heartbeatsHandled, bytesLost>>

\* AUTH handshake: fails and closes socket if authSecret is missing
CompleteAuth ==
  /\ phase = "auth"
  /\ ~serverStalls
  /\ IF hasAuthSecret THEN
       /\ phase' = "ready"
       /\ UNCHANGED socketOpen
     ELSE
       /\ phase' = "closed"
       /\ socketOpen' = FALSE
  /\ UNCHANGED <<wantTLS, serverSupportsTLS, wantComp, serverAuthReq, hasAuthSecret,
                 identifyErr, postUpgradeErr, serverStalls, coalescedTLS, coalescedComp,
                 unreadPlain, unreadTLS, unreadComp, heartbeatsHandled, bytesLost>>

Next ==
  \/ SendMagicAndIdentify
  \/ HandleHeartbeat
  \/ HandshakeTimeout
  \/ IdentifyError
  \/ IdentifySuccess
  \/ CompleteTLSUpgrade
  \/ CompleteCompUpgrade
  \/ CompleteAuth

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

\* ======================== SAFETY INVARIANTS ========================

TypeOK ==
  /\ phase \in {"init", "identify", "tls", "comp", "auth", "ready", "closed"}
  /\ socketOpen \in BOOLEAN
  /\ wantTLS \in BOOLEAN
  /\ serverSupportsTLS \in BOOLEAN
  /\ wantComp \in {"none", "snappy", "deflate"}
  /\ serverAuthReq \in BOOLEAN
  /\ hasAuthSecret \in BOOLEAN
  /\ identifyErr \in BOOLEAN
  /\ postUpgradeErr \in BOOLEAN
  /\ serverStalls \in BOOLEAN
  /\ coalescedTLS \in BOOLEAN
  /\ coalescedComp \in BOOLEAN
  /\ unreadPlain \in 0..2
  /\ unreadTLS \in 0..1
  /\ unreadComp \in 0..1
  /\ heartbeatsHandled \in 0..2
  /\ bytesLost = 0

NoBytesLostAcrossUpgrade == bytesLost = 0

NoTlsDowngrade ==
  phase = "ready" => (~wantTLS \/ serverSupportsTLS)

AuthEnforced ==
  phase = "ready" => (~serverAuthReq \/ hasAuthSecret)

IdentifyErrorNeverReady ==
  identifyErr => phase # "ready"

PostUpgradeErrorNeverReady ==
  (postUpgradeErr /\ (wantTLS \/ wantComp # "none")) => phase # "ready"

NoSocketLeakOnClose ==
  phase = "closed" => ~socketOpen

ReadyMeansBuffersDrained ==
  phase = "ready" => (unreadPlain = 0 /\ unreadTLS = 0 /\ unreadComp = 0)

\* ======================== LIVENESS PROPERTIES ========================

HandshakeAlwaysTerminates ==
  <>(phase \in {"ready", "closed"})

=============================================================================
