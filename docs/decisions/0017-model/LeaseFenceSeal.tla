-------------------------- MODULE LeaseFenceSeal --------------------------
(* Bounded model of coordinator HA (ADR 0016): the lease directory, the     *)
(* worker fence, and the per-generation seals of a staged query.            *)
(*                                                                          *)
(* Each action is one directory operation or one step under a process's own *)
(* lock, so a process may pause between any two of them. link, unlink and   *)
(* readdir are linearizable. Code counterparts:                             *)
(*   List..Finish       DirLeaseStore::{current,claim}, Leadership::try_lead*)
(*   WStart..WWrite     Fence::{admit,publish}                              *)
(*   SealRead..Commit   StageCommits::{seal,commit}                         *)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
  Coords,       \* coordinator incarnations; a restarted one is another member
  Fast, Skew,   \* coordinators whose clock runs Skew ahead of the others
  TTL, Grace,   \* lease TTL; how long a damaged version counts as live
  Keep,         \* claiming v prunes v-2*Keep .. v-Keep-1 (Keep = 8 in the code)
  MaxVersion, MaxTime, MaxCrashes, MaxTears, MaxRestarts,
  Worker,       \* "dir" (mounts the lease directory), "mem", "old", "none"
  Staged,       \* whether coordinators run a staged query (one stage)
  \* The fences. TRUE is the shipped protocol; FALSE weakens one.
  ExclusiveLink, WithdrawStale, SyncBeforeAck, LockAcrossWrite, SealFirst

ASSUME Worker \in {"dir", "mem", "old", "none"}

VARIABLES
  dir, dur,            \* version files: visible, and as last synced
  now, crashes, tears, restarts,
  co,                  \* each coordinator's store call in progress
  tok, lost, ack,      \* Leadership: generation, fenced for good, last grant's expiry
  acked, reissued,     \* ghost: tokens acknowledged; one was granted twice
  high, seen,          \* worker: high-water mark; ghost that survives restarts
  wk, adm, landed,     \* worker: locked step, admitted work, ghost of the last write
  seals, recs, late, sp \* seals, commit records, ghost of late ones, seal in progress

lease == <<dir, dur, co, tok, lost, ack, acked, reissued>>
env   == <<now, crashes, tears>>
work  == <<high, seen, wk, adm, landed, restarts>>
stage == <<seals, recs, late, sp>>
vars  == <<lease, env, work, stage>>

Versions == 1..MaxVersion
NoFile   == [h |-> "none", tok |-> 0, exp |-> 0, at |-> 0]
Idle     == [pc |-> "idle", op |-> "acquire", t |-> 0, v |-> 0, new |-> NoFile, take |-> FALSE]
WIdle    == [pc |-> "idle", op |-> "admit", tok |-> 0, v |-> 0]
NoWrite  == [tok |-> 0, high |-> 0, current |-> 0, sealed |-> 0]
NoSeal   == [pc |-> "closed", n |-> 0, from |-> 0]

Max(S)     == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x
Present    == {v \in Versions : dir[v] # NoFile}
Highest    == Max(Present)
Clock(c)   == now + (IF c \in Fast THEN Skew ELSE 0)
Holders    == {c \in Coords : ack[c] > Clock(c)}
Sealed     == IF seals = <<>> THEN 0 ELSE seals[Len(seals)].gen

Init ==
  /\ dir = [v \in Versions |-> NoFile] /\ dur = dir
  /\ now = 1 /\ crashes = 0 /\ tears = 0 /\ restarts = 0
  /\ co = [c \in Coords |-> Idle]
  /\ tok = [c \in Coords |-> 0] /\ lost = [c \in Coords |-> FALSE]
  /\ ack = [c \in Coords |-> 0]
  /\ acked = {} /\ reissued = FALSE
  /\ high = 0 /\ seen = 0 /\ wk = WIdle /\ adm = {} /\ landed = NoWrite
  /\ seals = <<>> /\ recs = {} /\ late = {}
  /\ sp = [c \in Coords |-> NoSeal]

----------------------------------------------------------------------------
(* Environment *)

Tick == now < MaxTime /\ now' = now + 1
        /\ UNCHANGED <<crashes, tears, lease, work, stage>>

(* The directory's host crashes: each unsynced change survives or not.      *)
(* Assumed: a store call spanning the crash returns an error.               *)
Crash ==
  /\ crashes < MaxCrashes /\ crashes' = crashes + 1
  /\ \E S \in SUBSET {v \in Versions : dir[v] # dur[v]} :
       dir' = [v \in Versions |-> IF v \in S THEN dir[v] ELSE dur[v]]
  /\ dur' = dir'
  /\ co' = [c \in Coords |-> Idle]
  /\ UNCHANGED <<now, tears, tok, lost, ack, acked, reissued, work, stage>>

(* Storage damages the highest version: it reads as a live lease of nobody, *)
(* with its version as token, until Grace after it was written.             *)
Tear ==
  /\ tears < MaxTears /\ Highest # 0 /\ dir[Highest].h # "torn"
  /\ tears' = tears + 1
  /\ LET f == [h |-> "torn", tok |-> Highest, exp |-> dir[Highest].at + Grace,
               at |-> dir[Highest].at]
     IN dir' = [dir EXCEPT ![Highest] = f] /\ dur' = [dur EXCEPT ![Highest] = f]
  /\ UNCHANGED <<now, crashes, co, tok, lost, ack, acked, reissued, work, stage>>

----------------------------------------------------------------------------
(* Coordinator: Leadership::try_lead and release over DirLeaseStore *)

StartAcquire(c) ==
  /\ co[c].pc = "idle" /\ ~lost[c]
  /\ co' = [co EXCEPT ![c] = [Idle EXCEPT !.pc = "list", !.t = Clock(c)]]
  /\ UNCHANGED <<dir, dur, tok, lost, ack, acked, reissued>>

StartRelease(c) ==
  /\ co[c].pc = "idle" /\ ~lost[c] /\ ack[c] # 0
  /\ lost' = [lost EXCEPT ![c] = TRUE] /\ ack' = [ack EXCEPT ![c] = 0]
  /\ co' = [co EXCEPT ![c] = [Idle EXCEPT !.pc = "list", !.op = "release", !.new.tok = tok[c]]]
  /\ UNCHANGED <<dir, dur, tok, acked, reissued>>

List(c) ==
  /\ co[c].pc = "list"
  /\ co' = [co EXCEPT ![c].pc = "read", ![c].v = Highest]
  /\ UNCHANGED <<dir, dur, tok, lost, ack, acked, reissued>>

(* The call ended without a grant. *)
Refuse(c) ==
  /\ co' = [co EXCEPT ![c] = Idle]
  /\ lost' = [lost EXCEPT ![c] = @ \/ tok[c] # 0]
  /\ UNCHANGED <<tok, ack, acked, reissued>>

Read(c) ==
  LET v == co[c].v
      f == IF v = 0 THEN NoFile ELSE dir[v]
      live == f.exp > co[c].t
      claim(new, take) == co' = [co EXCEPT ![c].pc = "link", ![c].v = v + 1,
                                           ![c].new = new, ![c].take = take]
      same == UNCHANGED <<tok, lost, ack, acked, reissued>>
  IN
  /\ co[c].pc = "read" /\ UNCHANGED <<dir, dur>>
  /\ IF v # 0 /\ f = NoFile THEN   \* pruned since the listing: list again
       co' = [co EXCEPT ![c].pc = "list"] /\ same
     ELSE IF co[c].op = "release" THEN
       IF f.h = c /\ f.tok = co[c].new.tok
       THEN claim([f EXCEPT !.exp = 0, !.at = now], FALSE) /\ same
       ELSE Refuse(c)
     ELSE IF live /\ f.h # c THEN Refuse(c)
     ELSE IF live
       THEN claim([f EXCEPT !.exp = co[c].t + TTL, !.at = co[c].t], FALSE) /\ same
       ELSE claim([h |-> c, tok |-> v + 1, exp |-> co[c].t + TTL, at |-> co[c].t], TRUE) /\ same

Link(c) ==
  LET v == co[c].v IN
  /\ co[c].pc = "link" /\ v \in Versions
  /\ IF ExclusiveLink /\ dir[v] # NoFile
     THEN Refuse(c) /\ UNCHANGED <<dir, dur>>
     ELSE /\ dir' = [dir EXCEPT ![v] = co[c].new]
          /\ co' = [co EXCEPT ![c].pc = "check"]
          /\ UNCHANGED <<dur, tok, lost, ack, acked, reissued>>

Check(c) ==
  /\ co[c].pc = "check"
  /\ co' = [co EXCEPT ![c].pc =
              IF WithdrawStale /\ Highest > co[c].v THEN "withdraw" ELSE "sync"]
  /\ UNCHANGED <<dir, dur, tok, lost, ack, acked, reissued>>

Withdraw(c) ==
  /\ co[c].pc = "withdraw"
  /\ dir' = [dir EXCEPT ![co[c].v] = NoFile] /\ dur' = dur
  /\ Refuse(c)

Sync(c) ==
  /\ co[c].pc = "sync"
  /\ dur' = IF SyncBeforeAck THEN dir ELSE dur
  /\ co' = [co EXCEPT ![c].pc = "finish"]
  /\ UNCHANGED <<dir, tok, lost, ack, acked, reissued>>

(* Prune, then return the grant to Leadership. A token other than the one   *)
(* this coordinator leads under is handed straight back.                    *)
Finish(c) ==
  LET v == co[c].v
      new == co[c].new
  IN
  /\ co[c].pc = "finish" /\ dur' = dur
  /\ dir' = [w \in Versions |->
               IF w + 2 * Keep >= v /\ w + Keep < v THEN NoFile ELSE dir[w]]
  /\ IF co[c].op = "release"
     THEN co' = [co EXCEPT ![c] = Idle] /\ UNCHANGED <<tok, lost, ack, acked, reissued>>
     ELSE /\ acked' = acked \cup {new.tok}
          /\ reissued' = (reissued \/ (co[c].take /\ new.tok \in acked))
          /\ IF tok[c] \in {0, new.tok}
             THEN /\ tok' = [tok EXCEPT ![c] = new.tok]
                  /\ ack' = [ack EXCEPT ![c] = new.exp]
                  /\ co' = [co EXCEPT ![c] = Idle] /\ lost' = lost
             ELSE /\ lost' = [lost EXCEPT ![c] = TRUE]
                  /\ ack' = [ack EXCEPT ![c] = 0] /\ tok' = tok
                  /\ co' = [co EXCEPT ![c] = [Idle EXCEPT !.pc = "list",
                              !.op = "release", !.new.tok = new.tok]]

Coordinator(c) ==
  /\ \/ StartAcquire(c) \/ StartRelease(c) \/ List(c) \/ Read(c) \/ Link(c)
     \/ Check(c) \/ Withdraw(c) \/ Sync(c) \/ Finish(c)
  /\ UNCHANGED <<env, work, stage>>

----------------------------------------------------------------------------
(* Worker. An assignment may arrive at any time once its token was led      *)
(* under, any number of times: that covers delay and retry.                 *)

Sent == {tok[c] : c \in Coords} \ {0}

WStart ==
  /\ wk.pc = "idle"
  /\ \/ \E t \in Sent \ adm : wk' = [pc |-> "list", op |-> "admit", tok |-> t, v |-> 0]
     \/ \E t \in adm : wk' = [pc |-> "list", op |-> "publish", tok |-> t, v |-> 0]
  /\ UNCHANGED <<high, seen, adm, landed, restarts>>

WList ==
  /\ wk.pc = "list" /\ wk' = [wk EXCEPT !.pc = "check", !.v = Highest]
  /\ UNCHANGED <<high, seen, adm, landed, restarts>>

WCheck ==
  LET token == IF wk.v = 0 THEN 0 ELSE dir[wk.v].tok
      pass == CASE Worker = "old" -> TRUE
                [] Worker = "mem" -> wk.tok >= high
                [] Worker = "dir" -> wk.tok >= high /\ wk.tok = token
  IN
  /\ wk.pc = "check"
  /\ IF Worker = "dir" /\ wk.v # 0 /\ dir[wk.v] = NoFile
     THEN wk' = [wk EXCEPT !.pc = "list"] /\ UNCHANGED <<high, seen, adm>>
     ELSE IF ~pass THEN wk' = WIdle /\ adm' = adm \ {wk.tok} /\ UNCHANGED <<high, seen>>
     ELSE IF wk.op = "publish"
       THEN wk' = [wk EXCEPT !.pc = "write"] /\ UNCHANGED <<high, seen, adm>>
     ELSE /\ wk' = WIdle /\ adm' = adm \cup {wk.tok}
          /\ high' = Max({high, wk.tok}) /\ seen' = Max({seen, wk.tok})
  /\ UNCHANGED <<landed, restarts>>

WWrite ==
  /\ wk.pc = "write"
  /\ landed' = [tok |-> wk.tok, high |-> seen, current |-> Max(acked), sealed |-> Sealed]
  /\ adm' = adm \ {wk.tok} /\ wk' = WIdle
  /\ UNCHANGED <<high, seen, restarts>>

(* Without the lock held across the write, another assignment is admitted   *)
(* between a publish's check and its write.                                 *)
WUnlocked ==
  /\ ~LockAcrossWrite /\ wk.pc = "write"
  /\ \E t \in Sent \ adm :
       /\ t >= high /\ (Worker = "dir" => Highest # 0 /\ dir[Highest].tok = t)
       /\ adm' = adm \cup {t} /\ high' = t /\ seen' = Max({seen, t})
  /\ UNCHANGED <<wk, landed, restarts>>

(* A restart loses the high-water mark and the work in progress. *)
WRestart ==
  /\ restarts < MaxRestarts /\ restarts' = restarts + 1
  /\ high' = 0 /\ adm' = {} /\ wk' = WIdle /\ UNCHANGED <<seen, landed>>

WorkerStep ==
  /\ Worker # "none"
  /\ WStart \/ WList \/ WCheck \/ WWrite \/ WUnlocked \/ WRestart
  /\ UNCHANGED <<lease, env, stage>>

----------------------------------------------------------------------------
(* Staged query with one stage. A coordinator checked its lease some time   *)
(* before these steps and may have lost it since.                           *)

SealRead(c) ==
  /\ sp[c].pc \in {"closed", "retry"} /\ tok[c] # 0 /\ Sealed < tok[c]
  /\ sp' = [sp EXCEPT ![c] = [pc |-> "scan", n |-> Len(seals), from |-> 0]]
  /\ UNCHANGED <<seals, recs, late>>

SealScan(c) ==
  LET n == sp[c].n
      own == IF n = 0 THEN 0 ELSE seals[n].gen
  IN
  /\ sp[c].pc = "scan"
  /\ sp' = [sp EXCEPT ![c].pc = "link", ![c].from =
              IF n = 0 THEN 0 ELSE IF own \in recs THEN own ELSE seals[n].from]
  /\ UNCHANGED <<seals, recs, late>>

SealLink(c) ==
  /\ sp[c].pc = "link"
  /\ IF Len(seals) = sp[c].n
     THEN /\ seals' = Append(seals, [gen |-> tok[c], from |-> sp[c].from])
          /\ sp' = [sp EXCEPT ![c].pc = "open"]
     ELSE sp' = [sp EXCEPT ![c].pc = "retry"] /\ seals' = seals
  /\ UNCHANGED <<recs, late>>

Commit(c) ==
  /\ sp[c].pc = "open" /\ tok[c] \notin recs
  /\ recs' = recs \cup {tok[c]}
  /\ late' = IF Sealed > tok[c] THEN late \cup {tok[c]} ELSE late
  /\ UNCHANGED <<seals, sp>>

(* Weakened: a generation's inheritance is not fixed by its seal; it looks  *)
(* for earlier records again whenever it opens the query.                   *)
Reopen(c) ==
  /\ ~SealFirst /\ sp[c].pc = "open"
  /\ \E g \in recs : g < tok[c] /\ sp[c].from < g
       /\ sp' = [sp EXCEPT ![c].from = g]
  /\ UNCHANGED <<seals, recs, late>>

StageStep(c) ==
  /\ Staged
  /\ SealRead(c) \/ SealScan(c) \/ SealLink(c) \/ Commit(c) \/ Reopen(c)
  /\ UNCHANGED <<lease, env, work>>

----------------------------------------------------------------------------
Next == Tick \/ Crash \/ Tear \/ WorkerStep
        \/ \E c \in Coords : Coordinator(c) \/ StageStep(c)
Spec == Init /\ [][Next]_vars
Symmetry == Permutations(Coords)

(* Invariants *)

OneHolder == Cardinality(Holders) <= 1            \* no two unexpired leases
TokenNeverReissued == ~reissued
AckedBelowHighest == Max(acked) <= Highest

\* A write is never older than an assignment the same worker already admitted.
PublishNotBelowAdmitted == landed.tok >= landed.high
\* Stronger: never older than the newest acknowledged generation anywhere.
PublishCurrent == landed.tok >= landed.current
\* Between the two: never older than the generation that last sealed the query.
PublishNotBelowSeal == landed.tok >= landed.sealed

\* No generation uses a commit published after a newer generation sealed.
NoLateAdoption ==
  /\ \A i \in 1..Len(seals) : seals[i].from \notin late
  /\ \A c \in Coords : sp[c].pc = "open" => sp[c].from \notin late
SealsRise == \A i \in 1..Len(seals) - 1 : seals[i].gen < seals[i + 1].gen
\* Expected to break: shows that the bounds reach a third sealing generation.
FewerThanThreeSeals == Len(seals) < 3
============================================================================
