# ADR 0017: Keep a checked model of the lease, fence, and seals

- Status: Accepted
- Date: 2026-12-29
- Supersedes: none
- Source: [Issue #415](https://github.com/Sannrox/mizuchi/issues/415)
- Related: [ADR 0016](0016-fenced-coordinator-lease.md),
  [Issue #420](https://github.com/Sannrox/mizuchi/issues/420),
  [Issue #421](https://github.com/Sannrox/mizuchi/issues/421)

## Context

ADR 0016 rests on three mechanisms: the lease directory, the worker fence,
and the per-generation seals of a staged query. Their tests sample a few
interleavings. Issue #415 asks whether a bounded model reaches two holders
of an unexpired lease, a token reissued after an acknowledged grant, or a
publish or adopted stage from a generation below the current one.

It reaches two of them in the protocol at `8de1234`: an old generation's
publish, and, for a lease TTL above 60 s with a damaged lease file, two
holders. It found no reissued token and no late adoption within the bounds
below.

## Decision

1. Keep the model beside this record and change it together with the
   protocol: [`LeaseFenceSeal.tla`](0017-model/LeaseFenceSeal.tla) and its
   runner [`check.sh`](0017-model/check.sh). Existing tests stay as the
   runtime check.
2. Narrow the publish promise (violation 1). A write is never older than an
   assignment the same worker has already admitted. A write that lands after
   a takeover is confined to its own generation's files and session; that
   isolation needs a test. The limits ADR 0016 already states remain: a
   worker without the lease directory forgets what it admitted when it
   restarts, and an old worker has no fence.
3. Cap the lease TTL at the grace of a damaged lease file, 60 s
   (violation 2). `DirLeaseStore` refuses a longer TTL.

This record changes neither the code nor ADR 0016; both still need the
fixes. #420 corrects the wording in ADR 0016 and the `Fence` comments and
adds the isolation test. #421 adds the cap. Until #420 lands, ADR 0016
promises more than the code does.

## What the model assumes

- `link`, `unlink`, and `readdir` on the shared directory are linearizable,
  as ADR 0016 relies on. A mount that serves stale listings is not covered.
- A process may pause for any time between two directory operations, or
  between a check and the write that follows it.
- A crash of the directory's host keeps or loses each unsynced change
  independently, and a store call that spans the crash returns an error.
- Crashes and damage affect the lease directory only. Lost or damaged seals,
  commit records, and stage outputs are not modeled.
- One worker and one stage: each fence is local to its worker, and stages
  are adopted independently. Pruning keeps 1 old version instead of 8, so
  a small run reaches it.
- An assignment may arrive at any time after its token was granted, any
  number of times.
- The rolling-deploy window is a worker that admits everything. Unfenced
  assignments from an old coordinator are not modeled.

## What holds

Exhaustive within exactly these bounds; nothing is claimed beyond them.
Every case allows a paused contender, renewal races, release, and takeover.
Pruning starts at the third version, so every case includes it.

- `OneHolder`: at most one coordinator has an acknowledged, unexpired lease.
- `TokenNeverReissued`: no takeover is acknowledged with a token that was
  already acknowledged.
- `AckedBelowHighest`: no acknowledged token exceeds the highest version.
- `PublishNotBelowAdmitted`: a write is never older than an assignment the
  same worker already admitted.
- `NoLateAdoption`: no generation uses a commit published after a newer
  generation sealed. `SealsRise`: seal generations strictly increase.

| Case | Coordinators | Versions, clock steps, TTL | Also | Holds | Distinct states |
| --- | --- | --- | --- | --- | --- |
| `lease` | 3 | 4, 4, 2 | 1 host crash, 1 damaged file (grace 2) | the three lease invariants | 28,452,730 |
| `fence-dir` | 2 | 4, 4, 2 | worker with the lease directory, 1 host crash, 1 worker restart | lease invariants, `PublishNotBelowAdmitted` | 43,744,451 |
| `fence-mem` | 2 | 4, 4, 2 | worker without it, 1 host crash, no worker restart | lease invariants, `PublishNotBelowAdmitted` | 17,137,621 |
| `fence-skew` | 2 | 4, 4, 2 | one clock ahead by a full TTL, worker with the lease directory | `TokenNeverReissued`, `PublishNotBelowAdmitted` | 23,617,881 |
| `long-ttl-fence` | 2 | 4, 4, 3 | worker with the lease directory, 1 damaged file (grace 1) | `TokenNeverReissued`, `PublishNotBelowAdmitted` | 29,628,671 |
| `seal` | 3 | 3, 3, 1 | staged query, up to three sealing generations | lease invariants, `NoLateAdoption`, `SealsRise` | 8,730,178 |
| `rolling-old` | 2 | 3, 3, 1 | staged query, old worker | lease invariants, `NoLateAdoption`, `SealsRise` | 55,219,724 |

During the rolling-deploy window the lease and seal invariants therefore
still hold, because coordinators alone enforce them. The worker fence does
not (`old-worker`), as ADR 0016 already states. The model also reproduces
two other known limits: two holders under clock skew (`skew`), and an old
write after a restart of a worker without the lease directory
(`mem-restart`).

## Violation 1: a superseded generation's write lands

`PublishCurrent` (a write is never older than the newest acknowledged
token) and `PublishNotBelowSeal` (nor older than the last seal) fail for a
worker that mounts the lease directory, with no crash, skew, or damage.
Bounds: 2 coordinators, 4 versions, 4 clock steps, TTL 2.

1. A acquires token 1. The worker admits A's assignment.
2. `Fence::publish` takes the fence lock, reads the directory's token, 1,
   and passes. The worker pauses before the write.
3. A's lease expires. B links version 2, syncs it, and holds token 2.
4. In the `publish-seal` case, B also seals the query.
5. The worker writes under token 1.

The lock is local to the worker. It keeps out a newer assignment to that
worker, not a takeover in the directory. This contradicts ADR 0016 ("work
admitted under a superseded token does not land"). A throwaway test
against the real `Fence` and `DirLeaseStore` confirmed it: a takeover inside
the publish closure succeeded, `publish` returned `Ok`, and the directory's
token was 2 while the write ran under 1. The next publish under 1 was
refused.

Practical impact:

- Modeled: the late write cannot follow a newer assignment on the same
  worker, and a superseded coordinator's late stage commit is not adopted.
- Read from code only: shuffle files are named by generation
  (`generation_key`), and tables land in a per-generation session
  (`with_session`), so the successor does not read the late write. A
  coordinator rechecks its lease before it exposes a worker's answer. The
  late write costs space, not a wrong result.

Decided: narrow the promise (#420). No code path changes, but the isolation
now carries the guarantee, so it needs a test of its own.

Rejected: closing the window in code. The takeover and the write would need
a shared lock, and a paused worker could then block a takeover. Checking
again after the write only detects the violation.

## Violation 2: two holders after a damaged lease file

`OneHolder` fails when the TTL exceeds the grace of a damaged version.
Bounds: 2 coordinators, 4 versions, 4 clock steps, TTL 3, grace 1,
1 damaged file.

1. A acquires token 1 at time 1, expiring at time 4.
2. A's version file is damaged. It now counts as live only until time 2,
   its write time plus the grace.
3. At time 2, B takes over with token 2, expiring at time 5. A's
   acknowledged lease still has two steps to run.

In the code the grace is 60 s (`TORN_GRACE`) and `MIZUCHI_LEASE_TTL_MS` has
no upper limit; the default of 10 s is safe. A throwaway test with a 120 s
TTL confirmed it: B acquired token 2 after 61 s while A's lease had 59 s
left. The model holds with the TTL equal to the grace (`lease`).

Practical impact:

- Modeled: no token is reissued and the worker fence still holds with such a
  TTL and one damaged file (`long-ttl-fence`).
- Read from code only: A's next renewal fails, so A is fenced before its
  next assignment. Until then both report leadership.

Decided: cap the TTL at the grace (#421). `DirLeaseStore` enforces it, so
embedders are covered as well as the binary. A deployment that sets more
than 60 s will fail at startup and must lower it.

Rejected: extending the grace to the TTL, because a damaged file cannot say
which TTL its writer used; and documenting the limit only, because nothing
would enforce it.

## The model can fail

Each fence was weakened in turn, and each time the model broke the expected
invariant:

| Case | Weakened | Breaks |
| --- | --- | --- |
| `weak-link` | the link replaces an existing version | `OneHolder` |
| `weak-withdraw` | a stale claim is not withdrawn | `TokenNeverReissued` |
| `weak-sync` | a grant returns before the directory is synced | `TokenNeverReissued` |
| `weak-lock` | the fence lock is not held across the write | `PublishNotBelowAdmitted` |
| `weak-seal` | inheritance is looked up again after the seal | `NoLateAdoption` |

The `weak-withdraw` trace is the paused contender from the Issue:

1. B lists the empty directory and pauses.
2. A acquires token 1 as version 1, then renews it as versions 2 and 3.
   Claiming version 3 prunes version 1.
3. B resumes, links version 1, and is not made to withdraw it.
4. B is granted token 1, which A still holds.

With the withdrawal in place, B sees version 3 and loses.

## Running it

The checker is a research tool, not a build dependency. It needs Java 11 or
later and `tla2tools.jar` v1.7.4, kept outside the repository; `check.sh`
refuses a jar with another checksum.

```sh
TLA2TOOLS_JAR=<path> bash docs/decisions/0017-model/check.sh           # every case
TLA2TOOLS_JAR=<path> bash docs/decisions/0017-model/check.sh weak-seal # one case
```

It uses at most 3 GB of heap and 4 workers. `HEAP` and `WORKERS` change
that.

## Consequences

- A change to `lease.rs`, the fence, or `stage_commit.rs` updates the model
  or says why it still matches. Nothing ties the two together mechanically.
- Recommended, not wired here: a dispatch-only CI job that runs `check.sh`,
  or one filtered to those files, never a required check on every pull
  request.
- #420 also pins the accepted window with a test that takes over inside the
  publish closure. #421 tests a TTL above the grace.
- `publish-current` and `publish-seal` keep expecting a violation, because
  the window stays open. So does `long-ttl-torn`: it shows why the cap
  exists, and #421 makes its setting unreachable in the code.

## Rejected alternatives

- **Rely on the example tests:** they pass, and both violations were still
  there.
- **Test generated interleavings of the real code first:** it needs a
  scheduler or a simulated directory in product code. Issue #415 leaves
  deterministic simulation to a follow-up.
- **Model query resumption as a whole:** outside #415; only stage adoption is
  covered.
