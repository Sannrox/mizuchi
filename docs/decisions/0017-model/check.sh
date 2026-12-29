#!/usr/bin/env bash
# Checks LeaseFenceSeal.tla: each case must hold, or break the invariant it
# names. Usage: TLA2TOOLS_JAR=<path> bash check.sh [case...]
# Needs Java 11+ and tla2tools.jar v1.7.4 from the tlaplus/tlaplus releases.
# Logs and traces go to $OUT (default: a new temporary directory).
set -euo pipefail
cd "$(dirname "$0")"
sha=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
jar=${TLA2TOOLS_JAR:?set TLA2TOOLS_JAR to tla2tools.jar v1.7.4}
echo "$sha  $jar" | shasum -a 256 -c - >/dev/null
out=${OUT:-$(mktemp -d)}
echo "output: $out"

defaults=(a=a b=b c=c "Coords={a,b}" "Fast={}" Skew=0 TTL=2 Grace=2 Keep=1 MaxVersion=4 MaxTime=4
  MaxCrashes=0 MaxTears=0 MaxRestarts=0 'Worker="none"' Staged=FALSE
  ExclusiveLink=TRUE WithdrawStale=TRUE SyncBeforeAck=TRUE LockAcrossWrite=TRUE SealFirst=TRUE)
lease="OneHolder TokenNeverReissued AckedBelowHighest"
fence="PublishNotBelowAdmitted"
seal="NoLateAdoption SealsRise"
# Three generations that each seal the query, by expiry alone.
three=(Staged=TRUE "Coords={a,b,c}" TTL=1 MaxVersion=3 MaxTime=3)
only="$*"
failed=0

# check <case> <holds | invariant it breaks> <invariants> [constant=value...]
check() {
  local name=$1 want=$2 invariants=$3 got
  shift 3
  if [[ -n $only && " $only " != *" $name "* ]]; then return; fi
  {
    echo "SPECIFICATION Spec"
    echo "CHECK_DEADLOCK FALSE"
    echo "INVARIANTS $invariants"
    [[ " $* " == *" Fast="* ]] || echo "SYMMETRY Symmetry"
    echo "CONSTANTS"
    printf '%s\n' "${defaults[@]}" "$@" |
      awk -F= '{ if (!($1 in v)) o[++n] = $1; v[$1] = $2 }
               END { for (i = 1; i <= n; i++) print "  " o[i] " = " v[o[i]] }'
  } >"$out/$name.cfg"
  java -Xmx"${HEAP:-3g}" -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers "${WORKERS:-4}" \
    -metadir "$out/$name" -config "$out/$name.cfg" LeaseFenceSeal.tla >"$out/$name.log" 2>&1 || true
  if grep -q 'No error has been found' "$out/$name.log"; then
    got=holds
  else
    got=$(sed -n 's/^Error: Invariant \(.*\) is violated.*/\1/p' "$out/$name.log")
  fi
  printf '%-16s want %-24s got %-24s %s\n' "$name" "$want" "${got:-error}" \
    "$(grep 'distinct states found' "$out/$name.log" | tail -1)"
  [[ $got == "$want" ]] || failed=1
  rm -rf "${out:?}/$name"
}

# The shipped protocol.
check lease           holds "$lease" "Coords={a,b,c}" MaxCrashes=1 MaxTears=1
check fence-dir       holds "$lease $fence" 'Worker="dir"' MaxCrashes=1 MaxRestarts=1
check fence-mem       holds "$lease $fence" 'Worker="mem"' MaxCrashes=1
check fence-skew      holds "TokenNeverReissued $fence" 'Worker="dir"' "Fast={b}" Skew=2
check long-ttl-fence  holds "TokenNeverReissued $fence" 'Worker="dir"' TTL=3 Grace=1 MaxTears=1
check seal            holds "$lease $seal" "${three[@]}"
check rolling-old     holds "$lease $seal" 'Worker="old"' Staged=TRUE TTL=1 MaxVersion=3 MaxTime=3

# The seal bounds are not vacuous: a third generation does seal.
check reach-three     FewerThanThreeSeals FewerThanThreeSeals "${three[@]}"

# Its limits.
check publish-current PublishCurrent PublishCurrent 'Worker="dir"'
check publish-seal    PublishNotBelowSeal PublishNotBelowSeal 'Worker="dir"' Staged=TRUE
check long-ttl-torn   OneHolder OneHolder TTL=3 Grace=1 MaxTears=1
check skew            OneHolder OneHolder "Fast={b}" Skew=2
check mem-restart     PublishNotBelowAdmitted "$fence" 'Worker="mem"' MaxRestarts=1
check old-worker      PublishNotBelowAdmitted "$fence" 'Worker="old"'

# One fence weakened: the model must notice.
check weak-link       OneHolder OneHolder ExclusiveLink=FALSE
check weak-withdraw   TokenNeverReissued TokenNeverReissued WithdrawStale=FALSE
check weak-sync       TokenNeverReissued TokenNeverReissued SyncBeforeAck=FALSE MaxCrashes=1
check weak-lock       PublishNotBelowAdmitted "$fence" 'Worker="mem"' LockAcrossWrite=FALSE
check weak-seal       NoLateAdoption NoLateAdoption Staged=TRUE SealFirst=FALSE
exit "$failed"
