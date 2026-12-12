#!/usr/bin/env bash
# Split the integer seed range deterministically. Worker exit 1 is expected
# for detected mutations, but that worker must still return every record.
set -euo pipefail
cd "$(dirname "$0")/.."
tag=${BUG:-}
case "$tag" in
  '') default=10000 ;;
  vote_ignores_log|commit_old_term|no_truncate|vote_before_fsync|readindex_no_quorum) tag=tmbug_$tag; default=2000 ;;
  *) echo "unknown mutation $tag" >&2; exit 2 ;;
esac
count=${SEEDS:-$default}
events=${EVENTS:-200000}
jobs=${WORKERS:-16}
[[ $count =~ ^[1-9][0-9]*$ && $jobs =~ ^[1-9][0-9]*$ && $events =~ ^[1-9][0-9]*$ ]] || exit 2
if (( jobs > count )); then jobs=$count; fi
root=${TM_DATA:-./bin}
mkdir -p "$root"
if [[ -n "${SIM_OUT:-}" ]]; then
  mkdir "$SIM_OUT"
else
  SIM_OUT=$(mktemp -d "$root/sim-${tag:-normal}.XXXXXX")
fi
dir=$(cd "$SIM_OUT" && pwd)
echo "seed records in $dir"
go test -c -o "$dir/sim.test" -tags "$tag" ./sim
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  rm -f "$dir/sim.test"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
export GOMAXPROCS=1
for ((i=1; i<=jobs; i++)); do
  n=$(( (count-i)/jobs+1 ))
  "$dir/sim.test" -test.run '^TestSim$' -test.timeout 4h -seeds="$n" -events="$events" -first="$i" -stride="$jobs" -keep-going -output="$dir/part-$i.jsonl" >"$dir/part-$i.log" 2>&1 &
  pids+=("$!")
done
fatal=0
for i in "${!pids[@]}"; do
  rc=0
  wait "${pids[i]}" || rc=$?
  unset 'pids[i]'
  if (( rc > 1 )); then echo "worker $i exited $rc" >&2; fatal=1; fi
done
python3 scripts/sim_summary.py "$dir" "$count" "$events" "$tag"
exit "$fatal"
