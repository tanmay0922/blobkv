#!/usr/bin/env bash
# Benchmarks every step of blobkv under the same workload, on this machine.
#
# Each step is built from its own git commit, so the comparison is
# against the code exactly as it was. Results go to bench/results/steps.jsonl
# (one JSON object per run); bench/charts.py turns them into charts.
#
# Usage: bench/compare_steps.sh [repeats]   (default 3)
set -euo pipefail

REPEATS=${1:-3}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT="$ROOT/bench/results/steps.jsonl"
WORK=$(mktemp -d)
PORT=6390
SERVER=""
trap '[ -n "$SERVER" ] && kill $SERVER 2>/dev/null; git -C "$ROOT" worktree prune; rm -rf "$WORK"' EXIT

# step name : git commit ("HEAD" = the working tree)
STEPS=(
  "1-memory:b424e3b"
  "2-sqlite:db76229"
  "3-sharding:3202d02"
  "4-group-commit:2a9b535"
  "5-compression:ef0fa9a"
  "6-ttl:b133673"
  "7-current:HEAD"
)

# workload name : loadgen flags
WORKLOADS=(
  "set-64k:-n 30000 -size 65536 -writes 1"
  "mixed-64k:-n 30000 -size 65536 -writes 0.5"
)

echo "building loadgen and ${#STEPS[@]} server versions…"
(cd "$ROOT" && go build -o "$WORK/loadgen" ./cmd/loadgen)
for s in "${STEPS[@]}"; do
  name=${s%%:*}; commit=${s#*:}
  if [ "$commit" = HEAD ]; then
    (cd "$ROOT" && go build -o "$WORK/$name" .)
  else
    git -C "$ROOT" worktree add -q --detach "$WORK/src-$name" "$commit"
    (cd "$WORK/src-$name" && go build -o "$WORK/$name" .)
    git -C "$ROOT" worktree remove --force "$WORK/src-$name"
  fi
done

mkdir -p "$(dirname "$OUT")"
: > "$OUT"
for r in $(seq 1 "$REPEATS"); do
  for s in "${STEPS[@]}"; do
    name=${s%%:*}
    for w in "${WORKLOADS[@]}"; do
      wname=${w%%:*}; flags=${w#*:}
      data="$WORK/data"; rm -rf "$data"
      args=(-addr "127.0.0.1:$PORT")
      [ "$name" != 1-memory ] && args+=(-data "$data")
      "$WORK/$name" "${args[@]}" 2>/dev/null &
      SERVER=$!
      for _ in $(seq 50); do redis-cli -p $PORT PING >/dev/null 2>&1 && break; sleep 0.1; done

      # shellcheck disable=SC2086
      result=$("$WORK/loadgen" -addr "127.0.0.1:$PORT" -json $flags)

      kill -INT $SERVER; wait $SERVER 2>/dev/null || true
      disk_kb=0
      [ -d "$data" ] && disk_kb=$(du -sk "$data" | cut -f1)

      echo "{\"step\":\"$name\",\"workload\":\"$wname\",\"run\":$r,\"disk_kb\":$disk_kb,\"result\":$result}" >> "$OUT"
      echo "run $r  $name  $wname  done"
    done
  done
done
echo "results: $OUT"
