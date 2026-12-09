#!/usr/bin/env bash
# 稳定性矩阵：同一进程下重复测量，观察抖动。
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$ROOT/target/release/sluicegate"
ulimit -n 65535 2>/dev/null || true

mkdir -p /tmp/ngrs-bench /dev/shm/ngrs-bench
python3 - <<'PY'
for d in ("/tmp/ngrs-bench", "/dev/shm/ngrs-bench"):
    with open(d + "/hello.txt", "wb") as f:
        f.write(b"0123456789abcdef" * 64)
PY

pkill -x sluicegate 2>/dev/null; sleep 1

"$BIN" -c "$ROOT/bench/static.yaml" >/tmp/m-tmp.log 2>&1 &
P1=$!
"$BIN" -c "$ROOT/bench/static-tmpfs.yaml" >/tmp/m-shm.log 2>&1 &
P2=$!
sleep 2

for port in 19080 19082; do
  label=$([ "$port" = 19080 ] && echo "wslfs(/tmp)" || echo "tmpfs(/dev/shm)")
  echo "=== $label  :$port"
  for c in 1 10 50; do
    for rep in 1 2; do
      rps=$(wrk -t4 -c"$c" -d4s "http://127.0.0.1:$port/hello.txt" 2>&1 | awk '/Requests\/sec/{print $2}')
      echo "  c=$c rep$rep: ${rps} req/s"
    done
  done
done

kill $P1 $P2 2>/dev/null
sleep 0.5
pkill -x sluicegate 2>/dev/null
echo done
