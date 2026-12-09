#!/usr/bin/env bash
# 交错 A/B：同一场景下交替跑两个二进制，取各自中位数。
#
# 为什么交错：本 WSL2 环境吞吐抖动极大（同一配置连测可差 4 倍），而抖动
# 是时间相关的漂移——先测 A 再测 B 等于把漂移全记到 B 头上。交错成对采样
# 能让漂移对两侧均摊。
#
# 用法：bash bench/ab-compare.sh <old-bin> <new-bin> <config> <port> [url-path] [并发] [轮数]
#
# 配套 bench/abclient.py（固定请求数的 keep-alive 客户端）用于配合 strace 数
# 系统调用次数。
set -uo pipefail

OLD=${1:?旧二进制}
NEW=${2:?新二进制}
CONF=$(cd "$(dirname "$3")" && pwd)/$(basename "$3")
PORT=${4:?端口}
PATHX=${5:-/hello.txt}
CONC=${6:-50}
ROUNDS=${7:-6}
DURATION=${DURATION:-5}
WRK_CPUS=${WRK_CPUS:-4-7}
SERVER_CPUS=${SERVER_CPUS:-0-3}

[ -x "$OLD" ] && [ -x "$NEW" ] || { echo "!! 二进制缺失"; exit 1; }
ulimit -n "$(ulimit -Hn)" 2>/dev/null || true
URL="http://127.0.0.1:$PORT$PATHX"

cleanup() { [ -n "${PID:-}" ] && kill -TERM "$PID" 2>/dev/null; wait 2>/dev/null; }
trap cleanup EXIT

wait_http() {
  for _ in $(seq 100); do
    [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 0.3 "$1")" = "200" ] && return 0
    sleep 0.1
  done
  echo "!! 未就绪: $1"
  return 1
}

run_one() { # $1=binary
  pkill -x sluicegate 2>/dev/null
  sleep 0.3
  taskset -c "$SERVER_CPUS" "$1" -c "$CONF" >/tmp/ab-il.log 2>&1 &
  PID=$!
  wait_http "$URL" || exit 1
  taskset -c "$WRK_CPUS" wrk -t2 -c"$CONC" -d2s "$URL" >/dev/null 2>&1
  taskset -c "$WRK_CPUS" wrk -t2 -c"$CONC" -d"$DURATION"s "$URL" 2>&1 |
    awk '/Requests\/sec:/ {print $2}'
  kill -TERM "$PID" 2>/dev/null
  wait "$PID" 2>/dev/null
  PID=""
  sleep 0.3
}

old_s=(); new_s=()
for i in $(seq "$ROUNDS"); do
  # 每轮内随机先后，避免「总是旧在前」引入残留状态偏差。
  if [ $((i % 2)) -eq 0 ]; then
    n=$(run_one "$NEW"); new_s+=("$n")
    o=$(run_one "$OLD"); old_s+=("$o")
  else
    o=$(run_one "$OLD"); old_s+=("$o")
    n=$(run_one "$NEW"); new_s+=("$n")
  fi
done

med() { printf '%s\n' "$@" | sort -g | awk '{a[NR]=$1} END{print a[int((NR+1)/2)]}'; }
echo "### 交错 A/B  $PATHX  c=$CONC  ${DURATION}s x $ROUNDS"
echo "old(旧): ${old_s[*]}  → 中位数 $(med "${old_s[@]}")"
echo "new(新): ${new_s[*]}  → 中位数 $(med "${new_s[@]}")"
