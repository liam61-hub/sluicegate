#!/usr/bin/env bash
# 复现集成测试偶发挂起，并在真的挂起时抓取现场（而不是只看到「卡住了」）。
#
# 用法：
#   bash scripts/repro-flaky.sh                       # 默认 10 轮全量
#   ROUNDS=20 THREADS=8 TESTS="proxy cache_safety" bash scripts/repro-flaky.sh
#   STRACE=1 TESTS="proxy" ROUNDS=3 bash scripts/repro-flaky.sh   # 从头 strace 采证
#
# 环境变量：
#   ROUNDS    跑几轮（默认 10）
#   HANG_SECS 单轮超过多少秒判为挂起（默认 90）
#   TESTS     只跑这些测试目标（对应 tests/<name>.rs），默认跑全量
#   THREADS   传给 libtest 的 --test-threads（默认不传，用 libtest 缺省 = CPU 数）
#   STRACE=1  每轮在 strace -f -ff 下运行（放慢时序，但能拿到每个线程阻塞在哪个
#             syscall）。本 WSL 内核没有 /proc/<tid>/syscall 与 /proc/wchan，
#             也无法 `strace -p` 附加到已运行进程，故需要从头 trace。
#
# 现场写到 target/flaky/<轮次>/：
#   threads.txt  每个线程的名字 + 状态（Rust 测试线程名即测试函数名，
#                能直接看出是哪条用例卡住；本内核无 wchan，故只有状态）
#   fds.txt      每个进程打开的 fd（含 socket inode，可对上 ss 的哪条连接）
#   ss.txt       当时的 TCP 套接字表（谁在 LISTEN / ESTABLISHED、收发队列堆积）
#   trace.*      STRACE=1 时的 syscall 轨迹（-ff：每线程一个文件）
#   log.txt      该轮 cargo test 的完整输出
#
# 退出码：全部轮次干净通过 0；有过挂起/失败 1。
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT" || exit 1

ROUNDS=${ROUNDS:-10}
HANG_SECS=${HANG_SECS:-90}
THREADS=${THREADS:-}
TESTS=${TESTS:-}
STRACE=${STRACE:-0}
OUT="$ROOT/target/flaky"

# 抓一个进程的所有线程现场。
dump_proc() {
  local pid=$1 dir=$2
  [ -d "/proc/$pid/task" ] || return 0
  {
    echo "== pid $pid =="
    echo "cmdline: $(tr '\0' ' ' <"/proc/$pid/cmdline" 2>/dev/null)"
    printf '%-20s %-6s %s\n' THREAD STATE TID
    for t in "/proc/$pid/task/"*; do
      [ -d "$t" ] || continue
      local tid comm state
      tid=${t##*/}
      comm=$(cat "$t/comm" 2>/dev/null)
      state=$(awk '{print $3}' "$t/stat" 2>/dev/null)
      [ -z "$comm" ] && continue # 线程已在读取过程中退出
      printf '%-20s %-6s %s\n' "$comm" "${state:-?}" "$tid"
    done
    echo
    echo "-- fds --"
    for f in "/proc/$pid/fd/"*; do
      [ -e "$f" ] || continue
      printf '%s -> %s\n' "${f##*/}" "$(readlink "$f" 2>/dev/null)"
    done
    echo
  } >>"$dir/threads.txt" 2>&1
}

# 递归收集 cargo 的全部后代进程（测试二进制是 cargo 的直接子进程）。
collect_descendants() {
  local root=$1 kids
  kids=$(pgrep -P "$root" 2>/dev/null)
  for k in $kids; do
    echo "$k"
    collect_descendants "$k"
  done
}

mkdir -p "$OUT"

echo "== 预热构建 =="
cargo test --no-run 2>&1 | tail -1 || exit 1

declare -a CARGO_ARGS=()
if [ -n "$TESTS" ]; then for t in $TESTS; do CARGO_ARGS+=("--test" "$t"); done; fi
declare -a LIBTEST_ARGS=()
[ -n "$THREADS" ] && LIBTEST_ARGS=("--test-threads=$THREADS")

hangs=0
fails=0

for ((round = 1; round <= ROUNDS; round++)); do
  dir="$OUT/r$round"
  rm -rf "$dir"
  mkdir -p "$dir"
  log="$dir/log.txt"

  if [ "$STRACE" = 1 ]; then
    strace -f -ff -tt -o "$dir/trace" \
      cargo test --no-fail-fast "${CARGO_ARGS[@]}" -- "${LIBTEST_ARGS[@]}" >"$log" 2>&1 &
  else
    cargo test --no-fail-fast "${CARGO_ARGS[@]}" -- "${LIBTEST_ARGS[@]}" >"$log" 2>&1 &
  fi
  cargo_pid=$!
  start=$SECONDS
  hung=0

  while kill -0 "$cargo_pid" 2>/dev/null; do
    if ((SECONDS - start > HANG_SECS)); then
      hung=1
      echo "!! 第 $round 轮超过 ${HANG_SECS}s，抓现场 → $dir"
      for p in "$cargo_pid" $(collect_descendants "$cargo_pid"); do
        dump_proc "$p" "$dir"
      done
      # 本 WSL 内核没有 netlink sock_diag（`ss` 报 Protocol not supported），
      # 直接读 /proc/net/tcp：本地/对端地址、收发队列长度、socket inode
      # （inode 可与 threads.txt 里的 `socket:[inode]` 对上号）。
      {
        echo "# /proc/net/tcp（本地 127.0.0.1:<hex> 见 Local Address；01=ESTAB 0A=LISTEN）"
        cat /proc/net/tcp 2>/dev/null
        echo
        echo "# /proc/net/tcp6"
        cat /proc/net/tcp6 2>/dev/null
      } >>"$dir/ss.txt" 2>&1
      pkill -9 -P "$cargo_pid" 2>/dev/null
      pkill -9 -f "target/debug/deps/" 2>/dev/null
      kill -9 "$cargo_pid" 2>/dev/null
      break
    fi
    sleep 0.2
  done
  wait "$cargo_pid" 2>/dev/null
  elapsed=$((SECONDS - start))

  if [ "$hung" = 1 ]; then
    hangs=$((hangs + 1))
    echo "   第 $round 轮：挂起（现场已抓）"
    continue
  fi

  if grep -qE '^(error|test result: FAILED)' "$log" || grep -q 'panicked at' "$log"; then
    fails=$((fails + 1))
    echo "   第 $round 轮：失败，详见 $log"
    grep -E 'FAILED|panicked at|^---- ' "$log" | head -20
  else
    echo "   第 $round 轮：通过（${elapsed}s）"
  fi
done

echo
echo "== 汇总：$ROUNDS 轮，挂起 $hangs，失败 $fails =="
[ -n "$TESTS" ] && echo "   目标：$TESTS"
[ -n "$THREADS" ] && echo "   并行度：$THREADS"

if [ "$hangs" -eq 0 ] && [ "$fails" -eq 0 ]; then
  exit 0
fi
exit 1
