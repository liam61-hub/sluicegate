#!/usr/bin/env bash
# 一键功能冒烟：在原生 Linux / ECS 上核对 sluicegate 的真实进程行为。
#
# 与 bench/case.sh（性能）互补——本脚本**只验功能**，因为 2 vCPU / 1 物理核的
# 云主机不满足「server 与压测端绑到不相交的核」，性能数字不可判定。
#
# 用法：
#   cargo build --release
#   bash bench/ecs/run-smoke.sh                 # 基础功能 + 信号
#   bash bench/ecs/run-smoke.sh --conn 10000    # 额外跑长连接验证
#   bash bench/ecs/run-smoke.sh --keep          # 保留临时目录便于排查
#
# 依赖：curl / openssl / python3（--conn 与 431 用例还需 socket 权限）
#       h2c 用例需要 `pip3 install "h2>=3,<4"`，缺失时自动跳过该组。

set -u

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
BIN=${BIN:-$repo/target/release/sluicegate}
ROOT=${ROOT:-/tmp/ngrs-smoke}
CONNS=0
KEEP=0

while [ $# -gt 0 ]; do
    case "$1" in
        --conn) CONNS=${2:-10000}; shift 2 ;;
        --conn=*) CONNS=${1#*=}; shift ;;
        --keep) KEEP=1; shift ;;
        --bin) BIN=${2:-}; shift 2 ;;
        --root) ROOT=${2:-}; shift 2 ;;
        -h|--help) sed -n '2,18p' "$0"; exit 0 ;;
        *) echo "未知参数: $1" >&2; exit 2 ;;
    esac
done

PASS=0
FAIL=0
SKIP=0
FAILED_NAMES=""

chk() {  # chk <名称> <期望> <实际>
    if [ "$2" = "$3" ]; then
        PASS=$((PASS + 1))
        printf '  \033[32m✓\033[0m %-46s %s\n' "$1" "$3"
    else
        FAIL=$((FAIL + 1))
        FAILED_NAMES="$FAILED_NAMES\n  - $1（期望 $2，实际 $3）"
        printf '  \033[31m✗\033[0m %-46s 期望=%s 实际=%s\n' "$1" "$2" "$3"
    fi
}

# 只等指定的子进程。裸 `wait` 会等全部后台作业——包含常驻的 helper 与
# sluicegate 本身，脚本会永久挂住（踩过一次）。
wait_pids() {
    for _wp in $1; do
        wait "$_wp" 2>/dev/null
    done
}

chk_in() {  # chk_in <名称> <子串> <完整文本>
    case "$3" in
        *"$2"*) chk "$1" "包含:$2" "包含:$2" ;;
        *)      chk "$1" "包含:$2" "缺失" ;;
    esac
}

skip() {
    SKIP=$((SKIP + 1))
    printf '  \033[33m-\033[0m %-46s 跳过（%s）\n' "$1" "$2"
}

# ---------------------------------------------------------------- 端口探测
# 不能只依赖 `ss`。实测两类环境会让「查端口」全部失效：
#   1) netlink 不可用：`ss -lnt` 直接报 "Cannot open netlink socket"；
#   2) WSL2 的 socket 表被隐藏：服务明明在监听（curl 200），但
#      `ss` / `netstat` / `/proc/net/tcp` **全都是空的**。
# 因此三级退化：ss → netstat → /proc/net/tcp，最后兜底「真的连一下」。
# 兜底用 TCP 连接判定在监听的方案，对「预检端口是否被占用」同样成立。
SS_OK=0
ss -lnt >/dev/null 2>&1 && ss -lnt 2>/dev/null | grep -q LISTEN && SS_OK=1

port_listening() {  # $1=端口，在监听则返回 0
    if [ "$SS_OK" = "1" ]; then
        ss -lnt 2>/dev/null | grep -q ":$1 "
        return
    fi
    _hex=$(printf ':%04X' "$1")
    if awk -v p="$_hex" 'substr($2, length($2)-4) == p && $4 == "0A" {f=1} END {exit !f}' \
        /proc/net/tcp /proc/net/tcp6 2>/dev/null; then
        return 0
    fi
    if netstat -lnt 2>/dev/null | grep -q ":$1 "; then
        return 0
    fi
    # 最后兜底：能连上就是有人在听。
    if [ -n "${PY:-}" ]; then
        "$PY" -c "import socket,sys
s = socket.socket(); s.settimeout(0.3)
sys.exit(0 if s.connect_ex(('127.0.0.1', $1)) == 0 else 1)"
    else
        return 1
    fi
}

# 本环境能否枚举 socket 表（决定「复用连接数」这类断言能否判定）。
sock_enum_available() {
    [ "$SS_OK" = "1" ] && return 0
    [ -z "${PY:-}" ] && return 1
    # 自开一个临时监听端口，看三种手段能否发现它。
    _probe_port=$(( (RANDOM % 1000) + 29600 ))
    "$PY" -c "import socket,time
s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(('127.0.0.1', $_probe_port)); s.listen(1); time.sleep(2)" &
    _pp=$!
    sleep 0.6
    _seen=0
    _hex=$(printf ':%04X' "$_probe_port")
    awk -v p="$_hex" 'substr($2, length($2)-4) == p && $4 == "0A" {f=1} END {exit !f}' \
        /proc/net/tcp /proc/net/tcp6 2>/dev/null && _seen=1
    [ "$_seen" = "1" ] || netstat -lnt 2>/dev/null | grep -q ":$_probe_port " && _seen=1
    kill "$_pp" 2>/dev/null
    wait "$_pp" 2>/dev/null
    [ "$_seen" = "1" ]
}

listen_count() {  # $@=端口列表，输出处于 LISTEN 的个数
    _n=0
    for _p in "$@"; do
        port_listening "$_p" && _n=$((_n + 1))
    done
    echo "$_n"
}

estab_count() {  # $1=本地端口，输出 ESTABLISHED 连接数（枚举不可用则输出空）
    if [ "$SS_OK" = "1" ]; then
        ss -tn 2>/dev/null | awk -v p=":$1" '$1 == "ESTAB" && $4 ~ p"$"' | wc -l
        return
    fi
    if ! sock_enum_available; then
        echo ""
        return
    fi
    _n=$(awk -v p="$(printf ':%04X' "$1")" \
        'substr($2, length($2)-4) == p && $4 == "01" {n++} END {print n+0}' \
        /proc/net/tcp /proc/net/tcp6 2>/dev/null)
    if [ "$_n" = "0" ]; then
        _n=$(netstat -ant 2>/dev/null | awk -v p=":$1 " '$4 ~ p && $6 == "ESTABLISHED"' | wc -l)
        [ "$_n" = "0" ] && { echo ""; return; }
    fi
    echo "$_n"
}

cleanup() {
    trap - EXIT INT TERM   # 避免清理过程中再次触发
    [ -n "${NGINX_PID:-}" ] && kill -TERM "$NGINX_PID" 2>/dev/null
    for p in ${HELPER_PIDS:-}; do
        [ -n "$p" ] && kill -9 "$p" 2>/dev/null
    done
    sleep 1
    # 只在 ROOT 明显是临时目录时才删，防止 ROOT 被误设成 / 或工程目录。
    case "$ROOT" in
        */ngrs-smoke*|/tmp/*smoke*) [ "$KEEP" = "1" ] || rm -rf "$ROOT" ;;
        *) echo "ROOT=$ROOT 不像临时目录，跳过清理" ;;
    esac
    # 静默掉 shell 对被杀子进程的 "Killed" 作业通知（纯噪声）。
    wait 2>/dev/null || true
}
trap cleanup EXIT INT TERM

# ---------------------------------------------------------------- 环境自检
echo "=== 环境 ==="
[ -x "$BIN" ] || { echo "找不到可执行文件 $BIN，先 cargo build --release" >&2; exit 1; }
command -v curl >/dev/null || { echo "缺 curl" >&2; exit 1; }
command -v openssl >/dev/null || { echo "缺 openssl（生成自签证书用）" >&2; exit 1; }
PY=$(command -v python3 || true)
echo "  可执行文件: $BIN"
echo "  工作目录  : $ROOT"
echo "  内核      : $(uname -sr)  物理核: $(nproc) vCPU"
"$BIN" -v

# ---------------------------------------------------------------- 准备数据
for d in root root/sub root/limited root/spa404/assets logs certs cache \
         backend backend/api backend/cached spa spa/assets; do
    mkdir -p "$ROOT/$d"
done

if [ "$PY" ]; then
    "$PY" - "$ROOT" <<'PYEOF'
import os, sys
root = sys.argv[1]
def w(rel, data):
    p = os.path.join(root, rel)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "wb") as fh:
        fh.write(data)
w("root/hello.txt", b"H" * 1024)                       # 静态 1KB：Range 基准
w("root/big.txt", bytes(range(256)) * 2048)            # 512KB：Range 用
w("root/huge.bin", os.urandom(1024 * 1024) * 40)       # 40MB：大响应 + 优雅退出
w("root/index.html", b"<html><body>index</body></html>")
w("root/page.html", b"<html><body>" + b"A" * 2000 + b"</body></html>")  # gzip 用
w("root/sub/x.txt", b"sub")
w("root/limited/hello.txt", b"H" * 1024)               # limit_req 的静态目标
w("root/spa404/assets/app.js", b"console.log(404-test)")
w("spa/index.html", b"<html><body>SPA index</body></html>")
w("spa/assets/app.js", b"console.log(1)")
w("backend/api/up.txt", b"from-backend")
w("backend/cached/up.txt", b"from-backend")
w("backend/api/huge.bin", open(os.path.join(root, "root/huge.bin"), "rb").read())
PYEOF
else
    echo "缺 python3：无法生成测试文件，退出" >&2
    exit 1
fi

openssl req -x509 -newkey rsa:2048 -keyout "$ROOT/certs/server.key" \
    -out "$ROOT/certs/server.crt" -days 2 -nodes -subj /CN=localhost >/dev/null 2>&1 \
    || { echo "自签证书生成失败" >&2; exit 1; }

sed "s#__ROOT__#$ROOT#g" "$here/smoke.yaml" > "$ROOT/smoke.yaml"

# ---------------------------------------------------------------- 端口预检
# 上次异常退出留下的进程会让本次 bind 失败，误报成「服务未能启动」。
for p in 19100 19101 19102 19103 19104 19200 19201 19202; do
    if port_listening "$p"; then
        echo "端口 $p 已被占用，先停掉残留进程：" >&2
        ss -lntp 2>/dev/null | grep ":$p " >&2
        echo "可执行：pkill -x sluicegate; pkill -f backends.py; pkill -f h2c_upstream.py" >&2
        exit 1
    fi
done

# ---------------------------------------------------------------- 启动服务
echo "=== 启动 ==="
HELPER_PIDS=""
H2C=0
if [ "$PY" ] && "$PY" -c "import h2" 2>/dev/null; then
    "$PY" "$here/h2c_upstream.py" 19200 > "$ROOT/logs/h2c.log" 2>&1 &
    HELPER_PIDS="$HELPER_PIDS $!"
    H2C=1
else
    echo "  （未装 h2 模块，h2c 上游用例将跳过：pip3 install 'h2>=3,<4'）"
fi
"$PY" "$here/backends.py" 19201 ws   > "$ROOT/logs/ws.log"   2>&1 &
HELPER_PIDS="$HELPER_PIDS $!"
"$PY" "$here/backends.py" 19202 slow > "$ROOT/logs/slow.log" 2>&1 &
HELPER_PIDS="$HELPER_PIDS $!"
# 全部 disown：清理时被杀不会刷 "Killed" 作业通知，也不受终端 HUP 影响。
# 注意必须是 `disown -a`——不带参数的 `disown` 只作用于「当前作业」（最后起的那个），
# 前面几个 helper 仍会留在作业表里，退出时照样刷 Killed。
disown -a 2>/dev/null || true

"$BIN" -c "$ROOT/smoke.yaml" > "$ROOT/logs/run.log" 2>&1 &
NGINX_PID=$!
disown -a 2>/dev/null || true
READY=0
for _ in $(seq 1 100); do
    if curl -s -o /dev/null --max-time 1 http://127.0.0.1:19100/health; then
        READY=1
        break
    fi
    kill -0 "$NGINX_PID" 2>/dev/null || break
    sleep 0.1
done
if [ "$READY" != "1" ]; then
    echo "服务未能就绪（进程状态：$(kill -0 "$NGINX_PID" 2>/dev/null && echo 存活 || echo 已退出)），日志：" >&2
    cat "$ROOT/logs/run.log" >&2
    exit 1
fi
sleep 0.3   # 等其余 4 个 listen 全部就绪
echo "  pid=$NGINX_PID  监听: $(listen_count 19100 19101 19102 19103 19104)/5"

B=http://127.0.0.1:19100
S=http://127.0.0.1:19102
SA=http://127.0.0.1:19104
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
size() { curl -s -o /dev/null -w '%{size_download}' "$@"; }

# ---------------------------------------------------------------- 1 静态
echo "=== 1. 静态文件 / autoindex / index ==="
chk "GET /hello.txt 状态码" 200 "$(code $B/hello.txt)"
chk "GET /hello.txt 长度"   1024 "$(size $B/hello.txt)"
chk "GET /nope.txt"         404 "$(code $B/nope.txt)"
chk "GET / 命中 index.html" 200 "$(code $B/)"
chk "GET /sub/ autoindex"   200 "$(code $B/sub/)"
chk_in "autoindex 是 HTML 列表" "<!DOCTYPE html>" "$(curl -s $B/sub/)"
# 无 index 且 autoindex 关闭（19103 后端 server 未开 autoindex）→ 403 对齐 nginx。
chk "目录无 index 且未开 autoindex→403" 403 "$(code http://127.0.0.1:19103/api/)"

# ---------------------------------------------------------------- 2 条件请求
echo "=== 2. Range / ETag / 304 ==="
chk "Range bytes=0-99 → 206" 206 "$(code -r 0-99 $B/big.txt)"
chk "Range 返回长度"         100 "$(size -r 0-99 $B/big.txt)"
ETAG=$(curl -sI $B/hello.txt | tr -d '\r' | awk 'tolower($1)=="etag:"{print $2}')
chk "ETag 存在" 1 "$([ -n "$ETAG" ] && echo 1 || echo 0)"
chk "If-None-Match → 304" 304 "$(code -H "If-None-Match: $ETAG" $B/hello.txt)"
chk "HEAD 无 body" 0 "$(size -I $B/hello.txt)"

# ---------------------------------------------------------------- 3 gzip
echo "=== 3. gzip ==="
GZ=$(curl -s -H 'Accept-Encoding: gzip' -o /dev/null -D - $B/page.html | tr -d '\r')
chk_in "响应带 Content-Encoding: gzip" "Content-Encoding: gzip" "$GZ"
RAW=$(size $B/page.html)
CMP=$(size -H 'Accept-Encoding: gzip' $B/page.html)
chk "压缩后更小" 1 "$([ "$CMP" -lt "$RAW" ] && echo 1 || echo 0)"
printf '     原 %s B → gzip %s B\n' "$RAW" "$CMP"

# ---------------------------------------------------------------- 4 return/rewrite
echo "=== 4. return / rewrite / stub_status ==="
chk "/health body" "ok" "$(curl -s $B/health)"
chk "/old/hello.txt（rewrite→/hello.txt）" 200 "$(code $B/old/hello.txt)"
chk_in "stub_status 文本格式" "Active connections:" "$(curl -s $B/status)"
chk_in "Prometheus 指标" "sluicegate_requests_total" "$(curl -s "$B/status?format=prometheus")"

# ---------------------------------------------------------------- 5 try_files
echo "=== 5. try_files（SPA 兜底 / =404 兜底）==="
chk "SPA /deep/route → index.html" 200 "$(code $S/deep/route)"
chk "SPA /assets/app.js 命中"      200 "$(code $S/assets/app.js)"
chk "SPA /nope 兜底到 index"        200 "$(code $S/nope)"
chk "=404 命中文件"                 200 "$(code $B/spa404/assets/app.js)"
chk "=404 缺失即 404"               404 "$(code $B/spa404/nope)"
# 目录探测落空时由 try_files 末项 `=404` 兜底，故回 404 而非 403（与 nginx 一致：
# try_files 命中 =404 就是直接回该码，不再走目录 403 分支）。
chk "/spa404/ 目录无 index→404"     404 "$(code $B/spa404/)"

# 命名 location：静态未命中兜底到 @spa_api（反代），命中则仍走静态。
chk "命名 location 兜底到反代"      "from-backend" "$(curl -s $SA/api/up.txt)"
chk "命名 location 下静态优先"      "console.log(1)" "$(curl -s $SA/assets/app.js)"
chk "兜底到反代后由后端回 404"   404 "$(code $SA/deep/route)"

# ---------------------------------------------------------------- 6 反代 H1
echo "=== 6. 反向代理 HTTP/1.1 ==="
chk "/api/up.txt body" "from-backend" "$(curl -s $B/api/up.txt)"
chk "/api/ HEAD 无 body" 0 "$(size -I $B/api/up.txt)"
MD5A=$(curl -s $B/api/huge.bin | md5sum | cut -d' ' -f1)
MD5B=$(md5sum "$ROOT/backend/api/huge.bin" | cut -d' ' -f1)
chk "40MB 大响应 md5 一致" "$MD5B" "$MD5A"
chk "/dead/ 上游不可达 → 502" 502 "$(code --max-time 10 $B/dead/x)"
# error_page：502 兜底到 /health，状态码仍为 502、body 换成兜底页内容。
chk_in "error_page 502 兜底到 /health" "ok" "$(curl -s --max-time 10 $B/dead/x)"
# allow/deny：本机来源命中 deny 127.0.0.0/8 → 403（且不是 404）。
chk "deny 127.0.0.0/8 → 403" 403 "$(code $B/denied/hello.txt)"

# ---------------------------------------------------------------- 7 h2c
echo "=== 7. 反代 h2c（proxy.http_version: 2）==="
if [ "$H2C" = "1" ]; then
    H2H=$(curl -s -D - -o /dev/null $B/api2/hello | tr -d '\r')
    chk_in "上游确认走 h2（X-Upstream-Proto）" "x-upstream-proto: h2c" "$H2H"
    chk "h2c GET body" "hello-from-h2c-upstream" "$(curl -s $B/api2/hello)"
    chk "h2c HEAD 无 body" 0 "$(size -I $B/api2/hello)"
    "$PY" -c "open('/tmp/ngrs-200k.bin','wb').write(b'p'*200000)"
    chk "h2c POST 200KB 完整到达" "echo:200000" "$(curl -s -X POST --data-binary @/tmp/ngrs-200k.bin $B/api2/echo)"
    chk "h2c 200KB 响应完整" 200000 "$(size $B/api2/big)"
    FAN=""
    for _ in 1 2 3 4 5 6 7 8; do curl -s -o /dev/null $B/api2/hello & FAN="$FAN $!"; done
    wait_pids "$FAN"
    EST=$(estab_count 19200)
    if [ -z "$EST" ]; then
        skip "8 并发只复用 1 条上游连接" "本环境无法枚举 socket 表"
    else
        chk "8 并发只复用 1 条上游连接" 1 "$EST"
    fi
else
    skip "h2c 全部用例" "未安装 h2 模块"
fi

# 到上游的 h2 over TLS（ALPN）：上游就是本进程的 TLS+h2 监听（自签，verify off）。
chk "到上游 h2 over TLS（自签不校验）" "h2-tls-ok" "$(curl -s --max-time 10 $B/api3/x)"

# ---------------------------------------------------------------- 8 WebSocket
echo "=== 8. WebSocket 零配置透传 ==="
if "$PY" "$here/ws_client.py" 127.0.0.1 19100 /ws/socket > "$ROOT/logs/ws-client.log" 2>&1; then
    chk "101 握手 + 隧道回显" 1 1
else
    chk "101 握手 + 隧道回显" 1 0
    sed 's/^/     /' "$ROOT/logs/ws-client.log"
fi

# ---------------------------------------------------------------- 9 缓存
echo "=== 9. proxy_cache 命中 ==="
chk "首次请求" 200 "$(code $B/cached/up.txt)"
printf 'changed-by-backend' > "$ROOT/backend/cached/up.txt"
sleep 0.2
chk "改后端后仍返回旧内容（命中）" "from-backend" "$(curl -s $B/cached/up.txt)"
chk "直连后端已是新内容" "changed-by-backend" "$(curl -s http://127.0.0.1:19103/cached/up.txt)"

# ---------------------------------------------------------------- 10 限流
echo "=== 10. limit_req / limit_conn ==="
sleep 2  # 让令牌桶回满
R1=$(code $B/limited/hello.txt)
R2=$(code $B/limited/hello.txt)
chk "limit_req 首个请求" 200 "$R1"
chk "limit_req 紧随第二个" 503 "$R2"
sleep 2
chk "limit_req 2s 后恢复" 200 "$(code $B/limited/hello.txt)"
rm -f /tmp/ngrs-lc.txt
LC_PIDS=""
for _ in 1 2 3 4; do
    (curl -s -o /dev/null -w '%{http_code}\n' --max-time 8 $B/conn/x >> /tmp/ngrs-lc.txt) &
    LC_PIDS="$LC_PIDS $!"
done
sleep 0.4
wait_pids "$LC_PIDS"
OK200=$(grep -c '^200$' /tmp/ngrs-lc.txt 2>/dev/null || echo 0)
OK503=$(grep -c '^503$' /tmp/ngrs-lc.txt 2>/dev/null || echo 0)
chk "limit_conn=2：4 并发 → 2 个 200" 2 "$OK200"
chk "limit_conn=2：4 并发 → 2 个 503" 2 "$OK503"

# ---------------------------------------------------------------- 11 边界
echo "=== 11. 请求体 / 请求头上限 ==="
"$PY" -c "open('/tmp/ngrs-2m.bin','wb').write(b'0'*2000000)"
"$PY" -c "open('/tmp/ngrs-100k.bin','wb').write(b'0'*100000)"
chk "2MB POST（上限 1m）→ 413" 413 "$(code -X POST --data-binary @/tmp/ngrs-2m.bin $B/health)"
chk "100KB POST → 200" 200 "$(code -X POST --data-binary @/tmp/ngrs-100k.bin $B/health)"
L431=$("$PY" - <<'PYEOF'
import socket
s = socket.create_connection(("127.0.0.1", 19100), 5)
s.sendall(b"GET /health HTTP/1.1\r\nHost: x\r\nX-Big: " + b"A" * 20000 + b"\r\n\r\n")
s.settimeout(5)
line = s.recv(200).split(b"\r\n")[0].decode(errors="replace")
s.close()
print(line.split(" ")[1] if line.startswith("HTTP/") else "NONE")
PYEOF
)
chk "20KB 请求头（上限 8k）→ 431" 431 "$L431"

# ---------------------------------------------------------------- 12 HTTP/2
echo "=== 12. HTTP/2 over TLS（ALPN）==="
chk "curl --http2 协商到 h2" 2 "$(curl -sk --http2 -o /dev/null -w '%{http_version}' https://127.0.0.1:19101/health)"
chk "curl --http2 状态码" 200 "$(curl -sk --http2 -o /dev/null -w '%{http_code}' https://127.0.0.1:19101/health)"
chk "curl --http1.1 回退" "1.1" "$(curl -sk --http1.1 -o /dev/null -w '%{http_version}' https://127.0.0.1:19101/health)"

# ---------------------------------------------------------------- 13 信号
echo "=== 13. 信号：SIGHUP / SIGUSR1 / SIGTERM ==="
sed -i 's/return: { status: 200, body: "ok" }/return: { status: 200, body: "ok-reloaded" }/' "$ROOT/smoke.yaml"
kill -HUP "$NGINX_PID"; sleep 1.5
chk "SIGHUP 后新配置生效" "ok-reloaded" "$(curl -s $B/health)"
chk "SIGHUP 后进程仍在" 1 "$(kill -0 "$NGINX_PID" 2>/dev/null && echo 1 || echo 0)"
chk "SIGHUP 后监听仍在" 5 "$(listen_count 19100 19101 19102 19103 19104)"

# 坏配置：必须保持旧配置继续跑，不能崩
sed -i 's/^worker_threads: 4/worker_threads: 4\n  bad: [/' "$ROOT/smoke.yaml"
kill -HUP "$NGINX_PID"; sleep 1.5
chk "坏配置 reload 不崩" 1 "$(kill -0 "$NGINX_PID" 2>/dev/null && echo 1 || echo 0)"
chk "坏配置后仍服务旧配置" "ok-reloaded" "$(curl -s $B/health)"
chk_in "坏配置写 ERROR 日志" "配置重载失败" "$(tail -5 "$ROOT/logs/error.log")"
sed -i '/^  bad: \[$/d' "$ROOT/smoke.yaml"

BEFORE=$(wc -l < "$ROOT/logs/access.log")
mv "$ROOT/logs/access.log" "$ROOT/logs/access.log.1"
kill -USR1 "$NGINX_PID"; sleep 1
curl -s -o /dev/null $B/hello.txt
chk "SIGUSR1 后生成新 access.log" 1 "$([ -f "$ROOT/logs/access.log" ] && echo 1 || echo 0)"
chk_in "新日志记到了重开后的请求" "GET /hello.txt" "$(cat "$ROOT/logs/access.log" 2>/dev/null)"
chk "旧日志保留轮转前内容" "$BEFORE" "$(wc -l < "$ROOT/logs/access.log.1")"

# SIGTERM：慢读 40MB，验证在途响应不被截断
"$PY" - "$ROOT" > /tmp/ngrs-graceful.txt 2>&1 <<'PYEOF' &
import os, socket, sys, time
size = os.path.getsize(os.path.join(sys.argv[1], "root/huge.bin"))
s = socket.create_connection(("127.0.0.1", 19100), 5)
s.sendall(b"GET /huge.bin HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
got = 0
s.settimeout(30)
while True:
    d = s.recv(65536)
    if not d:
        break
    got += len(d)
    time.sleep(0.002)   # 故意慢读，保证 SIGTERM 到达时响应仍在途
print(f"{got} {size}")
PYEOF
SLOW_PID=$!
sleep 1
kill -TERM "$NGINX_PID"
for _ in $(seq 1 40); do kill -0 "$NGINX_PID" 2>/dev/null || break; sleep 0.25; done
chk "SIGTERM 后进程退出" 1 "$(kill -0 "$NGINX_PID" 2>/dev/null && echo 0 || echo 1)"
wait "$SLOW_PID" 2>/dev/null
GRACEFUL=$(awk '{print ($1 >= $2) ? 1 : 0}' /tmp/ngrs-graceful.txt 2>/dev/null)
chk "在途 40MB 下载完整传完" 1 "${GRACEFUL:-0}"
printf '     收到 %s B / 源 %s B\n' "$(awk '{print $1}' /tmp/ngrs-graceful.txt)" "$(awk '{print $2}' /tmp/ngrs-graceful.txt)"

# ---------------------------------------------------------------- 14 长连接
if [ "$CONNS" -gt 0 ]; then
    echo "=== 14. 长连接并发（$CONNS）==="
    "$BIN" -c "$ROOT/smoke.yaml" > "$ROOT/logs/run2.log" 2>&1 &
    NGINX_PID=$!
    disown -a 2>/dev/null || true
    for _ in $(seq 1 100); do
        curl -s -o /dev/null --max-time 1 http://127.0.0.1:19100/health && break
        sleep 0.1
    done
    "$PY" "$here/conn10k.py" 19100 "$CONNS" /hello.txt --pid "$NGINX_PID"
    CONN_RC=$?
    chk "长连接全部 200" 0 "$CONN_RC"
    chk "服务端存活" 1 "$(kill -0 "$NGINX_PID" 2>/dev/null && echo 1 || echo 0)"
else
    echo "=== 14. 长连接并发 ==="
    skip "长连接验证" "加 --conn 10000 启用"
fi

# ---------------------------------------------------------------- 汇总
echo
echo "==================== 汇总 ===================="
printf '  通过 %d  失败 %d  跳过 %d\n' "$PASS" "$FAIL" "$SKIP"
if [ "$FAIL" -gt 0 ]; then
    printf '  失败项：%b\n' "$FAILED_NAMES"
    echo "=============================================="
    exit 1
fi
echo "=============================================="
