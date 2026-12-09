"""极简 h2c（明文 prior-knowledge）上游，验证 sluicegate `proxy.http_version: 2`。

只做最小功能，不引入除 `h2` 外的依赖：
  - `*echo*`  回显收到的 body 长度
  - `*big*`   回 200KB（按对端流控窗口分批 send_data，验证分批写）
  - 其它      回固定 body
所有响应带 `X-Upstream-Proto: h2c`，便于确认请求真的走了 h2。

用法：
    pip3 install "h2>=3,<4"
    python3 h2c_upstream.py 19200
"""
import socket
import sys
import threading

from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.events import (
    DataReceived,
    RequestReceived,
    StreamEnded,
    StreamReset,
    WindowUpdated,
)

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 19200
BODY = b"hello-from-h2c-upstream"
BIG = b"x" * 200000


def send_headers(h2, stream_id, method, body):
    h2.send_headers(
        stream_id,
        [
            (":status", "200"),
            ("content-type", "text/plain"),
            ("content-length", str(len(body))),
            ("x-upstream-proto", "h2c"),
        ],
        end_stream=(method == "HEAD"),
    )
    return b"" if method == "HEAD" else body


def pump(h2, pending):
    """按对端流控窗口分批发，直到窗口用尽（剩余留到 WindowUpdated 再来）。"""
    for sid in list(pending):
        rest = pending[sid]
        while rest:
            win = h2.local_flow_control_window(sid)
            if win <= 0:
                break
            chunk = rest[: min(win, h2.max_outbound_frame_size)]
            if not chunk:
                break
            h2.send_data(sid, chunk, end_stream=(len(chunk) == len(rest)))
            rest = rest[len(chunk):]
        if rest:
            pending[sid] = rest
        else:
            pending.pop(sid, None)


def handle(conn):
    h2 = H2Connection(config=H2Configuration(client_side=False, header_encoding="utf-8"))
    h2.initiate_connection()
    conn.sendall(h2.data_to_send())
    reqs, pending = {}, {}
    try:
        while True:
            data = conn.recv(65535)
            if not data:
                break
            for ev in h2.receive_data(data):
                if isinstance(ev, RequestReceived):
                    hdrs = dict(ev.headers)
                    reqs[ev.stream_id] = {
                        "method": hdrs.get(":method", "GET"),
                        "path": hdrs.get(":path", "/"),
                        "body": b"",
                    }
                elif isinstance(ev, DataReceived):
                    reqs[ev.stream_id]["body"] += ev.data
                    h2.acknowledge_received_data(ev.flow_controlled_length, ev.stream_id)
                elif isinstance(ev, StreamEnded):
                    info = reqs.pop(ev.stream_id, None)
                    if info is None:
                        continue
                    if "big" in info["path"]:
                        body = BIG
                    elif "echo" in info["path"]:
                        body = b"echo:" + str(len(info["body"])).encode()
                    else:
                        body = BODY
                    rest = send_headers(h2, ev.stream_id, info["method"], body)
                    if rest:
                        pending[ev.stream_id] = rest
                    print(
                        f"stream {ev.stream_id} {info['method']} {info['path']} "
                        f"req_body={len(info['body'])} resp_body={len(body)}",
                        flush=True,
                    )
                elif isinstance(ev, (WindowUpdated, StreamReset)):
                    pass
            pump(h2, pending)
            out = h2.data_to_send()
            if out:
                conn.sendall(out)
    except Exception as e:  # noqa: BLE001 —— 冒烟脚本，打印即可
        print("conn error:", type(e).__name__, e, flush=True)
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass


def main():
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", PORT))
    srv.listen(128)
    print("h2c upstream listening on", PORT, flush=True)
    while True:
        conn, _ = srv.accept()
        threading.Thread(target=handle, args=(conn,), daemon=True).start()


if __name__ == "__main__":
    main()
