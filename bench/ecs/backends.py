"""两个极简后端，供 sluicegate 冒烟使用（只用标准库）。

用法：
    python3 backends.py 19201 ws      # WebSocket 101 握手 + 字节级隧道回显
    python3 backends.py 19202 slow    # 读完请求后 sleep 1s 再回 200（配合 limit_conn）
"""
import base64
import hashlib
import socket
import sys
import threading
import time

PORT = int(sys.argv[1])
MODE = sys.argv[2] if len(sys.argv) > 2 else "ws"
GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def read_headers(sock):
    """读到请求头结束，返回 (head, rest)；连接关闭返回 None。"""
    buf = b""
    while b"\r\n\r\n" not in buf:
        data = sock.recv(4096)
        if not data:
            return None
        buf += data
    head, _, rest = buf.partition(b"\r\n\r\n")
    return head, rest


def ws_conn(sock):
    got = read_headers(sock)
    if not got:
        sock.close()
        return
    head, rest = got
    key = b""
    for line in head.split(b"\r\n"):
        if line.lower().startswith(b"sec-websocket-key:"):
            key = line.split(b":", 1)[1].strip()
    accept = base64.b64encode(hashlib.sha1(key + GUID).digest())
    sock.sendall(
        b"HTTP/1.1 101 Switching Protocols\r\n"
        b"Upgrade: websocket\r\n"
        b"Connection: Upgrade\r\n"
        b"Sec-WebSocket-Accept: " + accept + b"\r\n\r\n"
    )
    print("ws handshake done, tunneling", flush=True)
    if rest:
        sock.sendall(rest)  # 客户端提前发来的字节原样回显
    try:
        while True:
            data = sock.recv(65536)
            if not data:
                break
            sock.sendall(data)  # 字节级回显：证明隧道双向可用
    except Exception:  # noqa: BLE001
        pass
    finally:
        sock.close()
        print("ws tunnel closed", flush=True)


def slow_conn(sock):
    got = read_headers(sock)
    if not got:
        sock.close()
        return
    time.sleep(1.0)  # 制造在途请求，让 limit_conn 能真的撞到上限
    body = b"slow-ok"
    sock.sendall(
        b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s"
        % (len(body), body)
    )
    sock.close()


def main():
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", PORT))
    srv.listen(256)
    print(f"backend {MODE} on {PORT}", flush=True)
    handler = ws_conn if MODE == "ws" else slow_conn
    while True:
        conn, _ = srv.accept()
        threading.Thread(target=handler, args=(conn,), daemon=True).start()


if __name__ == "__main__":
    main()
