"""WebSocket 零配置透传验证：经 sluicegate 完成 101 握手后做字节级回显核对。

用法：
    python3 ws_client.py [host] [port] [path]     # 默认 127.0.0.1 19100 /ws/socket
退出码：0 通过，1 失败。
"""
import base64
import os
import socket
import sys

HOST = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 19100
PATH = sys.argv[3] if len(sys.argv) > 3 else "/ws/socket"

# 客户端随机生成 key：网关必须原样（按 RFC 6455 计算后）转发给上游，
# 上游回了正确的 Sec-WebSocket-Accept 就说明握手被端到端透传了。
key = base64.b64encode(os.urandom(16)).decode()
request = (
    f"GET {PATH} HTTP/1.1\r\n"
    f"Host: {HOST}\r\n"
    "Upgrade: websocket\r\n"
    "Connection: Upgrade\r\n"
    f"Sec-WebSocket-Key: {key}\r\n"
    "Sec-WebSocket-Version: 13\r\n\r\n"
)

sock = socket.create_connection((HOST, PORT), 5)
sock.settimeout(8)
sock.sendall(request.encode())

buf = b""
while b"\r\n\r\n" not in buf:
    chunk = sock.recv(4096)
    if not chunk:
        break
    buf += chunk
head, _, rest = buf.partition(b"\r\n\r\n")
status = head.split(b"\r\n")[0].decode(errors="replace")
print("握手响应:", status)
for line in head.split(b"\r\n")[1:]:
    if line.lower().startswith(
        (b"upgrade:", b"connection:", b"sec-websocket-accept:")
    ):
        print("  ", line.decode(errors="replace"))

if "101" not in status:
    print("FAIL: 未拿到 101")
    sys.exit(1)

# 发一段含非打印字节的载荷，验证隧道按字节透传（不做任何重编码）
payload = b"\x00WS-TUNNEL-OK\xff" * 3
sock.sendall(payload)
got = rest
while len(got) < len(payload):
    chunk = sock.recv(65536)
    if not chunk:
        break
    got += chunk
sock.close()

same = got[: len(payload)] == payload
print(f"发出 {len(payload)} 字节，回显 {len(got)} 字节，一致={same}")
sys.exit(0 if same else 1)
