from __future__ import annotations

import socket
import time


def telnet_reboot_camera(
    host: str,
    *,
    username: str = "root",
    password: str | None = None,
    command: str = "reboot",
    timeout: float = 5.0,
) -> None:
    with socket.create_connection((host, 23), timeout=timeout) as sock:
        sock.settimeout(timeout)
        _recv_until_quiet(sock)
        _send_line(sock, username)
        _recv_until_quiet(sock)
        if password:
            _send_line(sock, password)
            _recv_until_quiet(sock)
        _send_line(sock, command)
        time.sleep(0.1)


def _send_line(sock: socket.socket, value: str) -> None:
    sock.sendall(value.encode("ascii", errors="strict") + b"\r\n")


def _recv_until_quiet(sock: socket.socket) -> bytes:
    chunks: list[bytes] = []
    deadline = time.monotonic() + (sock.gettimeout() or 1.0)
    while time.monotonic() < deadline:
        try:
            chunk = sock.recv(1024)
        except socket.timeout:
            break
        if not chunk:
            break
        chunks.append(chunk)
        if chunk.endswith((b": ", b"# ", b"$ ")):
            break
    return b"".join(chunks)
