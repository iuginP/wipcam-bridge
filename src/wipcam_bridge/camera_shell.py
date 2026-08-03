from __future__ import annotations

import hashlib
import logging
import re
import secrets
import socket
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Callable


LOGGER = logging.getLogger(__name__)
DEBUG_OUTPUT_LIMIT = 2048


CAMERA_FILE_ALLOWLIST = {
    "config_xml": "/mnt/mtd/config.xml",
    "did_cfg": "/mnt/mtd/DID.cfg",
    "p2pcam_xml": "/mnt/mtd/p2pcam.xml",
    "wifi_xml": "/mnt/mtd/wifi.xml",
    "wpa_conf": "/mnt/mtd/wpa.conf",
    "hostapd_conf": "/mnt/mtd/rtl_hostapd_2G.conf",
    "udhcpd_conf": "/mnt/mtd/udhcpd.conf",
    "time_tag": "/mnt/mtd/time.tag",
    "config_8126": "/mnt/mtd/config_8126",
    "gmdvr_mem_cfg": "/mnt/mtd/gmdvr_mem.cfg",
    "isp_ov2722_cfg": "/mnt/mtd/isp_ov2722.cfg",
}


class CameraShellError(RuntimeError):
    pass


class CameraFileNotAllowed(CameraShellError):
    pass


class CameraFileTooLarge(CameraShellError):
    pass


@dataclass(frozen=True, slots=True)
class CameraFile:
    file_id: str
    path: str
    content: bytes
    size: int
    sha256: str
    retrieved_at: str


class CameraShell:
    def __init__(
        self,
        *,
        username: str,
        password: str | None,
        timeout: float,
        max_file_bytes: int,
        port: int = 23,
        connector: Callable[
            [tuple[str, int], float],
            socket.socket,
        ] | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        reboot_attempts: int = 2,
        reboot_poll_interval: float = 0.25,
    ) -> None:
        if not username:
            raise ValueError("Telnet username is required")
        if timeout <= 0:
            raise ValueError("Telnet timeout must be positive")
        if max_file_bytes <= 0:
            raise ValueError("camera file size limit must be positive")
        if not 1 <= port <= 65535:
            raise ValueError("Telnet port must be valid")
        if reboot_attempts <= 0:
            raise ValueError("camera reboot attempts must be positive")
        if reboot_poll_interval <= 0:
            raise ValueError("camera reboot poll interval must be positive")
        self.username = username
        self.password = password
        self.timeout = timeout
        self.max_file_bytes = max_file_bytes
        self.port = port
        self.connector = connector or _connect
        self.clock = clock
        self.sleep = sleep
        self.reboot_attempts = reboot_attempts
        self.reboot_poll_interval = reboot_poll_interval

    def reboot(self, host: str, command: str) -> None:
        if not command.strip() or "\n" in command or "\r" in command:
            raise CameraShellError("camera reboot command is invalid")
        last_error: CameraShellError | None = None
        for attempt in range(1, self.reboot_attempts + 1):
            try:
                self._send_reboot(host, command)
            except CameraShellError as exc:
                last_error = exc
            else:
                if self._wait_for_telnet_offline(host):
                    LOGGER.info(
                        "telnet_reboot_confirmed host=%s attempt=%d",
                        host,
                        attempt,
                    )
                    return
                last_error = CameraShellError(
                    "camera remained reachable after the reboot command"
                )
            if attempt < self.reboot_attempts:
                LOGGER.warning(
                    "telnet_reboot_retry host=%s attempt=%d reason=%s",
                    host,
                    attempt,
                    last_error,
                )
        assert last_error is not None
        LOGGER.debug(
            "telnet_reboot_failed host=%s reason=%s",
            host,
            last_error,
        )
        raise last_error

    def _send_reboot(self, host: str, command: str) -> None:
        deadline = time.monotonic() + self.timeout
        try:
            with self.connector((host, self.port), self.timeout) as connection:
                connection.settimeout(self.timeout)
                self._login(connection, deadline)
                self._send_line(connection, command)
                connection.settimeout(min(1.0, self.timeout))
                try:
                    while connection.recv(4096):
                        pass
                except (OSError, TimeoutError, socket.timeout):
                    pass
                LOGGER.debug(
                    "telnet_reboot_sent host=%s command=%r",
                    host,
                    command,
                )
        except CameraShellError:
            raise
        except (OSError, TimeoutError) as exc:
            raise CameraShellError(
                f"camera Telnet reboot failed: {exc}"
            ) from exc

    def _wait_for_telnet_offline(self, host: str) -> bool:
        deadline = self.clock() + self.timeout
        while self.clock() < deadline:
            remaining = deadline - self.clock()
            try:
                with self.connector(
                    (host, self.port),
                    min(self.reboot_poll_interval, remaining),
                ):
                    pass
            except (OSError, TimeoutError):
                return True
            self.sleep(min(self.reboot_poll_interval, remaining))
        return False

    def replace_config(self, host: str, content: bytes) -> None:
        if not content or len(content) > self.max_file_bytes:
            raise CameraShellError("replacement config.xml size is invalid")
        temporary_path = "/mnt/mtd/.wipcam-config.xml.new"
        destination_path = CAMERA_FILE_ALLOWLIST["config_xml"]
        token = secrets.token_hex(12)
        hex_start = f"__WIPCAM_HEX_START_{token}__"
        hex_end = f"__WIPCAM_HEX_END_{token}__"
        write_marker = f"__WIPCAM_WRITE_END_{token}__"
        deadline = time.monotonic() + self.timeout
        stage = "connect"
        LOGGER.debug(
            "telnet_config_upload host=%s bytes=%d chunks=%d "
            "destination=%s",
            host,
            len(content),
            (len(content) + 255) // 256,
            destination_path,
        )
        try:
            with self.connector((host, self.port), self.timeout) as connection:
                connection.settimeout(self.timeout)
                stage = "login"
                self._login(connection, deadline)
                stage = "disable_echo"
                self._send_line(connection, "stty -echo")
                self._read_until(
                    connection,
                    (b"# ", b"$ "),
                    time.monotonic() + self.timeout,
                    limit=4096,
                )
                stage = "prepare_temporary_file"
                self._send_line(
                    connection,
                    f"umask 077; rm -f {temporary_path}; "
                    f": > {temporary_path}",
                )
                self._read_until(
                    connection,
                    (b"# ", b"$ "),
                    time.monotonic() + self.timeout,
                    limit=4096,
                )
                for offset in range(0, len(content), 256):
                    stage = f"upload_chunk_{offset // 256 + 1}"
                    encoded = "".join(
                        f"\\{value:03o}"
                        for value in content[offset : offset + 256]
                    )
                    self._send_line(
                        connection,
                        f"printf '%b' '{encoded}' >> {temporary_path}",
                    )
                    self._read_until(
                        connection,
                        (b"# ", b"$ "),
                        time.monotonic() + self.timeout,
                        limit=4096,
                    )

                stage = "readback"
                self._send_line(
                    connection,
                    f"printf '\\n{hex_start}\\n'; "
                    f"hexdump -v -e '1/1 \"%02x\"' {temporary_path}; "
                    f"rc=$?; printf '\\n{hex_end}%s\\n' \"$rc\"",
                )
                hex_output = self._read_command_result(
                    connection,
                    hex_end.encode(),
                    time.monotonic() + self.timeout,
                    limit=(self.max_file_bytes * 2) + 4096,
                )
                readback = self._parse_hex_readback(
                    hex_output,
                    hex_start,
                    hex_end,
                )
                LOGGER.debug(
                    "telnet_config_readback host=%s expected_bytes=%d "
                    "observed_bytes=%d expected_sha256=%s "
                    "observed_sha256=%s",
                    host,
                    len(content),
                    len(readback),
                    hashlib.sha256(content).hexdigest(),
                    hashlib.sha256(readback).hexdigest(),
                )
                if readback != content:
                    self._send_line(
                        connection,
                        f"rm -f {temporary_path}",
                    )
                    raise CameraShellError(
                        "camera rejected config.xml replacement "
                        "integrity check"
                    )

                stage = "replace_and_sync"
                replace_command = (
                    f"mv {temporary_path} {destination_path} && sync"
                )
                self._send_line(
                    connection,
                    f"{replace_command}; "
                    f"rc=$?; printf '\\n{write_marker}%s\\n' \"$rc\"",
                )
                output = self._read_command_result(
                    connection,
                    write_marker.encode(),
                    time.monotonic() + self.timeout,
                )
                LOGGER.debug(
                    "telnet_config_replace_result host=%s command=%r "
                    "output=%r",
                    host,
                    replace_command,
                    _bounded_debug_output(output),
                )
        except CameraShellError:
            LOGGER.debug(
                "telnet_config_replace_failed host=%s stage=%s",
                host,
                stage,
                exc_info=True,
            )
            raise
        except (OSError, TimeoutError) as exc:
            LOGGER.debug(
                "telnet_config_replace_failed host=%s stage=%s",
                host,
                stage,
                exc_info=True,
            )
            raise CameraShellError(
                f"camera config.xml replacement failed: {exc}"
            ) from exc
        match = re.search(
            rb"\n"
            + re.escape(write_marker.encode())
            + rb"([0-9]+)\r?\n",
            output,
        )
        if match is None:
            raise CameraShellError("camera returned a malformed write result")
        if int(match.group(1)) != 0:
            raise CameraShellError(
                "camera rejected config.xml replacement integrity check"
            )

    @staticmethod
    def _parse_hex_readback(
        output: bytes,
        start_marker: str,
        end_marker: str,
    ) -> bytes:
        start = re.search(
            rb"\n" + re.escape(start_marker.encode()) + rb"\r?\n",
            output,
        )
        end = re.search(
            rb"\n"
            + re.escape(end_marker.encode())
            + rb"([0-9]+)\r?\n",
            output,
        )
        if start is None or end is None or end.start() < start.end():
            raise CameraShellError(
                "camera returned a malformed config.xml readback"
            )
        if int(end.group(1)) != 0:
            raise CameraShellError(
                "camera could not verify config.xml replacement"
            )
        hexadecimal = b"".join(output[start.end() : end.start()].split())
        try:
            return bytes.fromhex(hexadecimal.decode("ascii"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise CameraShellError(
                "camera returned an invalid config.xml readback"
            ) from exc

    def read_file(self, host: str, file_id: str) -> CameraFile:
        try:
            path = CAMERA_FILE_ALLOWLIST[file_id]
        except KeyError as exc:
            raise CameraFileNotAllowed(
                "camera file is not allowlisted"
            ) from exc

        token = secrets.token_hex(12)
        start_marker = f"__WIPCAM_FILE_START_{token}__"
        end_marker = f"__WIPCAM_FILE_END_{token}__"
        command = (
            f"printf '\\n{start_marker}\\n'; "
            f"hexdump -v -e '1/1 \"%02x\"' {path}; rc=$?; "
            f"printf '\\n{end_marker}%s\\n' \"$rc\""
        )
        deadline = time.monotonic() + self.timeout
        try:
            with self.connector(
                (host, self.port),
                self.timeout,
            ) as connection:
                connection.settimeout(self.timeout)
                self._login(connection, deadline)
                self._send_line(connection, command)
                output = self._read_command_result(
                    connection,
                    end_marker.encode(),
                    deadline,
                    limit=(self.max_file_bytes * 2) + 4096,
                )
        except CameraShellError:
            raise
        except (OSError, TimeoutError) as exc:
            raise CameraShellError(f"camera Telnet read failed: {exc}") from exc

        start = re.search(
            rb"\n" + re.escape(start_marker.encode()) + rb"\r?\n",
            output,
        )
        if start is None:
            raise CameraShellError("camera returned a malformed file start")
        separator = b"\n" + end_marker.encode()
        content_and_prefix, status_raw = output.split(separator, 1)
        hexadecimal = b"".join(
            content_and_prefix[start.end() :].split()
        )
        try:
            content = bytes.fromhex(hexadecimal.decode("ascii"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise CameraShellError(
                "camera returned an invalid hexadecimal file payload"
            ) from exc
        status_match = re.match(rb"([0-9]+)\r?\n", status_raw)
        if status_match is None:
            raise CameraShellError("camera returned a malformed file result")
        if int(status_match.group(1)) != 0:
            raise CameraShellError(f"camera file is unreadable: {path}")
        if len(content) > self.max_file_bytes:
            raise CameraFileTooLarge(
                f"camera file exceeds {self.max_file_bytes} byte limit"
            )
        if b"\x00" in content:
            raise CameraShellError("camera file is binary and cannot be viewed")
        try:
            content.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise CameraShellError(
                "camera file is not valid UTF-8 text"
            ) from exc
        return CameraFile(
            file_id=file_id,
            path=path,
            content=content,
            size=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
            retrieved_at=datetime.now(UTC).isoformat(),
        )

    def _login(self, connection: socket.socket, deadline: float) -> None:
        self._read_until(
            connection, (b"login:", b"Login:"), deadline, limit=4096
        )
        self._send_line(connection, self.username)
        if self.password is not None:
            self._read_until(
                connection,
                (b"Password:", b"password:"),
                deadline,
                limit=4096,
            )
            self._send_line(connection, self.password)
        self._read_until(connection, (b"# ", b"$ "), deadline, limit=4096)

    def _read_command_result(
        self,
        connection: socket.socket,
        marker: bytes,
        deadline: float,
        *,
        limit: int | None = None,
    ) -> bytes:
        result_limit = (
            self.max_file_bytes + 4096
            if limit is None
            else limit
        )
        pattern = re.compile(rb"\n" + re.escape(marker) + rb"[0-9]+\r?\n")
        buffer = bytearray()
        while pattern.search(buffer) is None:
            buffer.extend(self._receive(connection, deadline))
            if len(buffer) > result_limit:
                raise CameraFileTooLarge(
                    f"camera file exceeds {self.max_file_bytes} byte limit"
                )
        return bytes(buffer)

    def _read_until(
        self,
        connection: socket.socket,
        needles: tuple[bytes, ...],
        deadline: float,
        *,
        limit: int,
    ) -> bytes:
        buffer = bytearray()
        while not any(needle in buffer for needle in needles):
            buffer.extend(self._receive(connection, deadline))
            if len(buffer) > limit:
                raise CameraShellError("camera Telnet prompt is too large")
        return bytes(buffer)

    def _receive(
        self,
        connection: socket.socket,
        deadline: float,
    ) -> bytes:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise CameraShellError("camera Telnet operation timed out")
        connection.settimeout(remaining)
        try:
            chunk = connection.recv(4096)
        except socket.timeout as exc:
            raise CameraShellError(
                "camera Telnet operation timed out"
            ) from exc
        if not chunk:
            raise CameraShellError("camera closed the Telnet connection")
        return _strip_telnet_negotiation(chunk)

    @staticmethod
    def _send_line(connection: socket.socket, value: str) -> None:
        connection.sendall(value.encode("ascii", errors="strict") + b"\r\n")


def _strip_telnet_negotiation(data: bytes) -> bytes:
    clean = bytearray()
    index = 0
    while index < len(data):
        if data[index] == 0xFF and index + 2 < len(data):
            index += 3
            continue
        clean.append(data[index])
        index += 1
    return bytes(clean)


def _bounded_debug_output(data: bytes) -> bytes:
    if len(data) <= DEBUG_OUTPUT_LIMIT:
        return data
    return (
        data[:DEBUG_OUTPUT_LIMIT]
        + f"...<{len(data) - DEBUG_OUTPUT_LIMIT} bytes omitted>".encode()
    )


def _connect(address: tuple[str, int], timeout: float) -> socket.socket:
    return socket.create_connection(address, timeout=timeout)
