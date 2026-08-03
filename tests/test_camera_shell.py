from __future__ import annotations

import re
import socket
import unittest

from wipcam_bridge.camera_shell import (
    CameraFileTooLarge,
    CameraShell,
    CameraShellError,
)


class CameraShellTests(unittest.TestCase):
    def test_config_replacement_is_integrity_checked_before_sync(self) -> None:
        connection = MinimalBusyBoxTelnetConnection()
        shell = CameraShell(
            username="root",
            password=None,
            timeout=2,
            max_file_bytes=4096,
            connector=lambda _address, _timeout: connection,
        )
        content = b"<root><Width>1280</Width></root>"

        shell.replace_config("127.0.0.1", content)

        self.assertEqual(connection.upload, content)
        verification = connection.verification
        self.assertIn("mv /mnt/mtd/.wipcam-config.xml.new /mnt/mtd/config.xml", verification)
        self.assertIn("sync", verification)
        self.assertTrue(connection.upload_was_read_back)

    def test_config_replacement_does_not_depend_on_ctrl_d_upload_mode(
        self,
    ) -> None:
        connection = MinimalBusyBoxTelnetConnection()
        shell = CameraShell(
            username="root",
            password=None,
            timeout=2,
            max_file_bytes=4096,
            connector=lambda _address, _timeout: connection,
        )

        shell.replace_config(
            "127.0.0.1",
            b"<root><Width>1280</Width></root>\r",
        )

        self.assertEqual(
            connection.upload,
            b"<root><Width>1280</Width></root>\r",
        )

    def test_debug_logging_exposes_bounded_write_diagnostics_not_config(
        self,
    ) -> None:
        connection = MinimalBusyBoxTelnetConnection()
        shell = CameraShell(
            username="root",
            password=None,
            timeout=2,
            max_file_bytes=4096,
            connector=lambda _address, _timeout: connection,
        )
        content = b"<root><Password>do-not-log</Password></root>"

        with self.assertLogs(
            "wipcam_bridge.camera_shell",
            level="DEBUG",
        ) as captured:
            shell.replace_config("127.0.0.1", content)

        debug_log = "\n".join(captured.output)
        self.assertIn("telnet_config_upload", debug_log)
        self.assertIn("telnet_config_readback", debug_log)
        self.assertIn("telnet_config_replace_result", debug_log)
        self.assertIn("output=", debug_log)
        self.assertNotIn("do-not-log", debug_log)
        self.assertNotIn(content.hex(), debug_log)

    def test_reboot_sends_only_the_configured_command_after_login(self) -> None:
        connection = ScriptedTelnetConnection()
        connector = RebootConnector([connection, OSError("camera offline")])
        shell = CameraShell(
            username="root",
            password=None,
            timeout=2,
            max_file_bytes=4096,
            connector=connector,
        )

        shell.reboot("127.0.0.1", "reboot")

        self.assertEqual(connection.commands, ["root|reboot"])

    def test_reboot_retries_when_camera_never_goes_offline(self) -> None:
        clock = FakeClock()
        first = ScriptedTelnetConnection()
        second = ScriptedTelnetConnection()
        connector = RebootConnector(
            [
                first,
                ReachableProbe(),
                ReachableProbe(),
                second,
                OSError("camera offline"),
            ]
        )
        shell = CameraShell(
            username="root",
            password=None,
            timeout=2,
            max_file_bytes=4096,
            connector=connector,
            clock=clock,
            sleep=clock.sleep,
            reboot_attempts=2,
            reboot_poll_interval=1,
        )

        shell.reboot("127.0.0.1", "reboot")

        self.assertEqual(first.commands, ["root|reboot"])
        self.assertEqual(second.commands, ["root|reboot"])
        self.assertEqual(clock.value, 2)

    def test_reboot_fails_when_camera_stays_reachable_after_retry(self) -> None:
        clock = FakeClock()
        connector = RebootConnector(
            [
                ScriptedTelnetConnection(),
                ReachableProbe(),
                ReachableProbe(),
                ScriptedTelnetConnection(),
                ReachableProbe(),
                ReachableProbe(),
            ]
        )
        shell = CameraShell(
            username="root",
            password=None,
            timeout=2,
            max_file_bytes=4096,
            connector=connector,
            clock=clock,
            sleep=clock.sleep,
            reboot_attempts=2,
            reboot_poll_interval=1,
        )

        with self.assertRaisesRegex(
            CameraShellError,
            "remained reachable",
        ):
            shell.reboot("127.0.0.1", "reboot")

        self.assertEqual(clock.value, 4)

    def test_reboot_waits_for_camera_to_consume_command_before_closing(self) -> None:
        clock = FakeClock()
        connection = RebootNeedsDrainConnection()
        connector = DrainAwareRebootConnector(connection)
        shell = CameraShell(
            username="root",
            password=None,
            timeout=2,
            max_file_bytes=4096,
            connector=connector,
            clock=clock,
            sleep=clock.sleep,
            reboot_attempts=1,
            reboot_poll_interval=1,
        )

        shell.reboot("127.0.0.1", "reboot")

        self.assertTrue(connection.command_consumed)

    def test_reboot_rejects_multiline_commands(self) -> None:
        shell = CameraShell(
            username="root",
            password=None,
            timeout=2,
            max_file_bytes=4096,
        )
        with self.assertRaises(CameraShellError):
            shell.reboot("127.0.0.1", "reboot\ncat /etc/passwd")

    def test_reads_an_allowlisted_file_over_a_bounded_telnet_session(
        self,
    ) -> None:
        connection = ScriptedTelnetConnection()
        shell = CameraShell(
            username="root",
            password=None,
            timeout=2,
            max_file_bytes=4096,
            connector=lambda _address, _timeout: connection,
        )

        result = shell.read_file("127.0.0.1", "config_xml")

        self.assertEqual(result.file_id, "config_xml")
        self.assertEqual(result.path, "/mnt/mtd/config.xml")
        self.assertIn(b"<Password>raw</Password>", result.content)
        self.assertEqual(result.size, len(result.content))
        self.assertEqual(len(result.sha256), 64)
        self.assertEqual(len(connection.commands), 1)
        self.assertTrue(
            "hexdump -v -e" in connection.commands[0]
            and "/mnt/mtd/config.xml;" in connection.commands[0]
        )

    def test_read_ignores_firmware_command_echo(self) -> None:
        connection = ScriptedTelnetConnection(echo_commands=True)
        shell = CameraShell(
            username="root",
            password=None,
            timeout=2,
            max_file_bytes=4096,
            connector=lambda _address, _timeout: connection,
        )

        result = shell.read_file("127.0.0.1", "config_xml")

        self.assertTrue(result.content.startswith(b"<?xml"))
        self.assertNotIn(b"cat /mnt/mtd/config.xml", result.content)

    def test_read_preserves_lf_bytes_across_telnet_nvt_transport(self) -> None:
        source = b"<root>\n  <Width>640</Width>\n</root>\n"
        connection = ScriptedTelnetConnection(
            content=source,
            nvt_translate_output=True,
        )
        shell = CameraShell(
            username="root",
            password=None,
            timeout=2,
            max_file_bytes=4096,
            connector=lambda _address, _timeout: connection,
        )

        result = shell.read_file("127.0.0.1", "config_xml")

        self.assertEqual(result.content, source)
        self.assertNotIn(b"\r", result.content)

    def test_rejects_oversized_and_binary_camera_files(self) -> None:
        for content, error in (
            (b"x" * 65, CameraFileTooLarge),
            (b"binary\x00content", CameraShellError),
        ):
            with self.subTest(error=error.__name__):
                connection = ScriptedTelnetConnection(content=content)
                shell = CameraShell(
                    username="root",
                    password=None,
                    timeout=2,
                    max_file_bytes=64,
                    connector=lambda _address, _timeout: connection,
                )

                with self.assertRaises(error):
                    shell.read_file("127.0.0.1", "config_xml")


class ScriptedTelnetConnection:
    def __init__(
        self,
        *,
        content: bytes = (
            b"<?xml version=\"1.0\"?>\n"
            b"<root><Password>raw</Password></root>"
        ),
        echo_commands: bool = False,
        nvt_translate_output: bool = False,
    ) -> None:
        self.buffer = bytearray(b"\xff\xfd\x01A320D login: ")
        self.content = content
        self.username = ""
        self.commands: list[str] = []
        self.echo_commands = echo_commands
        self.nvt_translate_output = nvt_translate_output

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return None

    def settimeout(self, _timeout: float) -> None:
        pass

    def recv(self, size: int) -> bytes:
        chunk = bytes(self.buffer[:size])
        del self.buffer[:size]
        return chunk

    def sendall(self, payload: bytes) -> None:
        line = payload.decode().strip()
        if not self.username:
            self.username = line
            self.buffer.extend(b"# ")
            return
        self.commands.append(f"{self.username}|{line}")
        marker = re.search(r"(__WIPCAM_FILE_END_[0-9a-f]+__)", line)
        if marker is None and line == "reboot":
            return
        assert marker is not None
        start_marker = re.search(
            r"(__WIPCAM_FILE_START_[0-9a-f]+__)", line
        )
        assert start_marker is not None
        if self.echo_commands:
            self.buffer.extend(line.encode() + b"\r\r\n")
        uses_hex_transport = "hexdump -v -e" in line
        transported_content = (
            self.content.hex().encode()
            if uses_hex_transport
            else self.content
        )
        if self.nvt_translate_output and not uses_hex_transport:
            transported_content = transported_content.replace(
                b"\n",
                b"\r\n",
            )
        self.buffer.extend(
            b"\n"
            + start_marker.group(1).encode()
            + b"\n"
            + transported_content
            + b"\n"
            + marker.group(1).encode()
            + b"0\n# "
        )


class FakeClock:
    def __init__(self) -> None:
        self.value = 0.0

    def __call__(self) -> float:
        return self.value

    def sleep(self, seconds: float) -> None:
        self.value += seconds


class ReachableProbe:
    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return None

    def close(self) -> None:
        pass


class RebootConnector:
    def __init__(self, outcomes: list[object]) -> None:
        self.outcomes = outcomes

    def __call__(self, _address, _timeout):
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


class RebootNeedsDrainConnection(ScriptedTelnetConnection):
    def __init__(self) -> None:
        super().__init__()
        self.command_consumed = False

    def recv(self, size: int) -> bytes:
        chunk = super().recv(size)
        if self.commands and not chunk:
            self.command_consumed = True
        return chunk


class DrainAwareRebootConnector:
    def __init__(self, connection: RebootNeedsDrainConnection) -> None:
        self.connection = connection
        self.calls = 0

    def __call__(self, _address, _timeout):
        self.calls += 1
        if self.calls == 1:
            return self.connection
        if self.connection.command_consumed:
            raise OSError("camera offline")
        return ReachableProbe()


class MinimalBusyBoxTelnetConnection:
    def __init__(self) -> None:
        self.buffer = bytearray(b"A320D login: ")
        self.username = ""
        self.upload = b""
        self.verification = ""
        self.upload_was_read_back = False

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return None

    def settimeout(self, _timeout: float) -> None:
        pass

    def recv(self, size: int) -> bytes:
        if not self.buffer:
            raise socket.timeout
        chunk = bytes(self.buffer[:size])
        del self.buffer[:size]
        return chunk

    def sendall(self, payload: bytes) -> None:
        if not self.username:
            self.username = payload.decode().strip()
            self.buffer.extend(b"# ")
            return
        if payload == b"\x04\x04":
            return
        text = payload.decode()
        delimiter_match = re.search(
            r"<<'(__WIPCAM_UPLOAD_[0-9a-f]+__)'\n",
            text,
        )
        if delimiter_match is not None:
            marker = re.search(
                r"(__WIPCAM_WRITE_END_[0-9a-f]+__)",
                text,
            )
            assert marker is not None
            self.buffer.extend(
                b"\n" + marker.group(1).encode() + b"90\n# "
            )
            return

        octal_match = re.search(
            r"printf '%b' '((?:\\[0-7]{3})+)' >> ",
            text,
        )
        if octal_match is not None:
            self.upload += bytes(
                int(value, 8)
                for value in re.findall(
                    r"\\([0-7]{3})",
                    octal_match.group(1),
                )
            )
            self.buffer.extend(b"# ")
            return

        hex_start = re.search(
            r"(__WIPCAM_HEX_START_[0-9a-f]+__)",
            text,
        )
        hex_end = re.search(
            r"(__WIPCAM_HEX_END_[0-9a-f]+__)",
            text,
        )
        if hex_start is not None and hex_end is not None:
            self.upload_was_read_back = True
            self.buffer.extend(
                b"\n"
                + hex_start.group(1).encode()
                + b"\n"
                + self.upload.hex().encode()
                + b"\n"
                + hex_end.group(1).encode()
                + b"0\n# "
            )
            return

        marker = re.search(
            r"(__WIPCAM_WRITE_END_[0-9a-f]+__)",
            text,
        )
        if marker is not None:
            self.verification = text
            self.buffer.extend(
                b"\n" + marker.group(1).encode() + b"0\n# "
            )
            return
        self.upload = b""
        self.buffer.extend(b"# ")


if __name__ == "__main__":
    unittest.main()
