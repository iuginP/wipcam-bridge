from __future__ import annotations

import unittest
from unittest import mock

from wipcam_bridge.camera_runtime import LowStreamConfig
from wipcam_bridge.publisher import DualRtspPublisher, FfmpegRtspPublisher


class FfmpegRtspPublisherTests(unittest.TestCase):
    def test_running_reflects_live_ffmpeg_process(self) -> None:
        publisher = FfmpegRtspPublisher("rtsp://127.0.0.1:8554/wipcam")

        self.assertFalse(publisher.is_running())
        publisher.process = mock.Mock()
        publisher.process.poll.side_effect = [None, 1]

        self.assertTrue(publisher.is_running())
        self.assertFalse(publisher.is_running())

    def test_video_only_command_keeps_audio_disabled(self) -> None:
        publisher = FfmpegRtspPublisher("rtsp://127.0.0.1:8554/wipcam")

        command = publisher._build_command()

        self.assertIn("-hide_banner", command)
        self.assertIn("-an", command)
        self.assertIn("-c:v", command)
        self.assertIn("copy", command)
        self.assertIn("-use_wallclock_as_timestamps", command)
        self.assertNotIn("-c:a", command)

    def test_audio_command_adds_second_pipe_input(self) -> None:
        publisher = FfmpegRtspPublisher(
            "rtsp://127.0.0.1:8554/wipcam",
            enable_audio=True,
            audio_format="s16le",
            audio_sample_rate=8000,
            audio_channels=1,
            audio_codec="aac",
            audio_bitrate="32k",
        )

        command = publisher._build_command(audio_read_fd=7)

        self.assertIn("pipe:0", command)
        self.assertIn("pipe:7", command)
        self.assertIn("-map", command)
        self.assertIn("0:v:0", command)
        self.assertIn("1:a:0", command)
        self.assertIn("-c:a", command)
        self.assertIn("aac", command)
        self.assertIn("-b:a", command)
        self.assertIn("32k", command)
        self.assertEqual(command.count("-use_wallclock_as_timestamps"), 1)
        self.assertEqual(command[command.index("-loglevel") + 1], "error")

    def test_audio_command_requires_audio_fd(self) -> None:
        publisher = FfmpegRtspPublisher("rtsp://127.0.0.1:8554/wipcam", enable_audio=True)

        with self.assertRaises(ValueError):
            publisher._build_command()

    def test_write_audio_starts_audio_enabled_process(self) -> None:
        publisher = FfmpegRtspPublisher("rtsp://127.0.0.1:8554/wipcam", enable_audio=True)
        publisher.start = mock.Mock()  # type: ignore[method-assign]
        publisher.process = mock.Mock()
        publisher.process.poll.return_value = None
        publisher.audio_write_fd = 7

        with mock.patch("os.write", return_value=2) as write:
            publisher.write_audio(b"\x01\x02")

        publisher.start.assert_not_called()
        write.assert_called_once_with(7, b"\x01\x02")

    def test_write_audio_attempts_start_when_process_is_missing(self) -> None:
        publisher = FfmpegRtspPublisher("rtsp://127.0.0.1:8554/wipcam", enable_audio=True)
        publisher.start = mock.Mock()  # type: ignore[method-assign]

        publisher.write_audio(b"\x01\x02")

        publisher.start.assert_called_once_with()

    def test_audio_pipe_is_non_blocking_to_avoid_two_input_deadlock(self) -> None:
        publisher = FfmpegRtspPublisher(
            "rtsp://127.0.0.1:8554/wipcam",
            enable_audio=True,
        )
        process = mock.Mock()
        process.poll.return_value = None
        process.stdin.fileno.return_value = 72

        with (
            mock.patch("os.pipe", return_value=(70, 71)),
            mock.patch("os.set_blocking") as set_blocking,
            mock.patch("os.close"),
            mock.patch("subprocess.Popen", return_value=process),
        ):
            publisher.start()

        self.assertEqual(
            set_blocking.call_args_list,
            [mock.call(71, False), mock.call(72, False)],
        )

    def test_full_audio_pipe_drops_packet_without_resetting_ffmpeg(self) -> None:
        publisher = FfmpegRtspPublisher(
            "rtsp://127.0.0.1:8554/wipcam",
            enable_audio=True,
        )
        publisher.process = mock.Mock()
        publisher.process.poll.return_value = None
        publisher.audio_write_fd = 7
        publisher._reset_process = mock.Mock()  # type: ignore[method-assign]

        with mock.patch(
            "os.write",
            side_effect=BlockingIOError("audio pipe is full"),
        ):
            publisher.write_audio(b"\x01\x02")

        publisher._reset_process.assert_not_called()

    def test_full_video_pipe_queues_payload_without_resetting_ffmpeg(self) -> None:
        publisher = FfmpegRtspPublisher(
            "rtsp://127.0.0.1:8554/wipcam",
            enable_audio=True,
        )
        publisher.process = mock.Mock()
        publisher.process.poll.return_value = None
        publisher.process.stdin.fileno.return_value = 8
        publisher._reset_process = mock.Mock()  # type: ignore[method-assign]

        with mock.patch(
            "os.write",
            side_effect=BlockingIOError("video pipe is full"),
        ):
            publisher.write(b"\x00\x00\x00\x01\x65")

        self.assertEqual(
            publisher.pending_video,
            b"\x00\x00\x00\x01\x65",
        )
        publisher._reset_process.assert_not_called()

    def test_restarted_publisher_seeds_cached_bootstrap_video(self) -> None:
        publisher = FfmpegRtspPublisher(
            "rtsp://127.0.0.1:8554/wipcam",
        )
        process = mock.Mock()
        process.poll.return_value = None
        process.stdin.fileno.return_value = 8
        publisher.process = process
        bootstrap = (
            b"\x00\x00\x00\x01\x67\x42\x00\x1e"
            b"\x00\x00\x00\x01\x68\xce\x31\x52"
            b"\x00\x00\x00\x01\x65\x88\x84"
        )
        captured: list[bytes] = []

        with mock.patch(
            "os.write",
            side_effect=lambda _fd, payload: (
                captured.append(bytes(payload)) or len(payload)
            ),
        ):
            publisher.write(bootstrap)
            publisher.needs_bootstrap = True
            publisher.write(b"\x00\x00\x00\x01\x41\x01")

        self.assertEqual(
            captured[-1],
            bootstrap + b"\x00\x00\x00\x01\x41\x01",
        )

    def test_log_level_can_be_overridden(self) -> None:
        publisher = FfmpegRtspPublisher("rtsp://127.0.0.1:8554/wipcam", ffmpeg_log_level="warning")

        command = publisher._build_command()

        self.assertEqual(command[command.index("-loglevel") + 1], "warning")

    def test_low_stream_command_scales_and_encodes_without_audio(self) -> None:
        publisher = FfmpegRtspPublisher(
            "rtsp://127.0.0.1:8554/wipcam-sub",
            low_stream=LowStreamConfig(),
        )

        command = publisher._build_command()

        self.assertIn("-vf", command)
        video_filter = command[command.index("-vf") + 1]
        self.assertIn("scale=640:360", video_filter)
        self.assertIn("fps=10", video_filter)
        self.assertEqual(command[command.index("-c:v") + 1], "libx264")
        self.assertIn("veryfast", command)
        self.assertIn("512k", command)
        self.assertIn("-an", command)
        self.assertNotIn("-c:a", command)

    def test_dual_publisher_fans_out_video_but_audio_only_to_high(self) -> None:
        high = mock.Mock()
        low = mock.Mock()
        high.is_running.return_value = True
        low.is_running.return_value = False
        publisher = DualRtspPublisher(high=high, low=low)

        publisher.write(b"video")
        publisher.write_audio(b"audio")

        high.write.assert_called_once_with(b"video")
        low.write.assert_called_once_with(b"video")
        high.write_audio.assert_called_once_with(b"audio")
        low.write_audio.assert_not_called()
        self.assertTrue(publisher.is_running())
        self.assertFalse(publisher.low_is_running())

    def test_low_branch_runs_only_while_enabled(self) -> None:
        high = mock.Mock()
        low = mock.Mock()
        publisher = DualRtspPublisher(
            high=high,
            low=low,
            low_enabled=False,
        )
        high_quality = bytes.fromhex(
            "000000016742001e"
            "0000000168ce3152"
            "00000001658888"
        )

        publisher.write(b"default quality")
        publisher.set_low_enabled(True)
        publisher.write(high_quality)
        publisher.set_low_enabled(False)
        publisher.write(b"default quality again")

        self.assertEqual(
            high.write.call_args_list,
            [
                mock.call(b"default quality"),
                mock.call(high_quality),
                mock.call(b"default quality again"),
            ],
        )
        low.write.assert_called_once_with(high_quality)
        low.stop.assert_called_once_with()
        self.assertFalse(publisher.low_is_running())

    def test_newly_enabled_low_branch_waits_for_a_decodable_frame(
        self,
    ) -> None:
        high = mock.Mock()
        low = mock.Mock()
        publisher = DualRtspPublisher(
            high=high,
            low=low,
            low_enabled=False,
        )
        bootstrap = bytes.fromhex(
            "000000016742001e"
            "0000000168ce3152"
            "00000001658888"
        )

        publisher.set_low_enabled(True)
        publisher.write(bytes.fromhex("00000001618888"))
        publisher.write(bootstrap)

        low.write.assert_called_once_with(bootstrap)

    def test_dual_publisher_stops_both_branches(self) -> None:
        high = mock.Mock()
        low = mock.Mock()
        publisher = DualRtspPublisher(high=high, low=low)

        publisher.stop()

        high.stop.assert_called_once_with()
        low.stop.assert_called_once_with()

    def test_one_broken_branch_does_not_block_the_other(self) -> None:
        high = mock.Mock()
        low = mock.Mock()
        high.write.side_effect = OSError("high failed")
        publisher = DualRtspPublisher(high=high, low=low)

        publisher.write(b"first")

        low.write.assert_called_once_with(b"first")

        high.reset_mock()
        low.reset_mock()
        high.write.side_effect = None
        low.write.side_effect = OSError("low failed")

        publisher.write(b"second")

        high.write.assert_called_once_with(b"second")


if __name__ == "__main__":
    unittest.main()
