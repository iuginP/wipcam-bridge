from __future__ import annotations

import unittest

from wipcam_bridge.settings import (
    BasicAuthSettings,
    DeploymentSettings,
    OidcAuthSettings,
    SettingsError,
)


class DeploymentSettingsTests(unittest.TestCase):
    def test_startup_fails_closed_without_auth_mode(self) -> None:
        with self.assertRaisesRegex(SettingsError, "WIPCAM_AUTH_MODE"):
            DeploymentSettings.from_env(
                {
                    "WIPCAM_LAN_BIND_IP": "192.0.2.2",
                }
            )

    def test_basic_auth_and_port_range_are_strictly_loaded(self) -> None:
        settings = DeploymentSettings.from_env(
            {
                "WIPCAM_LAN_BIND_IP": "192.0.2.2",
                "WIPCAM_AUTH_MODE": "basic",
                "WIPCAM_BASIC_USERNAME": "admin",
                "WIPCAM_BASIC_PASSWORD": "fake-admin-password",
                "WIPCAM_WORKER_PORT_RANGE": "14000-14003",
                "WIPCAM_RTSP_READ_USERNAME": "viewer",
                "WIPCAM_RTSP_READ_PASSWORD": "fake-viewer-password",
                "WIPCAM_STILL_IMAGE_CACHE_SECONDS": "3.5",
                "WIPCAM_GATEWAY_TELNET_USER": "camera-root",
                "WIPCAM_GATEWAY_TELNET_PASSWORD": "fake-telnet-password",
                "WIPCAM_CAMERA_FILE_MAX_BYTES": "8192",
                "WIPCAM_GATEWAY_TELNET_REBOOT_COMMAND": "camera-reboot",
                "WIPCAM_CAMERA_REBOOT_GRACE_SECONDS": "12",
                "WIPCAM_CAMERA_REBOOT_RECOVERY_TIMEOUT": "90",
                "WIPCAM_CAMERA_QUIESCE_TIMEOUT": "8",
                "WIPCAM_CAMERA_OPERATION_TIMEOUT": "180",
                "WIPCAM_LOG_LEVEL": "debug",
                "WIPCAM_EXPERIMENTAL_CAMERA_WRITES_ENABLED": "true",
            }
        )

        self.assertEqual(
            settings.auth,
            BasicAuthSettings("admin", "fake-admin-password"),
        )
        self.assertEqual(settings.worker_ports, (14000, 14001, 14002, 14003))
        self.assertEqual(settings.rtsp_read_username, "viewer")
        self.assertEqual(settings.still_image_cache_seconds, 3.5)
        self.assertEqual(settings.telnet_username, "camera-root")
        self.assertEqual(settings.telnet_password, "fake-telnet-password")
        self.assertEqual(settings.camera_file_max_bytes, 8192)
        self.assertEqual(settings.telnet_reboot_command, "camera-reboot")
        self.assertEqual(settings.camera_reboot_grace_seconds, 12)
        self.assertEqual(settings.camera_reboot_recovery_timeout, 90)
        self.assertEqual(settings.camera_quiesce_timeout, 8)
        self.assertEqual(settings.camera_operation_timeout, 180)
        self.assertEqual(settings.log_level, "DEBUG")
        self.assertTrue(settings.experimental_camera_writes_enabled)

    def test_still_image_cache_defaults_to_five_seconds_and_is_positive(
        self,
    ) -> None:
        base = {
            "WIPCAM_LAN_BIND_IP": "192.0.2.2",
            "WIPCAM_AUTH_MODE": "basic",
            "WIPCAM_BASIC_USERNAME": "admin",
            "WIPCAM_BASIC_PASSWORD": "fake-admin-password",
        }

        self.assertEqual(
            DeploymentSettings.from_env(base).still_image_cache_seconds,
            5.0,
        )
        with self.assertRaisesRegex(
            SettingsError,
            "WIPCAM_STILL_IMAGE_CACHE_SECONDS",
        ):
            DeploymentSettings.from_env(
                {**base, "WIPCAM_STILL_IMAGE_CACHE_SECONDS": "0"}
            )

    def test_log_level_and_operation_timeout_are_strictly_loaded(
        self,
    ) -> None:
        base = {
            "WIPCAM_LAN_BIND_IP": "192.0.2.2",
            "WIPCAM_AUTH_MODE": "basic",
            "WIPCAM_BASIC_USERNAME": "admin",
            "WIPCAM_BASIC_PASSWORD": "fake-admin-password",
        }
        with self.assertRaisesRegex(SettingsError, "WIPCAM_LOG_LEVEL"):
            DeploymentSettings.from_env(
                {**base, "WIPCAM_LOG_LEVEL": "verbose-ish"}
            )
        with self.assertRaisesRegex(
            SettingsError,
            "WIPCAM_CAMERA_OPERATION_TIMEOUT",
        ):
            DeploymentSettings.from_env(
                {**base, "WIPCAM_CAMERA_OPERATION_TIMEOUT": "0"}
            )

    def test_low_stream_defaults_and_overrides_are_strictly_loaded(
        self,
    ) -> None:
        base = {
            "WIPCAM_LAN_BIND_IP": "192.0.2.2",
            "WIPCAM_AUTH_MODE": "basic",
            "WIPCAM_BASIC_USERNAME": "admin",
            "WIPCAM_BASIC_PASSWORD": "fake-admin-password",
        }

        defaults = DeploymentSettings.from_env(base)
        configured = DeploymentSettings.from_env(
            {
                **base,
                "WIPCAM_LOW_STREAM_ENABLED": "false",
                "WIPCAM_LOW_STREAM_SUFFIX": "-detect",
                "WIPCAM_LOW_STREAM_WIDTH": "800",
                "WIPCAM_LOW_STREAM_HEIGHT": "450",
                "WIPCAM_LOW_STREAM_FPS": "12",
                "WIPCAM_LOW_STREAM_BITRATE": "768k",
                "WIPCAM_LOW_STREAM_PRESET": "faster",
            }
        )

        self.assertTrue(defaults.low_stream_enabled)
        self.assertEqual(defaults.low_stream.width, 640)
        self.assertFalse(configured.low_stream_enabled)
        self.assertEqual(configured.low_stream.suffix, "-detect")
        self.assertEqual(configured.low_stream.width, 800)
        self.assertEqual(configured.low_stream.height, 450)
        self.assertEqual(configured.low_stream.fps, 12)
        self.assertEqual(configured.low_stream.bitrate, "768k")
        self.assertEqual(configured.low_stream.preset, "faster")

        for name, value in (
            ("WIPCAM_LOW_STREAM_SUFFIX", "../unsafe"),
            ("WIPCAM_LOW_STREAM_WIDTH", "641"),
            ("WIPCAM_LOW_STREAM_HEIGHT", "0"),
            ("WIPCAM_LOW_STREAM_FPS", "61"),
            ("WIPCAM_LOW_STREAM_BITRATE", "arbitrary"),
            ("WIPCAM_LOW_STREAM_PRESET", "placebo"),
        ):
            with self.subTest(name=name), self.assertRaises(SettingsError):
                DeploymentSettings.from_env({**base, name: value})

    def test_oidc_requires_every_mode_specific_setting(self) -> None:
        base = {
            "WIPCAM_LAN_BIND_IP": "192.0.2.2",
            "WIPCAM_AUTH_MODE": "oidc",
            "WIPCAM_OIDC_ISSUER_URL": "https://issuer.example",
            "WIPCAM_OIDC_CLIENT_ID": "camera-admin",
            "WIPCAM_OIDC_CLIENT_SECRET": "fake-client-secret",
            "WIPCAM_OIDC_REDIRECT_URI": "https://camera.example/auth/callback",
            "WIPCAM_SESSION_SIGNING_SECRET": "fake-session-secret",
        }

        settings = DeploymentSettings.from_env(base)

        self.assertIsInstance(settings.auth, OidcAuthSettings)
        with self.assertRaisesRegex(SettingsError, "WIPCAM_OIDC_CLIENT_SECRET"):
            DeploymentSettings.from_env(
                {key: value for key, value in base.items() if key != "WIPCAM_OIDC_CLIENT_SECRET"}
            )

    def test_oidc_issuer_must_be_an_absolute_http_uri(self) -> None:
        base = {
            "WIPCAM_LAN_BIND_IP": "192.0.2.2",
            "WIPCAM_AUTH_MODE": "oidc",
            "WIPCAM_OIDC_ISSUER_URL": "https://issuer.example",
            "WIPCAM_OIDC_CLIENT_ID": "camera-admin",
            "WIPCAM_OIDC_CLIENT_SECRET": "fake-client-secret",
            "WIPCAM_OIDC_REDIRECT_URI": "https://camera.example/auth/callback",
            "WIPCAM_SESSION_SIGNING_SECRET": "fake-session-secret",
        }

        for issuer_url in (
            "issuer.example",
            "ftp://issuer.example",
            "https://user@issuer.example",
            "https://issuer.example:99999",
            "https://issuer.example?tenant=one",
            "https://issuer.example#fragment",
        ):
            with self.subTest(issuer_url=issuer_url), self.assertRaisesRegex(
                SettingsError,
                "WIPCAM_OIDC_ISSUER_URL",
            ):
                DeploymentSettings.from_env(
                    {**base, "WIPCAM_OIDC_ISSUER_URL": issuer_url}
                )

    def test_mediamtx_control_api_must_be_loopback_http(self) -> None:
        base = {
            "WIPCAM_LAN_BIND_IP": "192.0.2.2",
            "WIPCAM_AUTH_MODE": "basic",
            "WIPCAM_BASIC_USERNAME": "admin",
            "WIPCAM_BASIC_PASSWORD": "fake-admin-password",
        }

        for url in (
            "https://127.0.0.1:9997",
            "http://192.0.2.4:9997",
            "http://127.0.0.1:9997/v3",
            "http://user@127.0.0.1:9997",
            "http://127.0.0.1:99999",
        ):
            with self.subTest(url=url), self.assertRaisesRegex(
                SettingsError,
                "WIPCAM_MEDIAMTX_API_URL",
            ):
                DeploymentSettings.from_env(
                    {**base, "WIPCAM_MEDIAMTX_API_URL": url}
                )

        settings = DeploymentSettings.from_env(
            {**base, "WIPCAM_MEDIAMTX_API_URL": "http://[::1]:9997"}
        )
        self.assertEqual(settings.mediamtx_api_url, "http://[::1]:9997")


if __name__ == "__main__":
    unittest.main()
