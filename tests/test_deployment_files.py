from __future__ import annotations

import unittest
from pathlib import Path

from wipcam_bridge.settings import (
    BasicAuthSettings,
    DeploymentSettings,
    OidcAuthSettings,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def load_env_example(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        name, value = line.split("=", 1)
        values[name] = value
    return values


class DeploymentFilesTests(unittest.TestCase):
    def test_mediamtx_is_configured_only_by_compose_environment(
        self,
    ) -> None:
        compose = (PROJECT_ROOT / "docker-compose.yml").read_text()

        self.assertFalse((PROJECT_ROOT / "config").exists())
        self.assertNotIn("mediamtx.yml", compose)
        self.assertIn('MTX_API: "true"', compose)
        self.assertIn("MTX_APIADDRESS: 127.0.0.1:9997", compose)
        self.assertIn("MTX_PATHDEFAULTS_SOURCE: publisher", compose)
        self.assertIn(
            'MTX_PATHDEFAULTS_OVERRIDEPUBLISHER: "false"',
            compose,
        )

    def test_local_publish_and_api_permissions_are_separate_from_rtsp_read(
        self,
    ) -> None:
        compose = (PROJECT_ROOT / "docker-compose.yml").read_text()

        self.assertIn(
            "MTX_AUTHINTERNALUSERS_0_IPS: 127.0.0.1,::1",
            compose,
        )
        self.assertIn(
            "MTX_AUTHINTERNALUSERS_0_PERMISSIONS_0_ACTION: publish",
            compose,
        )
        for index in (1, 2):
            self.assertIn(
                f"MTX_AUTHINTERNALUSERS_0_PERMISSIONS_{index}_ACTION: api",
                compose,
            )
        self.assertIn(
            "MTX_AUTHINTERNALUSERS_1_USER: "
            "${WIPCAM_RTSP_READ_USERNAME:-any}",
            compose,
        )
        self.assertIn(
            "MTX_AUTHINTERNALUSERS_1_PASS: "
            "${WIPCAM_RTSP_READ_PASSWORD:-}",
            compose,
        )
        self.assertIn(
            "MTX_AUTHINTERNALUSERS_1_IPS: 0.0.0.0/0,::/0",
            compose,
        )
        for index in range(3):
            self.assertIn(
                f"MTX_AUTHINTERNALUSERS_1_PERMISSIONS_{index}_ACTION: read",
                compose,
            )
        for leaked_permission in ("playback", "metrics", "pprof"):
            self.assertNotIn(
                f"_ACTION: {leaked_permission}",
                compose,
            )

    def test_compose_pins_mediamtx_and_persists_service_data(self) -> None:
        compose = (PROJECT_ROOT / "docker-compose.yml").read_text()

        self.assertIn(
            "${MEDIAMTX_IMAGE:-bluenviron/mediamtx:1.18.2}",
            compose,
        )
        self.assertIn("healthcheck:", compose)
        self.assertIn("condition: service_healthy", compose)
        self.assertIn("wipcam-data:/data", compose)
        self.assertIn("\nvolumes:\n  wipcam-data:", compose)

    def test_compose_runs_the_management_service_with_process_health(self) -> None:
        compose = (PROJECT_ROOT / "docker-compose.yml").read_text()
        dockerfile = (PROJECT_ROOT / "Dockerfile").read_text()

        self.assertIn("wipcam-service:", compose)
        self.assertNotIn("wipcam-gateway:", compose)
        self.assertIn("WIPCAM_DATABASE_PATH: /data/wipcam.sqlite3", compose)
        self.assertIn(
            'test: ["CMD", "python", "-m", "wipcam_bridge.healthcheck"]',
            compose,
        )
        self.assertIn(
            'CMD ["python", "-m", "wipcam_bridge.service"]',
            dockerfile,
        )
        self.assertIn("restart: unless-stopped", compose)
        self.assertIn("stop_grace_period: 30s", compose)
        self.assertIn('max-size: "10m"', compose)
        self.assertIn("pids_limit: 256", compose)

    def test_public_tree_exposes_only_the_compose_managed_service(self) -> None:
        compose = (PROJECT_ROOT / "docker-compose.yml").read_text()
        project = (PROJECT_ROOT / "pyproject.toml").read_text()

        self.assertIn(
            'wipcam-service = "wipcam_bridge.service:main"',
            project,
        )
        self.assertNotIn("wipcam-configure", project)
        self.assertNotIn('wipcam-bridge = "', project)
        self.assertNotIn("./captures", compose)
        for legacy_path in (
            "captures",
            "config",
            "config/wipcam-camera.example.json",
            "src/wipcam_bridge/config.py",
            "src/wipcam_bridge/configurator.py",
            "src/wipcam_bridge/env.py",
            "src/wipcam_bridge/pcap_import.py",
            "tests/fixtures",
        ):
            with self.subTest(legacy_path=legacy_path):
                self.assertFalse((PROJECT_ROOT / legacy_path).exists())

    def test_browser_polling_refreshes_urls_and_live_status_metadata(self) -> None:
        javascript = (
            PROJECT_ROOT / "src" / "wipcam_bridge" / "static" / "app.js"
        ).read_text()

        self.assertIn('fetch("/api/status"', javascript)
        self.assertIn('case "state"', javascript)
        self.assertIn('case "last_frame_at"', javascript)
        self.assertIn('case "audio"', javascript)
        self.assertIn('field === "counters"', javascript)

    def test_compose_examples_cover_both_management_auth_modes(self) -> None:
        examples = PROJECT_ROOT / "deploy" / "examples"
        basic = DeploymentSettings.from_env(
            load_env_example(examples / "basic.env.example")
        )
        oidc = DeploymentSettings.from_env(
            load_env_example(examples / "oidc.env.example")
        )

        self.assertIsInstance(basic.auth, BasicAuthSettings)
        self.assertIsInstance(oidc.auth, OidcAuthSettings)
        self.assertIsNone(basic.rtsp_read_username)
        self.assertIsNone(oidc.rtsp_read_username)

    def test_compose_example_can_enable_independent_rtsp_read_auth(self) -> None:
        example = DeploymentSettings.from_env(
            load_env_example(
                PROJECT_ROOT
                / "deploy"
                / "examples"
                / "basic-rtsp-auth.env.example"
            )
        )

        self.assertIsInstance(example.auth, BasicAuthSettings)
        self.assertEqual(example.rtsp_read_username, "viewer")
        self.assertTrue(example.rtsp_read_password)

    def test_operations_runbook_covers_persistent_volume_recovery(self) -> None:
        runbook = (
            PROJECT_ROOT / "docs" / "runbooks" / "MULTI_CAMERA_SERVICE.md"
        ).read_text()

        for required in (
            "docker compose config",
            "docker compose down",
            "wipcam-data",
            "backup",
            "restore",
            "integrity_check",
            "MediaMTX",
            "OIDC",
        ):
            with self.subTest(required=required):
                self.assertIn(required, runbook)


if __name__ == "__main__":
    unittest.main()
