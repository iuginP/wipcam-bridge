# WiPcam Bridge

WiPcam Bridge discovers and manages WiPcam/OMGuard cameras on a trusted LAN
and republishes each enabled PPPP feed through MediaMTX as RTSP. The service
provides an authenticated web interface, persistent SQLite configuration, and
independent supervision for up to four cameras.

## Run the service

Docker Compose is the only supported production entry point.

Choose an environment example, replace all placeholder values, and start the
Compose stack:

```bash
cp deploy/examples/basic.env.example .env
# Alternatives:
# cp deploy/examples/oidc.env.example .env
# cp deploy/examples/basic-rtsp-auth.env.example .env
docker compose config
docker compose up -d --build
docker compose ps
```

Open `http://<service-host>:8080/`. Basic or OIDC authentication is required
and configured entirely through environment variables. RTSP reader
authentication is optional and independent. Reader URLs use the browser's
hostname, configured RTSP port, and stable camera stream key:

```text
rtsp://<service-host>:8554/<stream-key>       # recording/source quality
rtsp://<service-host>:8554/<stream-key>-sub   # High Quality only; 640×360 live/detection
```

The authenticated status API also provides a per-camera `still_image_url`.
Fetching it captures a JPEG on demand from the recording/source-quality
stream. Concurrent requests share one capture, and the result is briefly
cached. The still-image endpoint uses the same optional reader credentials as
RTSP; administrators can also access it from the management interface.

Both paths come from one camera session. The recording path copies camera H.264
unchanged. When the camera uses **Request HD (quality 2)**, the low path is
independently scaled and encoded; switching back to the camera setting removes
that path. Low-stream failure cannot interrupt recording.

The SQLite database lives in the `wipcam-data` volume. Scan results, worker
state, and retry timers are intentionally transient.

## Management features

The web interface supports:

- transient LAN scanning, manual camera entry, and connection testing before
  an unconditional save;
- compact feed state, enable/disable controls, connection diagnostics, and
  copyable RTSP and fresh JPEG still-image URLs;
- rolling source-cadence health with observed FPS, worst recent frame gap, and
  clear smooth/uneven/unstable/stalled states;
- editing, validation, reboot, stable stream-key changes, and deletion from
  the edit page;
- camera quality requests 0 (use camera setting) and 2 (request HD);
- verified persistent encoder-quality writes for mapped GMAPP2 values
  2, 4, 6, and 5;
- viewing a fixed allowlist of camera files and retaining their versions in
  SQLite;
- comparisons between any two retained versions or against the immutable
  first-read factory baseline;
- a settings page showing effective non-secret runtime configuration.

Camera operations are FIFO per camera and concurrent across cameras. A hard
`WIPCAM_CAMERA_OPERATION_TIMEOUT` prevents one operation from blocking the
queue indefinitely. Timed-out persistent writes are marked
`unknown_outcome`, because the camera may have applied them.

## Experimental persistent writes

Set `WIPCAM_EXPERIMENTAL_CAMERA_WRITES_ENABLED=true` to expose the forced
SubStream configuration change, mapped persistent encoder qualities, and
retained `config.xml` restore. Every persistent operation:

- requires an explicit acknowledgement and confirmation;
- write camera flash and may require manual recovery.

Mapped encoder-quality changes use IOCTRL `0x0017`, require the matching
`0x0018` camera response, restart the live feed, and report the next observed
SPS dimensions. For GMAPP2 firmware, values `4` and `6` map the SubStream to
`640×480 @ 20 fps / 768 kbps`; values `2` and `5` retain a
`640×480 @ 20 fps / 256 kbps` SubStream. The MainStream mapping is displayed
alongside each choice in the edit page. These are expected firmware settings,
not proof of the stream selected by the camera, so observed media remains
authoritative.

Forced resolution copies the MainStream width, height, frame rate, and bitrate
into SubStream and sets quality to `5`. Forced resolution and restore retain
the relevant bytes in SQLite, integrity-check replacements, reboot, and wait
for the feed. The XML edit preserves the declaration, comments, whitespace,
and line endings required by the tested firmware.

## Important configuration

- `WIPCAM_LAN_BIND_IP`: host interface used for camera traffic and scanning.
- `WIPCAM_AUTH_MODE`: `basic` or `oidc`, with the matching credentials.
- `WIPCAM_RTSP_PORT` and optional RTSP reader credentials.
- `WIPCAM_STILL_IMAGE_CACHE_SECONDS`: freshness window for on-demand JPEGs.
- `WIPCAM_LOW_STREAM_*`: enable, suffix, output dimensions, FPS, bitrate, and
  bounded encoder preset for the High Quality live/detection path.
- `WIPCAM_LOG_LEVEL`: `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL`.
- `WIPCAM_GATEWAY_TELNET_USER`, password, and timeout for camera control/files.
- `WIPCAM_CAMERA_OPERATION_TIMEOUT`: hard operation deadline.
- stream stall, restart, reboot recovery, and retry settings shown on the
  authenticated Settings page.

The recording feed reports the camera's observed source FPS. The
live/detection feed separately reports its configured target FPS; raising that
target above the observed source cadence only duplicates frames.

Telnet traffic and retained camera files are cleartext and may contain
credentials. Keep the service on the trusted camera LAN and protect SQLite
backups accordingly. `DEBUG` logs bounded command diagnostics and hashes, but
not credentials or raw configuration bytes.

## Documentation

- [Architecture](docs/architecture/ARCHITECTURE.md)
- [Requirements](docs/architecture/requirements.md)
- [Protocol specification](docs/protocol/PROTOCOL_SPEC.md)
- [Operations runbook](docs/runbooks/MULTI_CAMERA_SERVICE.md)

Private captures, live configuration, hardware acceptance records, and
firmware research are intentionally excluded from the public distribution.
Active code is under `src/wipcam_bridge/`; tests use deterministic synthetic
data under `tests/`.
