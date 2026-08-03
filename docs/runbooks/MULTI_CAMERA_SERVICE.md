# Multi-Camera Service Runbook

This runbook covers the Docker Compose deployment, routine recovery, and the
SQLite data volume. Run commands from the repository root.

## Configure and start

Choose one complete environment example and copy it to `.env`:

```bash
cp deploy/examples/basic.env.example .env
# or:
cp deploy/examples/oidc.env.example .env
# or, for Basic management auth plus RTSP reader auth:
cp deploy/examples/basic-rtsp-auth.env.example .env
```

Replace the documentation address and every `change-me` or `.example` value.
`WIPCAM_LAN_BIND_IP` must be an IPv4 address assigned to the Docker host.
For OIDC, register the exact `WIPCAM_OIDC_REDIRECT_URI` at the provider. Basic
and OIDC protect the management UI; the optional RTSP username and password
protect readers independently.

Validate interpolation before starting:

```bash
docker compose config
docker compose config --environment
```

Treat the rendered configuration as sensitive because it contains credentials.
A missing or incomplete Basic/OIDC configuration makes the management service
exit instead of falling back to unauthenticated access.

Start and inspect the deployment:

```bash
docker compose up -d --build
docker compose ps
docker compose logs --tail=100 wipcam-service mediamtx
```

The management UI is at `http://<host>:8080/`. An enabled camera is `online`
only after camera media, a running FFmpeg publisher, recent frames, and the
corresponding MediaMTX path are all ready.

Each camera card also shows a rolling source-cadence indicator. It reports
completed camera frames per second and the largest recent inter-frame gap.
`smooth` is the normal state; `uneven`, `unstable`, and `stalled` identify
increasingly disruptive source delivery independently of RTSP client
buffering.

The stable `/<stream-key>` path is the source-quality recording feed. With
`WIPCAM_LOW_STREAM_ENABLED=true`, `/<stream-key>-sub` is independently scaled
and encoded for live viewing and detection only while the camera uses
**Request HD (quality 2)**. Switching to **Use camera setting (quality 0)**
stops and removes the low path. Configure its safe suffix, even dimensions,
FPS, bitrate, and encoder preset with the `WIPCAM_LOW_STREAM_*` variables shown
in the deployment examples. A low-path failure does not take the recording
path or camera state offline. Each publisher retains the initial known-
decodable H.264 bootstrap sequence so an isolated FFmpeg restart can recover
without waiting for the camera to resend SPS/PPS.

The gateway flushes video acknowledgements from the age of the first queued
packet. Do not change that timer to measure from the latest packet: continuous
traffic would then wait for a full acknowledgement batch and reintroduce
bursty, visibly skipping video.

Channel `1` is reordered before audio/video demultiplexing, and video frames
are sent to FFmpeg only when complete. The diagnostic counters
`video_sequence_gaps`, `video_missing_packets`, and
`video_sequence_recoveries` distinguish transport loss from a low camera FPS.
After an unrecovered gap, both publishers pause and resume at a clean
SPS/PPS/IDR frame instead of publishing corrupt macroblocks.

The authenticated **Settings** page reports the effective network,
authentication, publishing, storage, timeout, and retry values loaded at
startup. Passwords, OIDC secrets, and session signing keys are never rendered.

## Routine operations

Restart the service without deleting its named `wipcam-data` volume:

```bash
docker compose down
docker compose up -d
docker compose ps
```

Camera definitions and diagnostic summaries are persistent. Worker processes,
retry timers, scan results, and live status are transient and are reconstructed
after startup.

Use **Add camera** to open the combined discovery and configuration view. Its
**Scan** action lists transient detections on the same page. **Test connection**
checks the current unsaved DID, LAN address, and security code and displays the
result without saving. For an already-configured camera, **Add camera** saves
the form independently of the test result. When the factory PIN `123456` is
active, enter and confirm a new PIN: the service changes it, opens a fresh
camera connection with the new PIN, and saves the camera only after that
verification succeeds. Removal is available only from the camera edit page
and asks for confirmation after it is clicked.

The camera details page can retrieve a fixed allowlist of firmware
configuration files over Telnet. The first file request reads the complete
allowlist before atomically retaining one immutable factory baseline per file
in SQLite. Subsequent **View** and **Diff** requests read only the selected
file, wait for the bounded operation, and open the retained SQLite version
directly. Raw content is unchanged, may contain credentials, and is never
written to logs. Each comparison uses two explicitly retained versions;
**Compare to factory** selects the immutable baseline automatically. Configure
the global camera login with
`WIPCAM_GATEWAY_TELNET_USER`, optional
`WIPCAM_GATEWAY_TELNET_PASSWORD`, `WIPCAM_GATEWAY_TELNET_TIMEOUT`, and
`WIPCAM_CAMERA_FILE_MAX_BYTES`. Keep TCP port 23 confined to the trusted camera
LAN.

The snapshot history is part of the same SQLite database covered by the
documented `wipcam-data` backup and restore procedure. Treat those backups as
credential-bearing secrets. Retention keeps every file baseline, five ordinary
`config.xml` pre-change snapshots, and all failed or unknown-outcome evidence.

An enabled camera can be rebooted from its details page. The operation history
shows worker quiesce, Telnet reboot, boot grace, and feed recovery phases. The
action affects only that camera and is successful only when its feed is
`online`. Tune it with `WIPCAM_GATEWAY_TELNET_REBOOT_COMMAND`,
`WIPCAM_CAMERA_REBOOT_GRACE_SECONDS`,
`WIPCAM_CAMERA_REBOOT_RECOVERY_TIMEOUT`, and
`WIPCAM_CAMERA_QUIESCE_TIMEOUT`. A timeout or command failure resumes normal
supervision and leaves a failed operation record.

Operations are queued FIFO for each camera. A camera runs only one operation
at a time, while other cameras remain independent. The hard execution deadline
is configured with `WIPCAM_CAMERA_OPERATION_TIMEOUT` (300 seconds by default).
A timed-out read becomes `failed`; a timed-out reboot or persistent write
becomes `unknown_outcome`, after which the next queued operation may run.

Set `WIPCAM_LOG_LEVEL=DEBUG` temporarily when diagnosing camera controls.
Debug logs include bounded Telnet stages, safe command results, byte counts,
hashes, and exception traces. They deliberately exclude Telnet credentials and
raw camera configuration content. Restore `INFO` after diagnosis.

Use **Edit configuration** for quality selection. **Use camera setting
(quality 0)** and **Request HD (quality 2)** use the stock live-view selector
and report the next freshly observed resolution. When both deployment-level
and camera-level experimental writes are enabled, the persistent quality
choices expose mapped GMAPP2 values `2`, `4`, `6`, and `5`. Each sends
IOCTRL `0x0017`, verifies the camera's `0x0018` response, restarts the feed,
and reports fresh observed dimensions. Values `4` and `6` are the mapped
`640×480 / 20 fps / 768 kbps` SubStream choices; values `2` and `5` map the
SubStream to `640×480 / 20 fps / 256 kbps`.

**Copy MainStream into SubStream** remains available when camera-level
experimental features are enabled. It snapshots `config.xml`, copies the exact
MainStream width, height, frame rate, and bitrate into SubStream, sets video
quality to `5`, writes and verifies the file, reboots, and verifies the observed
stream. The edit preserves all other source bytes, including the XML
declaration, comments, whitespace, and line endings.

Keep `WIPCAM_EXPERIMENTAL_CAMERA_WRITES_ENABLED=false` in normal production
operation. Enabling it exposes a clearly labelled forced-resolution action
for the two tested presets. Each request requires acknowledgement and
confirmation, retains the exact source in SQLite before writing, verifies the
temporary file by size and SHA-256 before replacement, runs `sync`, reboots,
and checks the observed SPS dimensions. A mismatch is a failed operation and
does not trigger an automatic second write. Failed or interrupted evidence is
retained for manual diagnosis.

Retained snapshot previews expose **Restore snapshot (experimental)** only
while the same deployment gate is enabled. Restore captures the current
`config.xml` first, preserves the selected source from retention pruning,
integrity-checks the selected bytes before replacement, reboots, and verifies
that media returns online. It does not automatically retry a failed or
interrupted restore.

Every exact configuration candidate successfully replaced on the camera is
retained as an `applied` SQLite snapshot. Its snapshot page renders a unified
line diff against the immutable first-seen factory baseline. The diff and raw
snapshot may contain cleartext credentials and inherit the same authenticated,
no-store handling as the file viewer.

Inspect logs and health:

```bash
docker compose ps
docker compose logs --since=10m wipcam-service
docker compose logs --since=10m mediamtx
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/readyz
```

`/healthz` is process liveness and intentionally does no dependency I/O.
`/readyz` returns 503 when SQLite is not writable/current, the supervisor loop
is stale, the rendezvous broker reports an error, or the loopback MediaMTX API
is unavailable. Prometheus metrics are at authenticated `/metrics`; use Basic
credentials or an OIDC session and never publish this endpoint without the
same access controls as the UI.

Recommended starting alerts are: readiness failing for two minutes, any
`unknown_outcome` immediately, reconnect counters increasing continuously for
five minutes, and enabled cameras offline longer than
`WIPCAM_OFFLINE_WARNING_SECONDS` (60 seconds by default). The dashboard shows
the last condition locally. Keep `WIPCAM_SUPERVISOR_STALE_SECONDS` above the
supervisor polling interval; its default is five seconds. Alert delivery and
disk monitoring belong to the deployment platform.

The service uses `unless-stopped`, a 30-second graceful-stop window, bounded
PID/memory settings, and rotating 10 MiB container logs. Operation audit events
contain operation/camera IDs, type, risk, initiator, and state; parameters,
security codes, file contents, raw XML, and operation results are excluded.

Do not use `docker compose down -v` during a routine restart: `-v` deletes the
SQLite volume.

## Back up SQLite

The database is `/data/wipcam.sqlite3` inside the service and lives in the
Compose `wipcam-data` volume. The following creates a consistent backup through
SQLite's backup API. It stops the service briefly so the captured diagnostics
cannot change during the operation.

```bash
mkdir -p backups
docker compose stop wipcam-service
docker compose run --rm --no-deps \
  -v "$PWD/backups:/backup" \
  --entrypoint python wipcam-service \
  -c 'import sqlite3; source = sqlite3.connect("/data/wipcam.sqlite3"); target = sqlite3.connect("/backup/wipcam.sqlite3"); source.backup(target); target.close(); source.close()'
docker compose start wipcam-service
```

Verify the backup before relying on it:

```bash
python3 -c 'import sqlite3; db = sqlite3.connect("backups/wipcam.sqlite3"); print(db.execute("PRAGMA integrity_check").fetchone()[0])'
```

The expected result is `ok`. Store `.env` separately in a secrets system; it is
not part of the SQLite backup.

Schedule at least daily backups and retain an off-host generation. Test a
restore quarterly and verify camera rows, configuration snapshots, and
operation history. The registry enables WAL, a five-second busy timeout,
foreign keys, and startup quick/foreign-key checks; use SQLite's backup API as
above rather than copying only the main database file while the service runs.

## Restore SQLite

Restoring replaces the active registry. First make another backup, then stop the
service and copy the verified database into the volume through SQLite:

```bash
docker compose stop wipcam-service
docker compose run --rm --no-deps \
  -v "$PWD/backups:/backup:ro" \
  --entrypoint python wipcam-service \
  -c 'import sqlite3; source = sqlite3.connect("file:/backup/wipcam.sqlite3?mode=ro", uri=True); target = sqlite3.connect("/data/wipcam.sqlite3"); source.backup(target); target.close(); source.close()'
docker compose run --rm --no-deps \
  --entrypoint python wipcam-service \
  -c 'import sqlite3; db = sqlite3.connect("/data/wipcam.sqlite3"); print(db.execute("PRAGMA integrity_check").fetchone()[0])'
docker compose start wipcam-service
docker compose logs --tail=100 wipcam-service
```

Proceed only if the integrity check prints `ok`. On startup, schema migrations
run before workers are reconstructed from enabled camera rows.

## Failure recovery

### Camera remains reconnecting

- Confirm its LAN address is reachable from the configured interface.
- Validate the security code from the camera details page. A wrong code is
  reported as a validation/session error and never disables the desired state.
- Check that its persisted worker port is inside
  `WIPCAM_WORKER_PORT_RANGE` and is not held by another host process.
- Let capped exponential backoff run; repeated manual restarts reset useful
  diagnostics and are usually counterproductive.

### Camera stalls

The gateway restarts a stalled video stream according to
`WIPCAM_STREAM_STALL_SECONDS` and
`WIPCAM_SESSION_RESET_AFTER_STREAM_RESTARTS`. If bounded stream recovery is
exhausted, its worker exits and the supervisor reconnects it without restarting
other cameras.

### MediaMTX outage

During an outage, camera workers may still be connected but feeds are not
reported `online`. Recover and watch path readiness return:

```bash
docker compose restart mediamtx
docker compose logs -f --since=1m mediamtx wipcam-service
```

No registry edit is required. Dynamic paths are recreated by their publishers.

### Port conflict

Check host UDP/TCP listeners before changing the configured range:

```bash
ss -luntp
```

The shared rendezvous port, discovery port, worker range, web port, RTSP port,
and MediaMTX API port must not collide with unrelated host services. Persisted
worker leases are unique; expand or move the whole configured worker range only
during a maintenance restart.

### OIDC provider failure

Provider discovery, authorization, or token errors fail closed. Existing signed
sessions may continue until cleared, but new login attempts return an
authentication error rather than bypassing OIDC. Confirm provider reachability,
issuer metadata, client secret, and exact callback URI, then restart only the
management service if configuration changed:

```bash
docker compose up -d --no-deps --force-recreate wipcam-service
docker compose logs --tail=100 wipcam-service
```

## Upgrade and rollback

Back up SQLite first. Pin image versions, review the rendered
`docker compose config`, build/pull the new version, and recreate the services.
If startup or migrations fail, keep the service stopped, restore the pre-upgrade
backup, deploy the previous application version, and then start it.

Before production enablement, verify the host clock is synchronized (OIDC,
operation deadlines, audit ordering, and cooldowns depend on it), pin both
application base and MediaMTX images by reviewed digest, and scan those images.
Run a four-camera soak and failure-injection matrix; production claims are
incomplete until that hardware acceptance passes.
Keep the resulting hardware addresses, device identifiers, and operational
evidence in a private acceptance record outside the public distribution.

References:

- [Docker volumes: back up, restore, or migrate data volumes](https://docs.docker.com/engine/storage/volumes/#back-up-restore-or-migrate-data-volumes)
- [Docker Compose variable interpolation](https://docs.docker.com/compose/how-tos/environment-variables/variable-interpolation/)