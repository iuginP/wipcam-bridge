# Architecture

WiPcam Bridge is a LAN-only management and media bridge for WiPcam/OMGuard
cameras. It replaces the discontinued mobile application for local discovery,
camera-session setup, and RTSP publication.

## Runtime components

1. The FastAPI management service authenticates operators and stores camera
   records in SQLite.
2. The supervisor runs one isolated worker process per enabled camera.
3. Each worker establishes a PPPP session, parses camera media, and forwards
   H.264 to the publisher.
4. The publisher exposes a recording stream and, when enabled, a separately
   transcoded low-resolution stream through MediaMTX.
5. Health, readiness, metrics, and camera diagnostics report bounded,
   non-secret operational state.

Camera credentials stay in SQLite and worker configuration. They must never be
written to logs, metrics, exported diagnostics, or URLs.

## Network boundary

The service, cameras, and MediaMTX are expected to share a trusted LAN.
Discovery and PPPP use UDP; optional camera file access and controls use
cleartext Telnet. The management interface must be authenticated and should be
placed behind TLS when accessed outside the host.

RTSP reader authentication is independent from management authentication.
Neither the management interface nor RTSP should be exposed directly to the
public Internet.

## Process isolation

Camera workers have independent ports, retry state, publisher processes, and
stream paths. A failed or misconfigured camera must not interrupt another
camera. The supervisor persists desired configuration but treats scan results,
worker state, and retry timers as transient.

## Data flow

```text
camera discovery -> authenticated camera record -> isolated PPPP worker
       -> H.264 publisher -> MediaMTX -> RTSP recording/live readers
```

The recording branch copies camera H.264 without re-encoding. The optional low
branch scales and encodes independently, so low-stream failure degrades only
that output.

## Safety boundaries

- Persistent camera writes are disabled unless explicitly enabled.
- Camera file access is restricted to a fixed allowlist.
- Retained camera files and SQLite backups may contain credentials.
- Configuration examples use reserved documentation addresses and synthetic
  identifiers only.
- Packet captures, firmware research, live configuration, and hardware
  acceptance records are private development evidence and are not distributed.
