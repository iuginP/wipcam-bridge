# WiPcam/PPPP Protocol Overview

This document records the protocol behavior implemented by WiPcam Bridge.
Concrete device identifiers, credentials, network topology, and raw captures
are intentionally omitted.

## LAN discovery

The official application broadcasts a 32-byte UDP `WAI0` request to port
`7200`:

```text
574149300020000000000000000000000000000000000000a89eb6cf00000000
```

The camera replies with a `WAI1` payload. The DID occupies bytes `16..47` and
the display label occupies bytes `48..111`, both as NUL-terminated ASCII.
Responses may originate from an ephemeral UDP port, so discovery must not
require source port `7200`.

The management service performs discovery directly from its authenticated web
interface.

## PPPP transport

Observed camera sessions use a PPPP/PPCS-like UDP transport rather than
RTSP/ONVIF directly. The common header is:

```text
f1 TT LL LL
```

`TT` is the message type and `LL LL` is the big-endian payload length,
excluding the four-byte header.

| Type | Meaning |
| --- | --- |
| `f130` | LAN rendezvous trigger |
| `f140` | direct peer offer |
| `f141` | peer punch |
| `f142` | peer ready |
| `f1d0` | reliable data |
| `f1d1` | reliable-data acknowledgement |
| `f1e0` | keepalive |
| `f1e1` | keepalive acknowledgement |
| `f1f0` | close |

Reliable data carries a channel, rolling index, and application payload.
Channel `0` carries authentication and camera controls; channel `1` carries
media. Implementations must tolerate duplicate, delayed, and reordered packets
while acknowledging the received rolling indices.

## Authentication and media

The camera issues a challenge and expects an encrypted response derived from
the camera security code. Session keys and application-control messages use
the protocol crypto helpers in `crypto.py`; tests use synthetic deterministic
vectors.

After authentication, a video-start control request causes H.264 fragments to
arrive on the media channel. The bridge reorders transport packets, demuxes the
application framing, emits Annex-B H.264, and forwards it to MediaMTX.

## Implementation rules

- Treat all received lengths, channels, and indices as untrusted input.
- Keep receive windows and pending buffers bounded.
- Do not place credentials or decrypted camera configuration in logs.
- Preserve the camera session when only an optional publisher branch fails.
- Base protocol changes on deterministic tests and private hardware evidence.
