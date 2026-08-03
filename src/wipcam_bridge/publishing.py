from __future__ import annotations

from urllib.parse import quote


def local_publish_url(stream_key: str, rtsp_port: int) -> str:
    if not stream_key:
        raise ValueError("stream key is required")
    if not 1 <= rtsp_port <= 65535:
        raise ValueError("RTSP port must be between 1 and 65535")
    return f"rtsp://127.0.0.1:{rtsp_port}/{quote(stream_key, safe='')}"
