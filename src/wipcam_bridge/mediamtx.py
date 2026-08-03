from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import urlopen


class MediaMtxError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class MediaPathStatus:
    stream_key: str
    online: bool
    source_type: str | None = None
    video_codec: str | None = None
    width: int | None = None
    height: int | None = None
    audio_codec: str | None = None


def _http_get(url: str, timeout: float) -> bytes:
    with urlopen(url, timeout=timeout) as response:
        return response.read()


class MediaMtxClient:
    def __init__(
        self,
        api_url: str,
        *,
        timeout: float = 1.0,
        http_get: Callable[[str, float], bytes] = _http_get,
    ) -> None:
        self.api_url = api_url.rstrip("/")
        self.timeout = timeout
        self.http_get = http_get

    def reachable(self) -> None:
        try:
            payload: Any = json.loads(
                self.http_get(
                    f"{self.api_url}/v3/paths/list?page=0&itemsPerPage=1",
                    self.timeout,
                ).decode("utf-8")
            )
        except Exception as exc:
            raise MediaMtxError(str(exc)) from exc
        if not isinstance(payload, dict) or not isinstance(
            payload.get("items"), list
        ):
            raise MediaMtxError("invalid MediaMTX paths response")

    def path_status(self, stream_key: str) -> MediaPathStatus:
        url = (
            f"{self.api_url}/v3/paths/get/"
            f"{quote(stream_key, safe='')}"
        )
        try:
            payload: Any = json.loads(
                self.http_get(url, self.timeout).decode("utf-8")
            )
        except HTTPError as exc:
            if exc.code == 404:
                return MediaPathStatus(stream_key=stream_key, online=False)
            raise MediaMtxError(str(exc)) from exc
        except Exception as exc:
            raise MediaMtxError(str(exc)) from exc
        if not isinstance(payload, dict) or payload.get("name") != stream_key:
            raise MediaMtxError("invalid MediaMTX path response")

        source = payload.get("source")
        source_type = (
            source.get("type")
            if isinstance(source, dict) and isinstance(source.get("type"), str)
            else None
        )
        video_codec = None
        width = None
        height = None
        audio_codec = None
        tracks = payload.get("tracks2", [])
        if isinstance(tracks, list):
            for track in tracks:
                if not isinstance(track, dict):
                    continue
                codec = track.get("codec")
                if not isinstance(codec, str):
                    continue
                if codec in {"H264", "H265", "AV1", "VP9", "VP8"}:
                    video_codec = codec
                    codec_props = track.get("codecProps")
                    if isinstance(codec_props, dict):
                        if isinstance(codec_props.get("width"), int):
                            width = codec_props["width"]
                        if isinstance(codec_props.get("height"), int):
                            height = codec_props["height"]
                elif audio_codec is None:
                    audio_codec = codec

        return MediaPathStatus(
            stream_key=stream_key,
            online=payload.get("online") is True,
            source_type=source_type,
            video_codec=video_codec,
            width=width,
            height=height,
            audio_codec=audio_codec,
        )
