from __future__ import annotations

import json
import os
from urllib.request import urlopen


def main() -> None:
    port = int(os.environ.get("WIPCAM_WEB_PORT", "8080"))
    with urlopen(f"http://127.0.0.1:{port}/healthz", timeout=2.0) as response:
        payload = json.load(response)
    if response.status != 200 or payload != {"status": "ok"}:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
