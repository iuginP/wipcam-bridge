from __future__ import annotations

import logging
import sys


DEFAULT_LOG_LEVEL = "INFO"
LOG_FORMAT = "%(levelname)s %(name)s: %(message)s"


def normalize_log_level(level: str | None) -> str:
    if not level:
        return DEFAULT_LOG_LEVEL
    normalized = level.upper()
    if normalized not in logging.getLevelNamesMapping():
        raise ValueError(f"unknown log level: {level}")
    return normalized


def configure_logging(level: str | None = None) -> None:
    normalized = normalize_log_level(level)
    logging.basicConfig(
        level=logging.getLevelName(normalized),
        format=LOG_FORMAT,
        stream=sys.stderr,
        force=True,
    )
