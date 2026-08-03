from __future__ import annotations

import re
import xml.etree.ElementTree as ET


APPROVED_RESOLUTIONS = frozenset({(640, 480), (1280, 720)})


class ConfigurationMutationError(RuntimeError):
    pass


def _replace_unique_child_text(
    source: bytes,
    *,
    parent: bytes,
    child: bytes,
    value: int,
) -> bytes:
    parent_pattern = re.compile(
        rb"(<"
        + re.escape(parent)
        + rb"(?:\s[^>]*)?>)(.*?)(</"
        + re.escape(parent)
        + rb"\s*>)",
        re.DOTALL,
    )
    parent_matches = list(parent_pattern.finditer(source))
    if len(parent_matches) != 1:
        raise ConfigurationMutationError(
            f"config.xml does not contain the exact {parent.decode()} section"
        )
    match = parent_matches[0]
    body = match.group(2)
    child_pattern = re.compile(
        rb"(<"
        + re.escape(child)
        + rb"(?:\s[^>]*)?>)([^<]*)(</"
        + re.escape(child)
        + rb"\s*>)",
        re.DOTALL,
    )
    child_matches = list(child_pattern.finditer(body))
    if len(child_matches) != 1:
        raise ConfigurationMutationError(
            "config.xml does not contain the exact "
            f"{parent.decode()}/{child.decode()} value"
        )
    child_match = child_matches[0]
    replacement = (
        child_match.group(1)
        + str(value).encode("ascii")
        + child_match.group(3)
    )
    updated_body = (
        body[: child_match.start()]
        + replacement
        + body[child_match.end() :]
    )
    return source[: match.start(2)] + updated_body + source[match.end(2) :]


def validate_config_xml(source: bytes) -> None:
    if b"<!DOCTYPE" in source.upper() or b"<!ENTITY" in source.upper():
        raise ConfigurationMutationError(
            "config.xml document type declarations are not supported"
        )
    try:
        ET.fromstring(source)
    except ET.ParseError as exc:
        raise ConfigurationMutationError("config.xml is malformed") from exc


def force_substream_resolution(
    source: bytes,
    width: int,
    height: int,
) -> bytes:
    if (width, height) not in APPROVED_RESOLUTIONS:
        raise ConfigurationMutationError("resolution preset is not approved")
    validate_config_xml(source)
    try:
        root = ET.fromstring(source)
    except ET.ParseError as exc:
        raise ConfigurationMutationError("config.xml is malformed") from exc
    width_nodes = root.findall(
        "./Factory/VideoQuality/SubStream/Width"
    )
    height_nodes = root.findall(
        "./Factory/VideoQuality/SubStream/Height"
    )
    if len(width_nodes) != 1 or len(height_nodes) != 1:
        raise ConfigurationMutationError(
            "config.xml does not contain the exact SubStream dimensions"
        )
    candidate = _replace_unique_child_text(
        source,
        parent=b"SubStream",
        child=b"Width",
        value=width,
    )
    candidate = _replace_unique_child_text(
        candidate,
        parent=b"SubStream",
        child=b"Height",
        value=height,
    )
    try:
        reparsed = ET.fromstring(candidate)
    except ET.ParseError as exc:
        raise ConfigurationMutationError(
            "mutated config.xml could not be reparsed"
        ) from exc
    if (
        reparsed.findtext(
            "./Factory/VideoQuality/SubStream/Width"
        )
        != str(width)
        or reparsed.findtext(
            "./Factory/VideoQuality/SubStream/Height"
        )
        != str(height)
    ):
        raise ConfigurationMutationError(
            "mutated config.xml dimensions did not verify"
        )
    return candidate


def force_substream_to_main_resolution(
    source: bytes,
) -> tuple[bytes, int, int]:
    validate_config_xml(source)
    root = ET.fromstring(source)
    main_path = "./Factory/VideoQuality/MainStream"
    main_fields = {
        name: root.findall(f"{main_path}/{name}")
        for name in ("Width", "Height", "fps", "bitrate")
    }
    quality_nodes = root.findall("./Video/Quality")
    sub_path = "./Factory/VideoQuality/SubStream"
    sub_fields = {
        name: root.findall(f"{sub_path}/{name}")
        for name in ("Width", "Height", "fps", "bitrate")
    }
    if (
        len(quality_nodes) != 1
        or any(len(nodes) != 1 for nodes in main_fields.values())
        or any(len(nodes) != 1 for nodes in sub_fields.values())
    ):
        raise ConfigurationMutationError(
            "config.xml does not contain the exact Full HD profile values"
        )
    try:
        values = {
            name: int(nodes[0].text or "")
            for name, nodes in main_fields.items()
        }
    except ValueError as exc:
        raise ConfigurationMutationError(
            "config.xml MainStream profile is invalid"
        ) from exc
    width = values["Width"]
    height = values["Height"]
    if (width, height) not in APPROVED_RESOLUTIONS:
        raise ConfigurationMutationError(
            "config.xml MainStream resolution is not approved"
        )
    if values["fps"] <= 0 or values["bitrate"] <= 0:
        raise ConfigurationMutationError(
            "config.xml MainStream profile is invalid"
        )

    candidate = _replace_unique_child_text(
        source,
        parent=b"Video",
        child=b"Quality",
        value=5,
    )
    for name, value in values.items():
        candidate = _replace_unique_child_text(
            candidate,
            parent=b"SubStream",
            child=name.encode("ascii"),
            value=value,
        )
    validate_config_xml(candidate)
    reparsed = ET.fromstring(candidate)
    if reparsed.findtext("./Video/Quality") != "5" or any(
        reparsed.findtext(f"{sub_path}/{name}") != str(value)
        for name, value in values.items()
    ):
        raise ConfigurationMutationError(
            "mutated config.xml Full HD profile did not verify"
        )
    return candidate, width, height
