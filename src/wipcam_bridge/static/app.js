function formatRtspUrl(config, pathSegments) {
  let hostname = window.location.hostname;
  if (hostname.includes(":") && !hostname.startsWith("[")) {
    hostname = `[${hostname}]`;
  }
  let credentials = "";
  if (config.username !== null && config.password !== null) {
    credentials =
      `${encodeURIComponent(config.username)}:` +
      `${encodeURIComponent(config.password)}@`;
  }
  const path = pathSegments.map((part) => encodeURIComponent(part)).join("/");
  return `${config.scheme}://${credentials}${hostname}:${config.port}/${path}`;
}

function formatHttpUrl(path) {
  return new URL(path, window.location.origin).href;
}

function updateFirstTimePinRequirements() {
  const section = document.querySelector("[data-first-time-pin]");
  const currentPin = document.querySelector(
    'form.camera-form input[name="security_code"]',
  );
  if (!section || !currentPin) {
    return;
  }
  const factoryPinActive = currentPin.value === "123456";
  section.classList.toggle("factory-pin-active", factoryPinActive);
  for (const field of section.querySelectorAll(
    'input[name="new_security_code"], input[name="confirm_security_code"]',
  )) {
    field.required = factoryPinActive;
  }
}

function formatTimestamp(value, emptyValue) {
  if (value === null) {
    return emptyValue;
  }
  return new Date(value * 1000).toLocaleString();
}

function formatIsoTimestamp(value) {
  return value ? new Date(value).toLocaleString() : "Never";
}

function cadenceHealth(status) {
  const cadence = status?.cadence;
  const fps = cadence?.source_fps;
  const maxGapMs = cadence?.max_gap_ms;
  const frameAgeMs = cadence?.frame_age_ms;
  if (!Number.isFinite(fps)) {
    return { state: "measuring", label: "Measuring…" };
  }

  let state = "smooth";
  if (Number.isFinite(frameAgeMs) && frameAgeMs > 2000) {
    state = "stalled";
  } else if (
    fps < 5 ||
    (Number.isFinite(maxGapMs) && maxGapMs > 500)
  ) {
    state = "unstable";
  } else if (Number.isFinite(maxGapMs) && maxGapMs > 250) {
    state = "uneven";
  }

  const gapLabel = Number.isFinite(maxGapMs)
    ? ` · max gap ${Math.round(maxGapMs)} ms`
    : "";
  return {
    state,
    label: `${fps.toFixed(1)} fps · ${state}${gapLabel}`,
  };
}

function formatStatusField(camera, field) {
  const status = camera.status;
  switch (field) {
    case "state":
      return status?.state ?? "starting";
    case "detail":
      return status?.detail ?? "Awaiting supervisor status";
    case "media":
      if (
        status?.resolution.width !== null &&
        status?.resolution.height !== null
      ) {
        return (
          `${status.resolution.width}×${status.resolution.height}` +
          (status.video_codec ? ` · ${status.video_codec}` : "") +
          (Number.isFinite(status.cadence?.source_fps)
            ? ` · ${status.cadence.source_fps.toFixed(1)} fps observed`
            : "")
        );
      }
      return "Waiting for media";
    case "low_media":
      if (
        status?.low_resolution?.width !== null &&
        status?.low_resolution?.width !== undefined &&
        status?.low_resolution?.height !== null &&
        status?.low_resolution?.height !== undefined
      ) {
        return (
          `${status.low_resolution.width}×${status.low_resolution.height}` +
          (status.low_video_codec ? ` · ${status.low_video_codec}` : "") +
          (Number.isFinite(camera.low_stream_target_fps)
            ? ` · ${camera.low_stream_target_fps} fps target`
            : "")
        );
      }
      return "Waiting for live / detection media";
    case "cadence":
      return cadenceHealth(status).label;
    case "low_publisher_ready":
      return status?.low_publisher_ready ? "ready" : "not ready";
    case "low_mediamtx_ready":
      return status?.low_mediamtx_ready ? "ready" : "not ready";
    case "publisher_ready":
      return status?.publisher_ready ? "ready" : "not ready";
    case "mediamtx_ready":
      return status?.mediamtx_ready ? "ready" : "not ready";
    case "last_transition_at":
      return formatTimestamp(status?.last_transition_at ?? null, "Never");
    case "last_frame_at":
      return formatTimestamp(status?.last_frame_at ?? null, "Never");
    case "next_retry_at":
      return formatTimestamp(status?.next_retry_at ?? null, "None");
    case "last_error":
      return status?.last_error ?? "None";
    case "audio":
      return (
        `${camera.audio_requested ? "requested" : "disabled"} · ` +
        `${camera.audio_published ? "published" : "not published"} · ` +
        `${status?.audio_codec ?? "not observed"}`
      );
    case "last_connected_at":
    case "last_disconnected_at":
    case "last_validation_at":
      return formatIsoTimestamp(camera.diagnostics[field]);
    case "last_validation_result":
      if (camera.diagnostics.last_validation_ok === null) {
        return "Not run";
      }
      if (Boolean(camera.diagnostics.last_validation_ok)) {
        return "succeeded";
      }
      return (
        `failed · ` +
        (camera.diagnostics.last_validation_error ?? "unknown error")
      );
    case "counters":
      return "";
    default:
      return "";
  }
}

function refreshCameraStatus(camera) {
  const cameraId = CSS.escape(camera.id);
  for (const element of document.querySelectorAll(
    `[data-camera-id="${cameraId}"][data-status-field]`,
  )) {
    const field = element.dataset.statusField;
    if (field === "counters") {
      const counters = Object.entries(camera.status?.counters ?? {});
      element.replaceChildren();
      for (const [name, value] of (
        counters.length > 0
          ? counters
          : [["Status", "No worker counters received yet."]]
      )) {
        const row = document.createElement("div");
        const label = document.createElement("dt");
        const count = document.createElement("dd");
        label.textContent = name;
        count.textContent = value;
        row.append(label, count);
        element.append(row);
      }
      continue;
    }
    element.textContent = formatStatusField(camera, field);
    if (field === "state") {
      for (const className of Array.from(element.classList)) {
        if (className.startsWith("state-")) {
          element.classList.remove(className);
        }
      }
      element.classList.add(`state-${camera.status?.state ?? "starting"}`);
    } else if (field === "cadence") {
      const health = cadenceHealth(camera.status);
      for (const className of Array.from(element.classList)) {
        if (className.startsWith("cadence-")) {
          element.classList.remove(className);
        }
      }
      element.classList.add(`cadence-${health.state}`);
      element.title =
        "Source frames observed over the latest rolling measurement window";
    }
  }
}

async function refreshStatus() {
  const response = await fetch("/api/status", {
    headers: { Accept: "application/json" },
    credentials: "same-origin",
  });
  if (!response.ok) {
    return;
  }
  const payload = await response.json();
  for (const camera of payload.cameras) {
    refreshCameraStatus(camera);
    for (const element of document.querySelectorAll(
      `.rtsp-url[data-camera-id="${CSS.escape(camera.id)}"]`,
    )) {
      element.textContent = formatRtspUrl(
        payload.rtsp,
        [element.dataset.rtspPath],
      );
    }
    for (const element of document.querySelectorAll(
      `.still-image-url[data-camera-id="${CSS.escape(camera.id)}"]`,
    )) {
      element.textContent = formatHttpUrl(camera.still_image_url);
    }
  }
}

document.addEventListener("click", async (event) => {
  const writeButton = event.target.closest("[data-confirm-write]");
  if (writeButton) {
    if (window.confirm(writeButton.dataset.confirmWrite)) {
      writeButton.form?.requestSubmit();
    }
    return;
  }
  const rebootButton = event.target.closest("[data-confirm-reboot]");
  if (rebootButton) {
    if (window.confirm(rebootButton.dataset.confirmReboot)) {
      rebootButton.form?.requestSubmit();
    }
    return;
  }
  const deleteButton = event.target.closest("[data-confirm-delete]");
  if (deleteButton) {
    if (window.confirm(deleteButton.dataset.confirmDelete)) {
      deleteButton.form?.requestSubmit();
    }
    return;
  }

  const button = event.target.closest("[data-copy-rtsp], [data-copy-still]");
  if (!button) {
    return;
  }
  const value = button.parentElement.querySelector(
    ".rtsp-url, .still-image-url",
  )?.textContent;
  if (!value) {
    return;
  }
  await navigator.clipboard.writeText(value);
  button.textContent = "Copied";
});

document.addEventListener("input", (event) => {
  if (event.target.matches('input[name="security_code"]')) {
    updateFirstTimePinRequirements();
  }
});

updateFirstTimePinRequirements();

document.addEventListener("change", (event) => {
  const toggle = event.target.closest("[data-auto-submit]");
  toggle?.form?.requestSubmit();
});

refreshStatus().catch(() => {});
window.setInterval(() => refreshStatus().catch(() => {}), 3000);

if (document.querySelector("[data-operation-active]")) {
  window.setTimeout(() => window.location.reload(), 2000);
}
