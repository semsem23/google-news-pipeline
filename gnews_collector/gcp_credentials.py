"""Turn a service-account key given as an env var into a key file (for hosts without `gcloud`, e.g. Dagster+)."""
from __future__ import annotations

import base64
import binascii
import json
import os
import tempfile
from collections.abc import MutableMapping


def materialize_credentials(env: MutableMapping[str, str] = os.environ) -> str | None:
    """If GCP_SA_KEY_B64 (base64 of the key file; preferred) or GCP_SA_KEY_JSON is set and
    GOOGLE_APPLICATION_CREDENTIALS isn't, write the key to a private temp file and point
    GOOGLE_APPLICATION_CREDENTIALS at it. Returns the path, or None if nothing to do.
    Never puts key material in an error message."""
    if env.get("GOOGLE_APPLICATION_CREDENTIALS"):
        return None
    b64, raw_json = env.get("GCP_SA_KEY_B64"), env.get("GCP_SA_KEY_JSON")
    if b64 and b64.strip():
        name, raw = "GCP_SA_KEY_B64", None
        try:
            raw = base64.b64decode(b64.strip(), validate=True).decode("utf-8")
        except (binascii.Error, UnicodeDecodeError):
            raise RuntimeError("GCP_SA_KEY_B64 is not valid base64 (expected base64 of the whole key.json)") from None
    elif raw_json and raw_json.strip():
        name, raw = "GCP_SA_KEY_JSON", raw_json
    else:
        return None
    try:
        info = json.loads(raw.strip())
    except json.JSONDecodeError:
        raise RuntimeError(
            f"{name} is not valid JSON (length {len(raw.strip())}, starts with {raw.strip()[:1]!r}). "
            "Paste the entire key file, or set GCP_SA_KEY_B64 to its base64."
        ) from None
    if not isinstance(info, dict) or "private_key" not in info or "client_email" not in info:
        raise RuntimeError(f"{name} parsed as JSON but is not a service-account key (missing private_key/client_email)")
    fd, path = tempfile.mkstemp(suffix=".json")
    with os.fdopen(fd, "w") as fh:  # mkstemp creates the file 0600
        json.dump(info, fh)
    env["GOOGLE_APPLICATION_CREDENTIALS"] = path
    return path
