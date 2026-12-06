import base64
import json
import os

import pytest

from gnews_collector.gcp_credentials import materialize_credentials

KEY = {"type": "service_account", "client_email": "a@b.iam.gserviceaccount.com", "private_key": "PRIVATE-KEY-PLACEHOLDER"}


def test_noop_without_env():
    assert materialize_credentials({}) is None


def test_noop_when_adc_already_set():
    assert materialize_credentials({"GOOGLE_APPLICATION_CREDENTIALS": "x", "GCP_SA_KEY_JSON": "bad"}) is None


@pytest.mark.parametrize("var,val", [
    ("GCP_SA_KEY_JSON", json.dumps(KEY)),
    ("GCP_SA_KEY_JSON", json.dumps(KEY, indent=2)),
    ("GCP_SA_KEY_B64", base64.b64encode(json.dumps(KEY).encode()).decode()),
])
def test_writes_valid_key_file(var, val):
    env = {var: val}
    path = materialize_credentials(env)
    try:
        assert env["GOOGLE_APPLICATION_CREDENTIALS"] == path
        assert json.load(open(path))["client_email"] == KEY["client_email"]
    finally:
        os.remove(path)


def test_invalid_json_error_has_no_key_material():
    with pytest.raises(RuntimeError) as e:
        materialize_credentials({"GCP_SA_KEY_JSON": '"secret"rest-of-value'})
    assert "secret" not in str(e.value) and "rest-of-value" not in str(e.value)


def test_rejects_non_key_and_bad_base64():
    with pytest.raises(RuntimeError):
        materialize_credentials({"GCP_SA_KEY_JSON": "{}"})
    with pytest.raises(RuntimeError):
        materialize_credentials({"GCP_SA_KEY_B64": "!!notbase64!!"})
