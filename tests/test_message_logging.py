"""Connector output that can carry config must never reach the logs or an error."""

import io
import logging
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import PropertyMock, patch

import orjson
import pytest

from tap_airbyte.tap import AirbyteException, TapAirbyte, describe_message, redact_output

SECRET = "s3cr3t-refresh-token"

CONTROL = orjson.dumps(
    {
        "type": "CONTROL",
        "control": {
            "type": "CONNECTOR_CONFIG",
            "emitted_at": 1700000000000,
            "connectorConfig": {"config": {"client_secret": SECRET, "refresh_token": SECRET}},
        },
    }
)
UNKNOWN = orjson.dumps({"type": "SOMETHING_NEW", "payload": {"token": SECRET}})
UNPARSEABLE = b'{"type": "CONTROL", "control": {"connectorConfig": {"config": {"x": "' + SECRET.encode()
LOG = orjson.dumps({"type": "LOG", "log": {"level": "INFO", "message": "starting"}})
SPEC = orjson.dumps({"type": "SPEC", "spec": {"connectionSpecification": {}}})
CONNECTION_OK = orjson.dumps({"type": "CONNECTION_STATUS", "connectionStatus": {"status": "SUCCEEDED"}})
LEAKY = [CONTROL, UNKNOWN, UNPARSEABLE]


def _tap():
    tap = TapAirbyte.__new__(TapAirbyte)
    tap._config = {
        "airbyte_spec": {"image": "airbyte/source-pokeapi", "tag": "0.2.14"},
        "airbyte_config": {},
    }
    return tap


def _completed(*lines, returncode=0):
    return SimpleNamespace(stdout=b"\n".join(lines) + b"\n", stderr=b"", returncode=returncode)


@contextmanager
def _connector_prints(*lines, returncode=0):
    """Run the tap's one-shot commands against a connector that prints `lines`."""
    with patch.object(TapAirbyte, "to_command", return_value=["connector"]), \
            patch.object(TapAirbyte, "is_native", return_value=True), \
            patch.object(TapAirbyte, "run_on_yarn", new_callable=PropertyMock, return_value=False), \
            patch("tap_airbyte.tap.subprocess.run", return_value=_completed(*lines, returncode=returncode)):
        yield


@pytest.fixture
def logs(caplog):
    caplog.set_level(logging.DEBUG)
    return caplog


def test_run_spec_does_not_log_message_bodies(logs):
    with _connector_prints(*LEAKY, SPEC):
        assert _tap().run_spec() == {"connectionSpecification": {}}

    assert SECRET not in logs.text
    assert "CONTROL/CONNECTOR_CONFIG" in logs.text
    assert "Unhandled SOMETHING_NEW message" in logs.text
    assert "Could not parse a message" in logs.text


def test_run_check_does_not_log_message_bodies(logs):
    with _connector_prints(*LEAKY, CONNECTION_OK):
        assert _tap().run_check() is True

    assert SECRET not in logs.text
    assert "CONTROL/CONNECTOR_CONFIG" in logs.text
    assert "Unhandled SOMETHING_NEW message" in logs.text
    assert "Could not parse a message" in logs.text


@pytest.mark.parametrize("command", ["run_spec", "run_check"])
def test_missing_answer_error_does_not_repeat_message_bodies(command, logs):
    with _connector_prints(LOG, *LEAKY):
        with pytest.raises(AirbyteException) as error:
            getattr(_tap(), command)()

    assert SECRET not in str(error.value)
    assert SECRET not in logs.text
    # Log lines are still there to explain what the connector did.
    assert "starting" in str(error.value)


def test_discover_error_does_not_repeat_message_bodies():
    with _connector_prints(LOG, *LEAKY):
        with pytest.raises(AirbyteException) as error:
            _tap().airbyte_catalog

    assert SECRET not in str(error.value)
    assert "starting" in str(error.value)


def test_read_loop_does_not_log_message_bodies(logs):
    tap = _tap()
    tap.singer_consumers = []
    tap.airbyte_state = {}
    job = SimpleNamespace(stdout=io.BytesIO(b"\n".join(LEAKY) + b"\n"), poll=lambda: 0)

    @contextmanager
    def run_read():
        yield job

    with patch.object(TapAirbyte, "streams", new_callable=PropertyMock, return_value={}), \
            patch.object(tap, "run_read", run_read), \
            patch("tap_airbyte.tap.singer.write_message"):
        tap._sync_streams()

    assert SECRET not in logs.text
    assert "CONTROL/CONNECTOR_CONFIG" in logs.text
    assert "Unhandled SOMETHING_NEW message" in logs.text
    assert "Could not parse a message" in logs.text


def test_other_control_messages_are_ignored_quietly(logs):
    other = orjson.dumps({"type": "CONTROL", "control": {"type": "FUTURE_KIND", "data": SECRET}})
    with _connector_prints(other, CONNECTION_OK):
        assert _tap().run_check() is True

    assert SECRET not in logs.text
    assert not [r for r in logs.records if r.levelno >= logging.WARNING]


@pytest.mark.parametrize(
    "message, expected",
    [
        (orjson.loads(CONTROL), "CONTROL/CONNECTOR_CONFIG"),
        ({"type": "CONTROL", "control": SECRET}, "CONTROL/None"),
        (orjson.loads(UNKNOWN), "SOMETHING_NEW"),
        ({"no_type": SECRET}, "None"),
        ([SECRET], "a JSON list"),
        (SECRET, "a JSON str"),
    ],
)
def test_describe_message_never_repeats_the_body(message, expected):
    assert describe_message(message) == expected


def test_redact_output_keeps_only_log_and_trace_lines():
    trace = orjson.dumps({"type": "TRACE", "trace": {"type": "ESTIMATE"}})
    redacted = redact_output(b"\n".join([LOG, CONTROL, b"", trace, UNKNOWN, UNPARSEABLE]))

    assert redacted.splitlines() == [
        LOG.decode(),
        "<CONTROL/CONNECTOR_CONFIG message>",
        trace.decode(),
        "<SOMETHING_NEW message>",
        f"<unparseable line of {len(UNPARSEABLE)} characters>",
    ]
