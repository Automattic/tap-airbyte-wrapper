# Copyright (c) 2022 Alex Butler
#
# Permission is hereby granted, free of charge, to any person obtaining a copy of this
# software and associated documentation files (the "Software"), to deal in the Software
# without restriction, including without limitation the rights to use, copy, modify, merge,
# publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons
# to whom the Software is furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all copies or
# substantial portions of the Software.
"""Airbyte tap class"""

from __future__ import annotations

from copy import deepcopy
import errno
import os
import shutil
import signal
import subprocess
import sys
import time
import typing as t
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from functools import lru_cache
from pathlib import Path
from queue import Empty, Queue
from tempfile import TemporaryDirectory
from threading import Lock, Thread
from uuid import UUID

import click
import orjson
import requests
import singer_sdk.singerlib as singer
import virtualenv
from singer_sdk import Stream, Tap
from singer_sdk import typing as th

from tap_airbyte.yarn.service import CONTAINER_CONF_DIR, run_yarn_service, kill_yarn_app
from tap_airbyte.yarn.streaming import TimeoutException, delete_credential_files, wait_for_file

# Sentinel value for broken pipe
PIPE_CLOSED = object()

# Signals to a downstream target that the sync failed part-way and buffered
# records must not be committed. See write_abort_message().
ABORT_MESSAGE_TYPE = "ABORT"

# AirbyteException embeds the connector's stderr, which can be megabytes. Meltano
# forwards tap stdout through a line-length-limited reader, so an untruncated
# reason would trip that limit instead of aborting the target.
MAX_ABORT_REASON_CHARS = 2000


def default(obj):
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    elif isinstance(obj, Decimal):
        return float(obj)
    elif isinstance(obj, UUID):
        return str(obj)
    elif isinstance(obj, bytes):
        return obj.decode("utf-8")
    elif isinstance(obj, Enum):
        return obj.value
    return str(obj)


def write_message(message) -> None:
    try:
        sys.stdout.buffer.write(
            orjson.dumps(message.to_dict(), option=TapAirbyte.ORJSON_OPTS, default=default)
        )
        sys.stdout.buffer.flush()
    except IOError as e:
        # Broken pipe
        if e.errno == errno.EPIPE and TapAirbyte.pipe_status is not PIPE_CLOSED:
            TapAirbyte.logger.info("Received SIGPIPE, stopping sync of stream.")  # type: ignore
            TapAirbyte.pipe_status = PIPE_CLOSED  # type: ignore
            # Prevent BrokenPipe writes to closed stdout
            os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        else:
            raise


STDOUT_LOCK = Lock()
singer.write_message = write_message


_abort_written = False


def abort_message(reason: str = "") -> bytes:
    """Build an ABORT message, carrying why the sync stopped when we know it."""
    payload: t.Dict[str, str] = {"type": ABORT_MESSAGE_TYPE}
    if reason:
        payload["reason"] = reason[:MAX_ABORT_REASON_CHARS]
    return orjson.dumps(payload, option=TapAirbyte.ORJSON_OPTS, default=default)


def write_abort_message(reason: str = "") -> None:
    """Tell a downstream target this sync is incomplete so it discards buffered records.

    Singer has no end-of-stream message, so a target's only completion signal is its
    stdin closing -- and Meltano closes it cleanly even when the tap exits non-zero.
    A target that buffers a full-refresh stream in memory therefore commits a partial
    overwrite as if it were a complete one. ABORT is not a type any target implements,
    and the Singer SDK raises on an unrecognized type while reading lines, which stops
    the target before it reaches end-of-pipe handling.
    """
    global _abort_written
    if _abort_written or TapAirbyte.pipe_status is PIPE_CLOSED:
        return
    _abort_written = True
    try:
        sys.stdout.buffer.write(abort_message(reason))
        sys.stdout.buffer.flush()
    except OSError as e:
        # Logged, not raised: this runs while a failure is already propagating.
        TapAirbyte.logger.warning("Could not write ABORT message: %s", e)  # type: ignore


def abort_on_signal(signum, _frame) -> t.NoReturn:
    """Abort on SIGTERM, which terminates Python without unwinding the stack.

    Without this, sync_all's except clause never runs and the target would read a
    clean EOF. Written here rather than left to the unwind because SystemExit can
    be delayed if the main thread is parked in a blocking read.
    """
    write_abort_message(f"terminated by signal {signal.Signals(signum).name}")
    raise SystemExit(128 + signum)


class AirbyteException(Exception):
    pass


class _StagedRun(t.NamedTuple):
    conf_dir: str
    command_kwargs: dict

    def path(self, name: str) -> str:
        return f"{self.conf_dir}/{name}.json"


class AirbyteMessage(str, Enum):
    RECORD = "RECORD"
    STATE = "STATE"
    LOG = "LOG"
    TRACE = "TRACE"
    CATALOG = "CATALOG"
    SPEC = "SPEC"
    CONNECTION_STATUS = "CONNECTION_STATUS"
    CONTROL = "CONTROL"


# Message types whose body is safe to repeat in an error. Anything else is named by
# type only: a CONTROL message carries the connector's whole config, secrets included.
LOGGABLE_MESSAGE_TYPES = (AirbyteMessage.LOG, AirbyteMessage.TRACE)


def describe_message(message: t.Any) -> str:
    """Name an Airbyte message without repeating its body, which can carry secrets."""
    if not isinstance(message, dict):
        return f"a JSON {type(message).__name__}"
    if message.get("type") == AirbyteMessage.CONTROL:
        control = message.get("control")
        control_type = control.get("type") if isinstance(control, dict) else None
        return f"CONTROL/{control_type}"
    return str(message.get("type"))


def redact_output(output: t.Union[bytes, str]) -> str:
    """Make connector stdout safe to put in an error: keep log and trace lines, and
    replace every other line with a description of what it was."""
    if isinstance(output, bytes):
        output = output.decode("utf-8", errors="replace")
    redacted = []
    for line in output.splitlines():
        if not line.strip():
            continue
        try:
            message = orjson.loads(line)
        except orjson.JSONDecodeError:
            redacted.append(f"<unparseable line of {len(line)} characters>")
            continue
        if isinstance(message, dict) and message.get("type") in LOGGABLE_MESSAGE_TYPES:
            redacted.append(line)
        else:
            redacted.append(f"<{describe_message(message)} message>")
    return "\n".join(redacted)


# These translate between Singer's replication method and Airbyte's sync mode
REPLICATION_METHOD_MAP = {
    "FULL_TABLE": "FULL_REFRESH",
    "INCREMENTAL": "INCREMENTAL",
    "LOG_BASED": "INCREMENTAL",
}
# We are piping to Singer targets, so this field is irrelevant
NOOP_AIRBYTE_SYNC_MODE = "append"


class TapAirbyte(Tap):
    name = "tap-airbyte"
    config_jsonschema = th.PropertiesList(
        th.Property(
            "airbyte_spec",
            th.ObjectType(
                th.Property(
                    "image",
                    th.StringType,
                    required=True,
                    description="Airbyte image to run",
                ),
                th.Property("tag", th.StringType, required=False, default="latest"),
            ),
            required=True,
            description=(
                "Specification for the Airbyte source connector. This is a JSON object minimally"
                " containing the `image` key. The `tag` key is optional and defaults to `latest`."
            ),
        ),
        th.Property(
            "airbyte_config",
            th.ObjectType(),
            required=False,
            description=(
                "Configuration to pass through to the Airbyte source connector, this can be gleaned"
                " by running the the tap with the `--about` flag and the `--config` flag pointing"
                " to a file containing the `airbyte_spec` configuration. This is a JSON object."
            ),
        ),
        th.Property(
            "docker_mounts",
            th.ArrayType(
                th.ObjectType(
                    th.Property(
                        "source",
                        th.StringType,
                        required=True,
                        description="Source path to mount",
                    ),
                    th.Property(
                        "target",
                        th.StringType,
                        required=True,
                        description="Target path to mount",
                    ),
                    th.Property(
                        "type",
                        th.StringType,
                        default="bind",
                        description="Type of mount",
                    ),
                )
            ),
            required=False,
            description=(
                "Docker mounts to make available to the Airbyte container. Expects a list of maps"
                " containing source, target, and type as is documented in the docker --mount"
                " documentation"
            ),
        ),
        th.Property(
            "skip_native_check",
            th.BooleanType,
            required=False,
            default=False,
            description="Disables the check for natively executable sources. By default, AirByte sources are checked "
                        "to see if they are able to be executed natively without using containers. This disables that "
                        "check and forces them to run in containers.",
        ),
        th.Property(
            "native_source_python",
            th.StringType,
            required=False,
            description="Path to Python executable to use.",
        ),
        th.Property(
            "yarn_service_config",
            th.ObjectType(
                th.Property(
                    "base_url",
                    th.StringType,
                    required=True,
                    description="YARN RM base URL",
                ),
                th.Property(
                    "username",
                    th.StringType,
                    required=True,
                    description="YARN RM username",
                ),
                th.Property(
                    "password",
                    th.StringType,
                    required=True,
                    secret=True,
                    description="YARN RM password",
                ),
                th.Property(
                    "extra_headers",
                    th.ObjectType(),
                    required=False,
                    description="Extra headers to pass to the YARN"
                ),
                th.Property(
                    "webhdfs_base_url",
                    th.StringType,
                    required=False,
                    description="Base URL of the WebHDFS endpoint (the tap appends /webhdfs/v1). "
                                "Defaults to base_url; set it when WebHDFS is served from a "
                                "different path or host than the YARN RM API (e.g. behind Knox).",
                ),
                th.Property(
                    "queue",
                    th.StringType,
                    default="default",
                    description="YARN queue to submit the service to (default: default)",
                ),
                th.Property(
                    "timeout",
                    th.IntegerType,
                    default=600,
                    description="Seconds to wait for the connector's first output to land on HDFS "
                                "(covers container scheduling, image pull and the relay's first commit). "
                                "Raises if nothing shows up in time.",
                ),
            ),
            required=False,
            description="Set up a YARN service config for running the Airbyte container. Use only if you want to run "
                        "the Airbyte container as a YARN service.",
        )

    ).to_dict()
    pipe_status = None
    eof_received = None
    # Airbyte image to run
    _image: t.Optional[str] = None  # type: ignore
    _tag: t.Optional[str] = None  # type: ignore
    _docker_mounts: t.Optional[t.List[t.Dict[str, str]]] = None  # type: ignore
    container_runtime = os.getenv("OCI_RUNTIME", "docker")

    # Airbyte -> Demultiplexer -< Singer Streams
    singer_consumers: t.List[Thread] = []
    buffers: t.Dict[str, Queue] = {}

    # State container
    airbyte_state: t.Dict[str, t.Any] = {}

    ORJSON_OPTS = orjson.OPT_APPEND_NEWLINE

    def _ensure_oci(self) -> None:
        """Ensure that the OCI runtime is installed and available."""
        if self.run_on_yarn:
            return # Skip OCI check if running on YARN
        self.logger.info("Checking for %s on PATH.", self.container_runtime)
        if not shutil.which(self.container_runtime):
            self.logger.error(
                "Could not find %s on PATH. Please verify that %s is installed and on PATH.",
                self.container_runtime,
                self.container_runtime,
            )
            sys.exit(1)
        self.logger.info("Found %s on PATH.", self.container_runtime)
        self.logger.info("Checking %s version.", self.container_runtime)
        try:
            subprocess.check_call([self.container_runtime, "version"], stdout=subprocess.DEVNULL)
        except subprocess.CalledProcessError as e:
            self.logger.error(
                (
                    "Failed to execute %s version with exit code %d. Please verify that %s is"
                    " configured correctly."
                ),
                self.container_runtime,
                e.returncode,
                self.container_runtime,
            )
            sys.exit(1)
        self.logger.info("Successfully executed %s version.", self.container_runtime)

    @property
    def run_on_yarn(self) -> bool:
        """Check if the connector should be run on YARN."""
        return bool(self.config.get("yarn_service_config"))

    @contextmanager
    def _staged_run(self, **files: t.Any) -> t.Iterator[_StagedRun]:
        """Write the given JSON documents (config=..., catalog=..., state=...)
        into a per-run dir and yield how to reference them from the connector
        command: `run.path("config")` is the path as the connector sees it,
        `run.command_kwargs` are the to_command() arguments for this run."""
        with TemporaryDirectory() as host_dir:
            for name, document in files.items():
                with open(f"{host_dir}/{name}.json", "wb") as f:
                    f.write(orjson.dumps(document, default=default))
            # Native runs read the host dir directly; containers see it at
            # CONTAINER_CONF_DIR (YARN localization, or a docker bind mount).
            conf_dir = host_dir if self.is_native() else CONTAINER_CONF_DIR
            docker_args = [] if self.run_on_yarn else [
                "--rm", "-i", "-v", f"{host_dir}:{CONTAINER_CONF_DIR}", *self.docker_mounts,
            ]
            yield _StagedRun(conf_dir, {"docker_args": docker_args, "runtime_tmp_dir": host_dir})

    @property
    def native_venv_path(self) -> Path:
        """Get the path to the virtual environment for the connector."""
        return Path(__file__).parent.resolve() / f".venv-airbyte-{self.source_name}"

    @property
    def native_venv_bin_path(self) -> Path:
        """Get the path to the virtual environment for the connector bin."""
        return self.native_venv_path / ("Scripts" if sys.platform == "win32" else "bin")

    def setup_native_connector_venv(self) -> None:
        """Creates a virtual environment and installs the source connector via PyPI"""
        if self.native_venv_path.exists():
            self.logger.info("Virtual environment for source already exists.")
            return

        self.logger.info(
            "Creating virtual environment at %s, using %s Python.",
            self.native_venv_path,
            self.config.get("native_source_python", "default")
        )

        # Construct the arguments list for virtualenv
        args = []

        if self.config.get("native_source_python"):
            args.extend(["-p", self.config["native_source_python"]])
        args.append(str(self.native_venv_path))

        # Run the virtualenv command
        virtualenv.cli_run(args)

        self.logger.info(
            "Installing %s in the virtual environment..",
            self._get_requirement_string()
        )

        subprocess.run(
            [self.native_venv_bin_path / "pip", "install",
             self._get_requirement_string()],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT
        )

    def _run_pip_check(self) -> str:
        process = subprocess.run(
            [self.native_venv_bin_path / "pip", "check"],
            capture_output=True,
            text=True
        )

        return process.stdout

    def _get_requirement_string(self) -> str:
        """Get the requirement string for the source connector."""
        name = f"airbyte-{self.source_name}"
        if self.config["airbyte_spec"]["tag"] != "latest":
            name += f"~={self.config['airbyte_spec']['tag']}"
        return name

    @lru_cache(maxsize=None)
    def is_native(self) -> bool:
        """Check if the connector is available on PyPI and can be managed natively without Docker."""
        is_native = False
        if self.config.get("skip_native_check", False):
            return is_native
        try:
            response = requests.get(
                "https://connectors.airbyte.com/files/registries/v0/oss_registry.json",
                timeout=5,
            )
            response.raise_for_status()
            data = response.json()
            sources = data["sources"]
            image_name = self.config["airbyte_spec"]["image"]
            for source in sources:
                if source["dockerRepository"] == image_name:
                    is_native = source.get("remoteRegistries", {}).get("pypi", {}).get("enabled")
                    break
        except Exception:
            pass
        if is_native:
            self.setup_native_connector_venv()
            pip_result = self._run_pip_check()
            self.logger.info(f"pip check results: {pip_result}")
        else:
            self._ensure_oci()
        return is_native

    def _to_yarn_command(self, *airbyte_cmd: str, runtime_tmp_dir: str):
        """
        Run the Airbyte connector on YARN and return the command to watch the output file.
        """
        yarn_config = self.config["yarn_service_config"]
        # One deadline for the whole start-up: getting scheduled (the app can sit queued
        # behind the queue's AM limit) plus the connector's first output landing on HDFS.
        timeout = int(yarn_config.get("timeout") or 600)
        deadline = time.monotonic() + timeout
        app_id, hdfs_output_path = run_yarn_service(self.config, ' '.join(airbyte_cmd), runtime_tmp_dir,
                                                    timeout=timeout)
        self.logger.debug("Waiting for the output file %s to be created.", hdfs_output_path)
        try:
            wait_for_file(hdfs_output_path,
                          yarn_config=yarn_config,
                          app_id=app_id,
                          timeout=max(deadline - time.monotonic(), 0))
        except TimeoutException:
            # Fail the tap, but don't leave the Airbyte app running with nobody reading it.
            kill_yarn_app(yarn_config, app_id)
            raise
        self.logger.debug("File %s created. Streaming file and Waiting for the YARN application to finish.", hdfs_output_path)
        return [sys.executable, str(Path(os.path.dirname(os.path.abspath(__file__))) / 'yarn/stream_output.py'),
                "--app_id", app_id, "--yarn_config",
                orjson.dumps(self.config["yarn_service_config"]).decode(), hdfs_output_path]


    def to_command(
            self, *airbyte_cmd: str, runtime_tmp_dir: str, docker_args: t.Optional[t.List[str]] = None
    ) -> t.List[t.Union[str, Path]]:
        """Construct the command to run the Airbyte connector."""
        if self.run_on_yarn:
            return self._to_yarn_command(*airbyte_cmd, runtime_tmp_dir=runtime_tmp_dir)
        elif self.is_native():
            return [self.venv / "bin" / self.source_name, *airbyte_cmd]
        return [
                "docker",
                "run",
                *(docker_args or []),
                f"{self.image}:{self.tag}",
                *airbyte_cmd,
            ]

    @property
    def venv(self) -> Path:
        """Get the path to the virtual environment for the connector."""
        return Path(__file__).parent.resolve() / f".venv-airbyte-{self.source_name}"

    @property
    def source_name(self) -> str:
        """Get the name of the source connector."""
        return self.config["airbyte_spec"]["image"].split("/")[1]

    def run_help(self) -> None:
        """Run the help command for the Airbyte connector."""
        with TemporaryDirectory() as runtime_tmp_dir:
            subprocess.run(self.to_command("--help", runtime_tmp_dir=runtime_tmp_dir), check=True)

    def run_spec(self) -> t.Dict[str, t.Any]:
        """Run the spec command for the Airbyte connector."""
        with TemporaryDirectory() as runtime_tmp_dir:
            proc = subprocess.run(
                self.to_command("spec", runtime_tmp_dir=runtime_tmp_dir),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            for line in proc.stdout.decode("utf-8").splitlines():
                try:
                    message = orjson.loads(line)
                except orjson.JSONDecodeError:
                    if line:
                        self._log_unparseable_message(line)
                    continue
                if message["type"] in (AirbyteMessage.LOG, AirbyteMessage.TRACE):
                    self._process_log_message(message)
                elif message["type"] == AirbyteMessage.SPEC:
                    return message["spec"]
                else:
                    self._log_unhandled_message(message)
            if proc.returncode != 0:
                raise AirbyteException(f"Could not run spec for {self.image}:{self.tag}: {proc.stderr}")
            raise AirbyteException(
                "Could not output spec, no spec message received.\n"
                f"Stdout: {redact_output(proc.stdout)}\n"
                f"Stderr: {proc.stderr.decode('utf-8')}"
        )

    @staticmethod
    def print_spec_as_config(spec: t.Dict[str, t.Any]) -> None:
        """Print the spec as a config file to stdout."""
        print("\nSetup Instructions:\n")
        print("airbyte_config:")
        for prop, schema in spec["properties"].items():
            if "description" in schema:
                print(f"  # {schema['description']}")
            print(f"  {prop}: {'fixme' if schema['type'] != 'object' else ''}")
            if schema["type"] == "object":
                if "oneOf" in schema:
                    for i, one_of in enumerate(schema["oneOf"]):
                        print(f"    # Option {i + 1}")
                        for inner_prop, inner_schema in one_of["properties"].items():
                            if inner_prop == "option_title":
                                continue
                            if "description" in inner_schema:
                                print(f"    # {inner_schema['description']}")
                            print(f"    {inner_prop}: fixme")
                else:
                    for inner_prop, inner_schema in schema["properties"].items():
                        if "description" in inner_schema:
                            print(f"    # {inner_schema['description']}")
                        print(f"    {inner_prop}: fixme")

    def run_check(self) -> bool:
        """Run the check command for the Airbyte connector."""
        with self._staged_run(config=self.config.get("airbyte_config", {})) as run:
            proc = subprocess.run(
                self.to_command("check", "--config", run.path("config"), **run.command_kwargs),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
        for line in proc.stdout.decode("utf-8").splitlines():
            try:
                message = orjson.loads(line)
            except orjson.JSONDecodeError:
                if line:
                    self._log_unparseable_message(line)
                continue
            if message["type"] in (AirbyteMessage.LOG, AirbyteMessage.TRACE):
                self._process_log_message(message)
            elif message["type"] == AirbyteMessage.CONNECTION_STATUS:
                if message["connectionStatus"]["status"] == "SUCCEEDED":
                    self.logger.info(
                        "Configuration has been verified via the Airbyte check command."
                    )
                    return True
                else:
                    self.logger.error(
                        "Connection check failed: %s",
                        message["connectionStatus"]["message"],
                    )
                    return False
            else:
                self._log_unhandled_message(message)
        if proc.returncode != 0:
            raise AirbyteException(
                f"Connection check failed with return code {proc.returncode}:"
                f" {proc.stderr.decode()}"
            )
        raise AirbyteException(
            "Could not verify connection, no connection status message received.\n"
            f"Stdout: {redact_output(proc.stdout)}\n"
            f"Stderr: {proc.stderr.decode('utf-8')}"
        )

    def run_connection_test(self) -> bool:
        """Run the connection test for the Airbyte connector."""
        return self.run_check()

    @contextmanager
    def run_read(self) -> t.Iterator[subprocess.Popen]:
        """Run the read command for the Airbyte connector."""
        files = {"config": self.config.get("airbyte_config", {}), "catalog": self.configured_airbyte_catalog}
        if self.airbyte_state:
            # Use the new airbyte state container (state V2) if it exists.
            files["state"] = self.airbyte_state.get("airbyte_state", self.airbyte_state)
            self.logger.debug("Using state: %s", files["state"])
        with self._staged_run(**files) as run:
            proc = subprocess.Popen(
                self.to_command(
                    "read",
                    "--config", run.path("config"),
                    "--catalog", run.path("catalog"),
                    *(["--state", run.path("state")] if self.airbyte_state else []),
                    **run.command_kwargs,
                ),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            try:
                # Context is held until EOF or exception
                yield proc
            finally:
                if not self.eof_received:
                    # On YARN, proc is the stream_output.py watcher — the actual YARN app
                    # keeps running after proc is killed, so we must kill it explicitly.
                    if self.run_on_yarn and "--app_id" in proc.args:
                        app_id = proc.args[proc.args.index("--app_id") + 1]
                        kill_yarn_app(self.config["yarn_service_config"], app_id)
                        # The watcher is about to be killed, so its own cleanup won't run.
                        delete_credential_files(self.config["yarn_service_config"], str(proc.args[-1]))
                    proc.kill()
                    self.logger.warning("Airbyte process terminated before EOF message received.")
                self.logger.debug("Waiting for Airbyte process to terminate.")
                returncode = proc.wait()
                if not self.eof_received and TapAirbyte.pipe_status is not PIPE_CLOSED:
                    # If EOF was not received, the process was killed and we should raise an exception
                    type_, value, _ = sys.exc_info()
                    err = type_.__name__ if type_ else "UnknownError"
                    raise AirbyteException(f"Airbyte process terminated early:\n{err}: {value}")
                if returncode != 0 and TapAirbyte.pipe_status is not PIPE_CLOSED:
                    # If EOF was received, the process should have exited with return code 0
                    raise AirbyteException(
                        f"Airbyte process failed with return code {returncode}:"
                        f" {proc.stderr.read() if proc.stderr else ''}"
                    )

    def _log_unparseable_message(self, line: t.Union[bytes, str]) -> None:
        """Report output that is not JSON without repeating it: a truncated or
        malformed message can carry the same secrets as a whole one."""
        self.logger.warning(
            "Could not parse a message of %d characters; its content is not logged.",
            len(line),
        )

    def _log_unhandled_message(self, message: t.Any) -> None:
        """Report a message the tap does not act on, by type only."""
        if (
            isinstance(message, dict)
            and message.get("type") == AirbyteMessage.CONTROL
        ):
            control = message.get("control")
            if isinstance(control, dict) and control.get("type") == "CONNECTOR_CONFIG":
                self.logger.warning(
                    "The connector sent an updated config (CONTROL/CONNECTOR_CONFIG)."
                    " The tap does not save it, so anything the connector changed,"
                    " such as a rotated token, is lost when this run ends."
                )
            else:
                self.logger.debug("Ignoring a %s message.", describe_message(message))
            return
        self.logger.warning(
            "Unhandled %s message; its content is not logged.",
            describe_message(message),
        )

    def _process_log_message(self, airbyte_message: t.Dict[str, t.Any]) -> None:
        """Process log messages from Airbyte."""
        if airbyte_message["type"] == AirbyteMessage.LOG:
            self.logger.info(airbyte_message["log"])
        elif airbyte_message["type"] == AirbyteMessage.TRACE:
            if airbyte_message["trace"].get("type") == "ERROR":
                exc = AirbyteException(
                    airbyte_message["trace"]["error"].get("stack_trace", "Airbyte process failed.")
                )
                self.logger.critical(
                    airbyte_message["trace"]["error"]["message"],
                    exc_info=exc,
                )
                raise exc
            self.logger.debug(airbyte_message["trace"])

    @property
    def image(self) -> str:
        """Get the Airbyte connector image."""
        if not self._image:
            try:
                self._image: str = self.config["airbyte_spec"]["image"]
            except KeyError:
                raise AirbyteException(
                    "Airbyte spec is missing required fields. Please ensure you are passing"
                    " --config and that the passed config contains airbyte_spec."
                ) from KeyError
        return self._image

    @property
    def tag(self) -> str:
        """Get the Airbyte connector tag."""
        if not self._tag:
            try:
                self._tag: str = t.cast(dict, self.config["airbyte_spec"]).get("tag", "latest")
            except KeyError:
                raise AirbyteException(
                    "Airbyte spec is missing required fields. Please ensure you are passing"
                    " --config and that the passed config contains airbyte_spec."
                ) from KeyError
        return self._tag

    @property
    def docker_mounts(self) -> t.List[str]:
        """Get the Docker mounts for the Airbyte connector."""
        if not self._docker_mounts:
            configured_mounts = []
            mounts = self.config.get("docker_mounts", [])
            mount: t.Dict[str, str]
            for mount in mounts:
                configured_mounts.extend(
                    [
                        "--mount",
                        (
                            f"source={mount['source']},target={mount['target']},type={mount.get('type', 'bind')}"
                        ),
                    ]
                )
            self._docker_mounts: t.List[str] = configured_mounts
        return self._docker_mounts

    @property
    @lru_cache(maxsize=None)
    def airbyte_catalog(self) -> t.Dict[str, t.Any]:
        """Get the Airbyte catalog."""
        with self._staged_run(config=self.config.get("airbyte_config", {})) as run:
            proc = subprocess.run(
                self.to_command("discover", "--config", run.path("config"), **run.command_kwargs),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
        for line in proc.stdout.decode("utf-8").splitlines():
            try:
                message = orjson.loads(line)
            except orjson.JSONDecodeError:
                continue
            if message["type"] in (AirbyteMessage.LOG, AirbyteMessage.TRACE):
                self._process_log_message(message)
            elif message["type"] == AirbyteMessage.CATALOG:
                return message["catalog"]
        if proc.returncode != 0:
            raise AirbyteException(
                f"Discover failed with return code {proc.returncode}: {proc.stderr.decode()}"
            )
        raise AirbyteException(
            "Could not discover catalog, no catalog message received. \n"
            f"Stdout: {redact_output(proc.stdout)}\n"
            f"Stderr: {proc.stderr.decode('utf-8')}"
        )

    @property
    def configured_airbyte_catalog(self) -> t.Dict[str, t.Any]:
        """Get the Airbyte catalog with only selected streams."""
        output = {"streams": []}
        for stream in self.airbyte_catalog["streams"]:
            entry = self.catalog.get_stream(stream["name"])
            if entry is None:
                continue
            if entry.metadata.root.selected is False:
                continue
            try:
                sync_mode = REPLICATION_METHOD_MAP.get(
                    (entry.replication_method or "FULL_REFRESH").upper(),
                    stream["supported_sync_modes"][0],
                )
                if sync_mode.lower() not in stream["supported_sync_modes"]:
                    sync_mode = stream["supported_sync_modes"][0]
            except (IndexError, KeyError):
                sync_mode = "FULL_REFRESH"
            output["streams"].append(
                {
                    "stream": stream,
                    "sync_mode": sync_mode.lower(),
                    "destination_sync_mode": NOOP_AIRBYTE_SYNC_MODE,
                }
            )
        return output

    def load_state(self, state: t.Dict[str, t.Any]) -> None:
        """Load the state from the Airbyte source."""
        super().load_state(state)
        self.airbyte_state = state

    def sync_all(self) -> None:
        """Sync all streams, telling the target to discard its buffer if we fail."""
        previous_sigterm = signal.signal(signal.SIGTERM, abort_on_signal)
        try:
            self._sync_streams()
        except BaseException as e:
            write_abort_message(f"{type(e).__name__}: {e}")
            raise
        finally:
            signal.signal(signal.SIGTERM, previous_sigterm)

    def _sync_streams(self) -> None:
        """Sync all streams from the Airbyte source."""
        stream: Stream
        self.eof_received = False
        for stream in self.streams.values():
            if not stream.selected and not stream.has_selected_descendents:
                self.logger.info(f"Skipping deselected stream '{stream.name}'.")
                continue
            consumer = Thread(target=stream.sync, daemon=True)
            consumer.start()
            self.singer_consumers.append(consumer)
        t1 = time.perf_counter()
        with self.run_read() as airbyte_job:
            # Main processor loop
            if airbyte_job.stdout is None:
                raise AirbyteException("Could not start Airbyte process.")
            while TapAirbyte.pipe_status is not PIPE_CLOSED:
                message = airbyte_job.stdout.readline()
                if not message and airbyte_job.poll() is not None:
                    self.eof_received = True
                    break
                try:
                    airbyte_message = orjson.loads(message)
                except orjson.JSONDecodeError:
                    if message:
                        self._log_unparseable_message(message)
                    continue
                if airbyte_message["type"] == AirbyteMessage.RECORD:
                    stream_buffer: Queue = self.buffers.setdefault(
                        airbyte_message["record"]["stream"],
                        Queue(),
                    )
                    stream_buffer.put_nowait(airbyte_message["record"]["data"])
                elif airbyte_message["type"] in (
                        AirbyteMessage.LOG,
                        AirbyteMessage.TRACE,
                ):
                    self._process_log_message(airbyte_message)
                elif airbyte_message["type"] == AirbyteMessage.STATE:
                    # See: https://docs.airbyte.com/understanding-airbyte/database-data-catalog
                    # for how this state should be handled.
                    state_message = deepcopy(airbyte_message["state"])
                    state_type = state_message["type"]

                    if "airbyte_state" not in self.airbyte_state:
                        self.airbyte_state["airbyte_state"] = []

                    # The airbyte_state_v2 here should adhere to the link above.
                    existing_airbyte_state_v2: list[dict] = deepcopy(self.airbyte_state["airbyte_state"])
                    if state_type == "STREAM":
                        stream_descriptor = state_message["stream"]["stream_descriptor"]
                        stream_state = state_message["stream"]["stream_state"]

                        # Update the state for this stream descriptor or add it to the list.
                        found = False
                        for existing_state in existing_airbyte_state_v2:
                            if existing_state["type"] == "STREAM" and existing_state["stream"]["stream_descriptor"] == stream_descriptor:
                                existing_state["stream"]["stream_state"] = stream_state
                                found = True
                                break
                        if not found:
                            existing_airbyte_state_v2.append({
                                "type": "STREAM",
                                "stream": state_message["stream"]
                            })
                    elif state_type == "GLOBAL":
                        # Update the global state.
                        found = False
                        for existing_state in existing_airbyte_state_v2:
                            if existing_state["type"] == "GLOBAL":
                                existing_state["global"] = state_message["global"]
                                found = True
                                break
                        if not found:
                            existing_airbyte_state_v2.append({
                                "type": "GLOBAL",
                                "global": state_message["global"]
                            })
                    elif state_type == "LEGACY":
                        # One record per connector.
                        existing_airbyte_state_v2.clear()
                        existing_airbyte_state_v2.append(
                            {
                                "type": "LEGACY",
                                "legacy": state_message["legacy"]
                            }
                        )

                    if "data" in state_message:
                        unpacked_state = state_message["data"]
                    elif state_type == "STREAM":
                        unpacked_state = state_message["stream"]
                    elif state_type == "GLOBAL":
                        unpacked_state = state_message["global"]
                    elif state_type == "LEGACY":
                        unpacked_state = state_message["legacy"]

                    # Keep the legacy state behavior, but append the new state under a new key.
                    # Deepcopy here since existing_airbyte_state_v2 can reference the same object.
                    self.airbyte_state = deepcopy(unpacked_state)
                    self.airbyte_state['airbyte_state'] = existing_airbyte_state_v2

                    with STDOUT_LOCK:
                        singer.write_message(singer.StateMessage(self.airbyte_state))
                else:
                    self._log_unhandled_message(airbyte_message)
        # Daemon threads will be terminated when the main thread exits,
        # so we do not need to wait on them to join after SIGPIPE
        if TapAirbyte.pipe_status is not PIPE_CLOSED:
            self.logger.info("Waiting for sync threads to finish...")
            for sync in self.singer_consumers:
                sync.join()
            # Write final state if EOF was received from Airbyte
            if self.eof_received:
                with STDOUT_LOCK:
                    singer.write_message(singer.StateMessage(self.airbyte_state))
        t2 = time.perf_counter()
        for stream in self.streams.values():
            stream.log_sync_costs()
        self.logger.info(f"Synced {len(self.streams)} streams in {t2 - t1:0.2f} seconds.")

    def discover_streams(self) -> t.List["AirbyteStream"]:
        """Discover streams from the Airbyte catalog."""
        output_streams: t.List[AirbyteStream] = []
        stream: t.Dict[str, t.Any]
        for stream in self.airbyte_catalog["streams"]:
            airbyte_stream = AirbyteStream(
                tap=self,
                name=stream["name"],
                schema=stream["json_schema"],
            )
            try:
                # this is [str, ...?] in the Airbyte catalog
                if "cursor_field" in stream and isinstance(stream["cursor_field"][0], str):
                    airbyte_stream.replication_key = stream["cursor_field"][0]
                elif (
                        "source_defined_cursor" in stream
                        and isinstance(stream["source_defined_cursor"], bool)
                        and stream["source_defined_cursor"]
                ):
                    # The stream has a source defined cursor. Try using that
                    if "default_cursor_field" in stream and isinstance(
                            stream["default_cursor_field"][0], str
                    ):
                        airbyte_stream.replication_key = stream["default_cursor_field"][0]
                    else:
                        self.logger.warning(
                            f"Stream {stream['name']} has a source defined cursor but no default_cursor_field."
                        )
            except IndexError:
                pass
            try:
                # this is [[str, ...]] in the Airbyte catalog
                if "primary_key" in stream and isinstance(stream["primary_key"][0], t.List):
                    airbyte_stream.primary_keys = stream["primary_key"][0]
                elif "source_defined_primary_key" in stream and isinstance(
                        stream["source_defined_primary_key"][0], t.List
                ):
                    airbyte_stream.primary_keys = stream["source_defined_primary_key"][0]
            except IndexError:
                pass
            output_streams.append(airbyte_stream)
        return output_streams


class AirbyteStream(Stream):
    """Stream class for Airbyte streams."""

    def __init__(self, tap: TapAirbyte, schema: dict, name: str) -> None:
        super().__init__(tap, schema, name)
        self.parent = tap
        self._buffer: t.Optional[Queue] = None

    def _write_record_message(self, record: dict) -> None:
        for record_message in self._generate_record_messages(record):
            with STDOUT_LOCK:
                singer.write_message(record_message)

    def _write_state_message(self) -> None:
        pass

    def _increment_stream_state(self, *args, **kwargs) -> None:
        pass

    @property
    def buffer(self) -> Queue:
        """Get the buffer for the stream."""
        if not self._buffer:
            while self.name not in self.parent.buffers:
                if self.parent.eof_received:
                    # EOF received, no records for this stream
                    self._buffer = Queue()
                    break
                self.logger.debug(f"Waiting for records from Airbyte for stream {self.name}...")
                time.sleep(1)
            else:
                self._buffer = self.parent.buffers[self.name]
        return self._buffer

    def get_records(self, context: t.Optional[dict]) -> t.Iterable[dict]:
        """Get records from the stream."""
        while (
                self.parent.eof_received is False or not self.buffer.empty()
        ) and TapAirbyte.pipe_status is not PIPE_CLOSED:
            try:
                # The timeout permits the consumer to re-check the producer is alive
                yield self.buffer.get(timeout=1.0)
            except Empty:
                continue
            self.buffer.task_done()
        if self.name in self.parent.buffers:
            while not self.buffer.empty() and TapAirbyte.pipe_status is not PIPE_CLOSED:
                try:
                    yield self.buffer.get(timeout=1.0)
                except Empty:
                    break
                self.buffer.task_done()


if __name__ == "__main__":
    TapAirbyte.cli()  # type: ignore
