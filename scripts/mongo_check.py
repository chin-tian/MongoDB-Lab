import json
import logging
import os
import re
import sys
import warnings
from pathlib import Path

import pymongo
from pymongo import errors, monitoring

ENV_FILE = Path(__file__).resolve().parents[1] / ".env"
KEY = "MONGO_LAB_URI"
DEFAULT = "mongodb://127.0.0.1:27017/"
EXPECTED = {"ping", "hello", "buildInfo", "endSessions"}


def target():
    if KEY in os.environ:
        return "process", os.environ[KEY]
    if ENV_FILE.is_file():
        from dotenv import dotenv_values

        values = dotenv_values(ENV_FILE, interpolate=False)
        if KEY in values:
            return "project .env", values[KEY]
    return "default", DEFAULT


def role(hello):
    if hello.get("msg") == "isdbgrid":
        return "mongos"
    if hello.get("setName"):
        for flag, label in (("isWritablePrimary", "primary"), ("secondary", "secondary"),
                            ("arbiterOnly", "arbiter")):
            if hello.get(flag):
                return "replica set / " + label
        return "replica set / other member"
    if hello.get("isreplicaset"):
        return "uninitialized replica set member"
    if hello.get("isWritablePrimary") is True:
        return "standalone"
    return "unknown"


def category(exc):
    code = getattr(exc, "code", None)
    if code == 18:
        return "authentication failed"
    if code == 13:
        return "permission denied"
    if code in (59, 352) or "wire version" in str(exc).lower():
        return "driver/server compatibility or unsupported command"
    if isinstance(exc, errors.ServerSelectionTimeoutError):
        return "server selection timeout (network, TLS or topology)"
    if isinstance(exc, (errors.ConnectionFailure, OSError)):
        return "network, TLS or timeout"
    if isinstance(exc, (errors.ConfigurationError, ValueError, ImportError)):
        return "invalid configuration or missing dependency"
    if isinstance(exc, errors.OperationFailure):
        return f"server rejected command (code {code})"
    return "unexpected error"


class Audit(monitoring.CommandListener):
    """Record command names only. Handshakes may be internal to the driver."""

    def __init__(self):
        self.commands = []
        self.address = None

    def started(self, event):
        self.commands.append(event.command_name)
        if event.command_name == "hello":
            host, port = event.connection_id
            self.address = f"{host}:{port}" if host in ("127.0.0.1", "localhost") else "redacted"

    def succeeded(self, event):
        pass

    def failed(self, event):
        pass


def check():
    audit = Audit()
    result = {"python": sys.version.split()[0], "pymongo": pymongo.version,
              "commands": audit.commands, "role": "unknown"}
    step = "configuration"
    try:
        source, uri = target()
        result["source"] = source
        result["target"] = "127.0.0.1:27017" if source == "default" else "redacted"
        if not uri or not uri.startswith(("mongodb://", "mongodb+srv://")):
            raise ValueError()
        # Prevent discovery of other hosts when using the loopback fallback.
        options = {"directConnection": True} if source == "default" else {}
        with pymongo.MongoClient(
            uri, serverSelectionTimeoutMS=4000, connectTimeoutMS=3000,
            socketTimeoutMS=4000, timeoutMS=5000, retryWrites=False,
            event_listeners=[audit], **options
        ) as client:
            step = "ping"
            client.admin.command("ping")
            result["ping"] = "ok"
            step = "hello"
            hello = client.admin.command("hello")
            result["hello"] = "ok"
            result["role"] = role(hello)
            result["isWritablePrimary"] = hello.get("isWritablePrimary")
            result["target"] = audit.address or result["target"]
            step = "buildInfo"
            try:
                version = client.admin.command("buildInfo").get("version", "")
                result["version"] = (version if re.fullmatch(r"\d+(\.\d+){1,3}", version)
                                     else "missing or nonstandard version")
            except errors.PyMongoError as exc:
                result["version"] = category(exc)
    except Exception as exc:
        result["failure"] = {"step": step, "reason": category(exc)}
    result["unexpected_commands"] = sorted(set(audit.commands) - EXPECTED)
    return result


if __name__ == "__main__":
    if len(sys.argv) != 1:
        sys.exit("Usage: python scripts/mongo_check.py")
    # Library diagnostics can contain credentials, hosts or URI options.
    logging.disable(logging.CRITICAL)
    warnings.simplefilter("ignore")
    report = check()
    print(json.dumps(report, indent=2))
    sys.exit(int("failure" in report or report["role"] == "unknown"
                 or bool(report["unexpected_commands"])))
