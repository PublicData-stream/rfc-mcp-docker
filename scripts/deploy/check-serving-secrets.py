#!/usr/bin/env python3
"""Validate the file-backed credentials in a resolved Phase 16 Compose model."""

import itertools
import json
from pathlib import Path
import sys


def read(secrets, name, *, binary):
    path = Path(secrets[name]["file"])
    with path.open("rb") as source:
        raw = source.read(4097)
    if binary:
        if len(raw) != 48:
            raise ValueError(f"{name} must contain 48 raw bytes")
    else:
        if raw.endswith(b"\n"):
            raw = raw[:-1].removesuffix(b"\r")
        if not 1 <= len(raw) <= 4096 or any(byte in raw for byte in b"\x00\r\n"):
            raise ValueError(f"{name} must contain a single nonempty password")
        try:
            raw.decode("utf-8")
        except UnicodeDecodeError:
            raise ValueError(f"{name} must contain a UTF-8 password") from None
    return raw


def check(model):
    services = model["services"]
    secrets = model["secrets"]
    dual = "rfc-mcp-docker-serve" in services
    groups = {
        "PostgreSQL administrator": ("postgres_password",),
        "Sync database": ("bootstrap_sync_password", "sync_database_password"),
        "Private Serve database": ("bootstrap_private_serve_password", "private_serve_database_password"),
        "Private cursor": ("private_serve_cursor_key",),
        "Private notification": ("private_serve_notify_key", "private_sync_notify_key"),
        "Feed control": ("sync_feed_key", "feed_feed_key"),
    }
    if dual:
        groups |= {
            "Public Serve database": ("bootstrap_serve_password", "serve_database_password"),
            "Public cursor": ("serve_cursor_key",),
            "Public notification": ("serve_notify_key", "sync_notify_key"),
        }
    values = {}
    for purpose, names in groups.items():
        copies = [read(secrets, name, binary="password" not in name) for name in names]
        if any(copy != copies[0] for copy in copies[1:]):
            raise ValueError(f"{purpose} copies differ")
        values[purpose] = copies[0]
    for (first, first_value), (second, second_value) in itertools.combinations(values.items(), 2):
        if first_value == second_value:
            raise ValueError(f"{first} and {second} credentials must be distinct")


if __name__ == "__main__":
    try:
        check(json.load(sys.stdin))
    except (KeyError, OSError, ValueError) as error:
        sys.exit(f"Serving credentials failed validation: {error}")
    print("Serving credential copies match and each purpose has an independent secret")
