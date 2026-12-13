#!/usr/bin/env python3
"""Check the supported Public, private-only and dual-mode Compose models."""

import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]


def load(env, *files):
    command = ["docker", "compose", "--project-directory", ".", "--env-file", env]
    for file in files:
        command.extend(("-f", file))
    result = subprocess.check_output([*command, "config", "--format", "json"], cwd=ROOT, text=True)
    return json.loads(result)["services"]


def verify_private(services):
    private = services["rfc-mcp-docker-serve-private"]
    assert "ports" not in private
    assert set(private["networks"]) == {"private_db_read", "private_ingress", "private_notify"}
    mirror = next(volume for volume in private["volumes"] if volume["target"] == "/mirror")
    assert mirror["volume"]["subpath"] == "serve/private" and mirror["read_only"]
    assert {secret["source"] for secret in private["secrets"]} == {
        "db_ca", "private_serve_database_password", "private_serve_notify_key", "private_serve_cursor_key",
    }
    assert private["environment"]["RFC_SERVE_NOTIFY_BIND"].endswith(":8782")
    assert "RFC_SYNC_SERVE_KEY_FILE" not in private["environment"]
    assert "private_notify" in services["rfc-mcp-docker-sync"]["networks"]
    assert "private_db_read" in services["postgres"]["networks"]
    assert "private_db_read" not in services["oxibelt"]["networks"]
    assert "private_notify" not in services["oxibelt"]["networks"]


if __name__ == "__main__":
    public = load("deploy/compose.env.example", "compose.yml")
    assert "rfc-mcp-docker-serve-private" not in public
    private = load("deploy/compose.private.env.example", "deploy/compose.private-only.yml", "deploy/compose.private.yml")
    verify_private(private)
    assert "rfc-mcp-docker-serve" not in private
    assert "db_read" not in private["postgres"]["networks"]
    assert set(private["oxibelt"]["networks"]) == {"edge_frontend", "private_ingress"}
    assert [port["target"] for port in private["oxibelt"]["ports"]] == [9443]
    dual = load("deploy/compose.dual.env.example", "compose.yml", "deploy/compose.private.yml", "deploy/compose.dual-edge.yml")
    verify_private(dual)
    assert dual["rfc-mcp-docker-serve"] == public["rfc-mcp-docker-serve"]
    assert {port["target"] for port in dual["oxibelt"]["ports"]} == {8443, 9443}
    print("Public, private-only and dual-mode Compose routing, mounts and credentials passed")
