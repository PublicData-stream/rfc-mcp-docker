#!/usr/bin/env python3
"""Verify native runtime roles, the policy journal, and Private RFC publication."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import uuid

from private_ingress import certificate, openssl, private_file

ROOT = Path(__file__).resolve().parents[2]
APP = "rfc-mcp-docker"
ROLES = ("rfc_serve", "rfc_serve_private", "rfc_sync")


def postgres_image():
    return next(line.split("image: ", 1)[1] for line in (ROOT / "compose.yml").read_text().splitlines()
                if "image: docker.io/library/postgres:" in line)


def run(args):
    docker = ["docker", "--context", args.context]
    name = f"rfc-phase16-runtime-{uuid.uuid4().hex[:12]}"

    def command(*arguments, **kwargs):
        return subprocess.run([*docker, *arguments], check=True, text=True, timeout=45, **kwargs)

    def sql(statement):
        return command("exec", "-i", "-w", "/migrations", name,
                       "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "rfc",
                       input=statement, capture_output=True).stdout.strip()

    with tempfile.TemporaryDirectory(prefix="rfc-phase16-runtime-", dir="/tmp") as work:
        root = Path(work)
        ca, ca_key = root / "ca.crt", root / "ca.key"
        openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=fixture PostgreSQL CA",
                "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-addext", "subjectKeyIdentifier=hash",
                "-days", "1", "-keyout", ca_key, "-out", ca)
        ca.chmod(0o644)
        certificate(root, "postgres", ca, ca_key, server=True)
        password = private_file(root / "password", uuid.uuid4().hex)
        try:
            command("run", "-d", "--rm", "--name", name, "-p", "127.0.0.1::5432",
                    "--tmpfs", "/runtime:mode=1777", "-e", "PGDATA=/runtime/pgdata",
                    "-e", "POSTGRES_DB=rfc", "-e", "POSTGRES_PASSWORD_FILE=/auth/password",
                    "--mount", f"type=bind,source={root},target=/auth,readonly",
                    "--mount", f"type=bind,source={ROOT / 'migrations'},target=/migrations,readonly",
                    "--entrypoint", "/bin/sh", args.postgres_image, "-ec",
                    "cp /auth/postgres.key /auth/postgres.crt /runtime/ && chmod 0600 /runtime/postgres.key "
                    "&& chown 70:70 /runtime/postgres.key && exec /usr/local/bin/docker-entrypoint.sh postgres "
                    "-c ssl=on -c ssl_cert_file=/runtime/postgres.crt -c ssl_key_file=/runtime/postgres.key",
                    stdout=subprocess.DEVNULL)
            wait_for_postgres(docker, name)
            credentials = "".join(f"ALTER ROLE {role} PASSWORD '{password.read_text()}';\n" for role in ROLES)
            sql("\\i roles.sql\n\\i bootstrap.sql\n\\i migrate.sql\n" + credentials)
            port = command("port", name, "5432/tcp", capture_output=True).stdout.strip().split(":")[-1]
            env = {
                **os.environ, "RFC_DB_HOST": "127.0.0.1", "RFC_DB_PORT": port,
                "RFC_DB_CA_FILE": str(ca), "RFC_DB_PASSWORD_FILE": str(password),
            }

            def invoke(binary, *arguments, check=True, **kwargs):
                result = subprocess.run([args.binaries / binary, *arguments], env=env,
                                        text=True, capture_output=True, timeout=25, **kwargs)
                if check and result.returncode:
                    raise AssertionError(f"{binary} {arguments[0]} failed: {result.stderr}")
                return result

            for service, option in (("serve", "--check-storage-schema"),
                                    ("serve", "--check-private-storage-schema"),
                                    ("sync", "--check-storage-schema")):
                print(invoke(f"{APP}-{service}", option).stdout.strip())

            journal = root / "policy-journal"
            journal.mkdir(mode=0o700)
            env["RFC_POLICY_JOURNAL_DIR"] = str(journal)
            check_policy_journal(sql, invoke, journal)

            mirror = root / "mirror"
            mirror.mkdir(mode=0o755)
            mirror.chmod(0o755)
            env["RFC_MIRROR_ROOT"] = str(mirror)
            invoke(f"{APP}-sync", "--prepare-public-projection")
            sql("UPDATE rfc.private_publication_lanes SET enabled=true WHERE corpus='rfc';")
            invoke("rfc-phase1-fixture", "populate-private")
            assert sql("SELECT publication_sequence FROM rfc.active_generation;") == "0"
            assert sql("SELECT publication_sequence FROM rfc.private_publication_lanes WHERE corpus='rfc';") == "1"
            assert sql("SET SESSION AUTHORIZATION rfc_serve; "
                       "SELECT count(*) FROM rfc_public_read.generation_documents;") == "0"
            assert sql("SET SESSION AUTHORIZATION rfc_serve_private; "
                       "SELECT count(*) FROM rfc_private_read.generation_documents;") == "2"
            assert sql("SELECT count(*) FROM rfc.private_rfc_approvals WHERE classification IS NULL;") == "4"
            assert len(list((mirror / "serve/private/blobs/blake3").glob("*/*"))) == 2
            assert not list((mirror / "serve/public/blobs/blake3").glob("*/*"))
            print("Private RFC fixture sealed and published into its own projections")
            if args.serve_image:
                check_mounts(command, name, mirror, args.serve_image)
        finally:
            subprocess.run([*docker, "rm", "-f", name], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, timeout=30)


def wait_for_postgres(docker, name):
    for _ in range(60):
        if subprocess.run([*docker, "exec", name, "pg_isready", "-h", "127.0.0.1", "-d", "rfc"],
                          capture_output=True, timeout=4).returncode == 0:
            return
        time.sleep(0.5)
    raise RuntimeError("fixture PostgreSQL did not become ready")


def check_policy_journal(sql, invoke, journal):
    sync = f"{APP}-sync"
    invoke(sync, "policy", "init-ledger")
    invoke(sync, "policy", "restrict", "--rfc", "8174", "--deny", "excerpt", "--reason",
           "evidence_conflict", "--review-ref", "fixture-review", "--expect-epoch", "0")
    assert (journal / "pending.json").is_file()
    evidence = json.loads(invoke(sync, "policy", "restriction-evidence", "--epoch", "1").stdout)["evidence"]
    assert not (journal / "pending.json").exists()
    invoke(sync, "policy", "clarify-restriction", "--epoch", "1", "--evidence", evidence, "--domain", "license",
           "--reviewer", "fixture", "--review-ref", "fixture-review", "--expect-epoch", "1", "--expect-clarifications", "0")
    exported = invoke(sync, "draft", "export-ledger").stdout
    assert json.loads(exported)["serving_policy"]["clarifications"][0]["domain"] == "license"
    sql("DELETE FROM rfc.restriction_clarifications; DELETE FROM rfc.policy_restrictions; "
        "UPDATE rfc.policy_state SET rights_epoch=0;")
    stale = invoke(sync, "policy", "refresh-startup", check=False)
    assert stale.returncode != 0 and "trusted restriction journal" in stale.stderr
    invoke(sync, "draft", "replay-ledger", "1", input=exported)
    assert invoke(sync, "draft", "export-ledger").stdout == exported
    invoke(sync, "policy", "refresh-startup")
    print("Policy journal refused stale startup and verified exact replay")


def check_mounts(command, name, mirror, image):
    volume = name + "-mirror"
    command("volume", "create", "--opt", "type=none", "--opt", "o=bind",
            "--opt", f"device={mirror}", volume, stdout=subprocess.DEVNULL)
    try:
        for mode, count in (("public", "0"), ("private", "2")):
            command("run", "--rm", "--network", "none", "--read-only", "--cap-drop", "ALL",
                    "--security-opt", "no-new-privileges:true", "--user", "10001:10001",
                    "--mount", f"type=volume,source={volume},target=/mirror,volume-subpath=serve/{mode},readonly",
                    "--entrypoint", "/bin/sh", image, "-ec",
                    'test "$(cat /mirror/serving-mode)" = "$1" && test ! -e /mirror/serve && '
                    'test ! -e /mirror/staging && test "$(find /mirror/blobs -type f | wc -l)" = "$2" && '
                    '! touch /mirror/denied 2>/dev/null', "probe", mode, count)
        print("Disposable Serve containers saw only their own read-only projection")
    finally:
        command("volume", "rm", volume, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", default="rootless")
    parser.add_argument("--postgres-image", default=postgres_image())
    parser.add_argument("--binaries", type=Path, required=True)
    parser.add_argument("--serve-image")
    run(parser.parse_args())
