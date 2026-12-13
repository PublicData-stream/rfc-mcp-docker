#!/usr/bin/env python3
"""Verify native runtime roles, the policy journal, and Private RFC publication."""

import argparse
import base64
from contextlib import contextmanager
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import urllib.request
import uuid

from private_ingress import certificate, encode, fixture_environment, openssl, private_file

ROOT = Path(__file__).resolve().parents[2]
APP = "rfc-mcp-docker"
ROLES = ("rfc_serve", "rfc_serve_private", "rfc_sync")


def postgres_image():
    return next(line.split("image: ", 1)[1] for line in (ROOT / "compose.yml").read_text().splitlines()
                if "image: docker.io/library/postgres:" in line)


def run(args):
    docker = ["docker"] + (["--context", args.context] if args.context else [])
    name = f"rfc-phase16-runtime-{uuid.uuid4().hex[:12]}"
    host_port = None
    if args.host_network:
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            host_port = listener.getsockname()[1]
    postgres_port = host_port or 5432
    network = ("--network", "host") if host_port else ("-p", "127.0.0.1::5432")
    server = ("cp /auth/postgres.key /auth/postgres.crt /runtime/ && chmod 0600 /runtime/postgres.key "
              "&& chown 70:70 /runtime/postgres.key && exec /usr/local/bin/docker-entrypoint.sh postgres "
              "-c ssl=on -c ssl_cert_file=/runtime/postgres.crt -c ssl_key_file=/runtime/postgres.key")
    if host_port:
        server += f" -c listen_addresses=127.0.0.1 -c port={host_port}"

    def command(*arguments, **kwargs):
        return subprocess.run([*docker, *arguments], check=True, text=True, timeout=45, **kwargs)

    def sql(statement):
        return command("exec", "-i", "-w", "/migrations", name,
                       "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "rfc",
                       "-p", str(postgres_port),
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
        reader_passwords = {role: private_file(root / role, uuid.uuid4().hex) for role in ROLES}
        try:
            command("run", "-d", "--name", name, *network,
                    "--tmpfs", "/runtime:mode=1777", "-e", "PGDATA=/runtime/pgdata",
                    "-e", "POSTGRES_DB=rfc", "-e", "POSTGRES_PASSWORD_FILE=/auth/password",
                    "-e", "POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256 --auth-local=trust",
                    "--mount", f"type=bind,source={root},target=/auth,readonly",
                    "--mount", f"type=bind,source={ROOT / 'migrations'},target=/migrations,readonly",
                    "--entrypoint", "/bin/sh", args.postgres_image, "-ec", server, stdout=subprocess.DEVNULL)
            wait_for_postgres(docker, name, postgres_port)
            credentials = "".join(f"ALTER ROLE {role} PASSWORD '{path.read_text()}';\n"
                                  for role, path in reader_passwords.items())
            sql("\\i roles.sql\n\\i bootstrap.sql\n\\i migrate.sql\n" + credentials)
            port = host_port or command(
                "port", name, "5432/tcp", capture_output=True).stdout.strip().split(":")[-1]
            env = {
                **os.environ, "RFC_DB_HOST": "127.0.0.1", "RFC_DB_PORT": str(port),
                "RFC_DB_CA_FILE": str(ca),
            }

            def invoke(binary, *arguments, role="rfc_sync", check=True, timeout=25, sandbox=(), crash=None, **kwargs):
                settings = {**env, "RFC_DB_PASSWORD_FILE": str(reader_passwords[role])}
                if crash:
                    settings["RFC_PHASE3_CRASH"] = crash
                result = subprocess.run([*sandbox, args.binaries.resolve() / binary, *arguments], env=settings,
                                        text=True, capture_output=True, timeout=timeout, **kwargs)
                if check and result.returncode:
                    raise AssertionError(f"{binary} {arguments[0]} failed: {result.stderr}")
                return result

            for service, option, role in (("serve", "--check-storage-schema", "rfc_serve"),
                                          ("serve", "--check-private-storage-schema", "rfc_serve_private"),
                                          ("sync", "--check-storage-schema", "rfc_sync")):
                print(invoke(f"{APP}-{service}", option, role=role).stdout.strip())
            assert invoke(f"{APP}-serve", "--check-private-storage-schema", role="rfc_serve",
                          check=False).returncode != 0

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
            if args.private_draft:
                def candidate():
                    return private_serve(args.serve_candidate, args.static_ripgrep, root, ca, ca_key, {
                        **env, "RFC_DB_PASSWORD_FILE": str(reader_passwords["rfc_serve_private"]),
                    })

                check_private_archive(args.binaries.resolve(), root, sql, invoke, ca, ca_key, candidate)
            if args.official_draft_review_ref:
                env["RFC_DRAFT_INSPECTION_REVIEW_REF"] = args.official_draft_review_ref
                check_bounded_drafts(args.binaries.resolve(), root, sql, invoke)
            if args.official_rfc:
                sandbox = draft_sandbox(args.binaries.resolve(), root, "official-rfc-spool")
                audit = root / "audit"
                audit.mkdir(mode=0o700)
                sandbox.extend(("--bind", audit, "/rfc-rsync-audit"))
                report = invoke(f"{APP}-sync", "--phase2-reconcile", "--sample", sandbox=sandbox, timeout=250)
                print(report.stdout.strip())
                sample = json.loads(report.stdout)
                assert sample["state"] == "ready" and sample["scope"] == "sample"
                assert sample["audit"]["matched"] == 3 and sample["audit"]["unresolved"] == 0
                assert sample["metrics"]["minimum_start_spacing_us"] >= 1_000_000
                assert sql("SELECT count(*) FROM rfc.generation_documents d JOIN rfc.generations g "
                           "ON g.id=d.generation_id WHERE g.serving_mode='public' AND g.state='ready'") == "3"
        except Exception:
            subprocess.run([*docker, "logs", "--tail", "20", name], check=False, timeout=15)
            raise
        finally:
            subprocess.run([*docker, "rm", "-f", name], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, timeout=30)


def wait_for_postgres(docker, name, port):
    for _ in range(60):
        if subprocess.run([*docker, "exec", name, "pg_isready", "-h", "127.0.0.1", "-p", str(port), "-d", "rfc"],
                          capture_output=True, timeout=4).returncode == 0:
            return
        time.sleep(0.5)
    raise RuntimeError("fixture PostgreSQL did not become ready")


def draft_sandbox(binaries, root, name):
    spool = root / name
    spool.mkdir(mode=0o700)
    # Match Sync's container path while keeping fixture state and captures under /tmp.
    return [
        "bwrap", "--die-with-parent", "--ro-bind", "/usr", "/usr", "--ro-bind", "/etc", "/etc",
        "--symlink", "usr/bin", "/bin", "--symlink", "usr/lib", "/lib", "--symlink", "usr/lib64", "/lib64",
        "--ro-bind-try", "/run/systemd/resolve", "/run/systemd/resolve", "--proc", "/proc", "--dev", "/dev",
        "--bind", root, root, "--ro-bind", binaries, binaries, "--bind", spool, "/rfc-https-spool",
        "--chdir", root,
    ]


def check_bounded_drafts(binaries, root, sql, invoke):
    sandbox = draft_sandbox(binaries, root, "official-spool")
    counts = "SELECT count(*) FROM rfc.blobs; SELECT count(*) FROM rfc.draft_artifact_versions;"
    before = sql(counts)
    driver = "rfc-phase10-fixture"
    invoke(driver, "qualify-official-drafts", sandbox=sandbox, timeout=450)
    report = json.loads(invoke(driver, "acquisition", "status", "--json", sandbox=sandbox).stdout)["window"]
    result = report["result"]
    print(json.dumps(result, sort_keys=True))
    assert result["inventory"] == "stable", "official inventory gate incomplete"
    assert len(result["coverage"]) == 2
    assert all(row["txt"] == row["xml"] == "verified" for row in result["coverage"])
    assert not result["incomplete"], "official XML or Datatracker gate incomplete"
    assert sql(counts) == before, "the bounded inspection retained official originals"


def check_private_archive(binaries, root, sql, invoke, ca, ca_key, candidate):
    source = root / "upstream"
    source.mkdir()
    revision = "draft-test-private-archive-00"
    original = b"\r\n " + revision.encode() + b"\r\nPhase sixteen synthetic original\r\n\x0c\n"
    for directory in (source / "draft-https", source / "draft-rsync"):
        directory.mkdir()
        (directory / f"{revision}.txt").write_bytes(original)
        (directory / f"{revision}.xml").write_text(f'<rfc docName="{revision}"><front/></rfc>\n')
    uri = "/api/v1/doc/document/1/"
    (source / "draft-tracker.json").write_text(json.dumps({
        "document": [{"id": 1, "name": revision[:-3], "rev": "00", "resource_uri": uri}],
        "docevent": [{"id": 1, "doc": uri, "rev": "00", "type": "new_revision", "time": "2026-01-01T00:00:00Z"}],
        "state": [], "relateddocument": [],
    }))
    (source / "draft-mode").write_text("normal")
    rsync = source / "rsyncd.conf"
    rsync.write_text(f"pid file = {source}/rsync.pid\nlock file = {source}/rsync.lock\n"
                     "use chroot = false\nread only = true\n"
                     f"[id-archive]\npath = {source}/draft-rsync\n")
    openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=fixtures",
            "-keyout", source / "https.key", "-out", source / "https.csr")
    extensions = private_file(source / "https.ext", "subjectAltName=DNS:fixtures\nextendedKeyUsage=serverAuth\n"
                              "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
                              "subjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid:always\n")
    openssl("x509", "-req", "-in", source / "https.csr", "-CA", ca, "-CAkey", ca_key,
            "-CAcreateserial", "-days", "1", "-extfile", extensions, "-out", source / "https.crt")
    hosts = root / "hosts"
    hosts.write_text("127.0.0.1 localhost fixtures\n::1 localhost\n")
    sandbox = draft_sandbox(binaries, root, "private-fixture-spool")
    sandbox.extend(("--ro-bind", hosts, "/etc/hosts", "--ro-bind", ca, "/phase2/ca.crt"))
    spec = importlib.util.spec_from_file_location("phase2_endpoint", ROOT / "scripts/phase2/endpoint.py")
    endpoint = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(endpoint)
    endpoint.ROOT = source
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(source / "https.crt", source / "https.key")
    sql("UPDATE rfc.private_publication_lanes SET enabled=true WHERE corpus='internet_draft';")
    sequence = "SELECT publication_sequence FROM rfc.private_publication_lanes WHERE corpus='internet_draft'"
    with endpoint.ThreadingHTTPServer(("127.0.0.1", 8443), endpoint.Https) as server:
        server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with subprocess.Popen(["/usr/bin/rsync", "--daemon", "--no-detach", "--address=127.0.0.1",
                                   "--port=8873", f"--config={rsync}"]) as peer:
                try:
                    driver = "rfc-phase10-fixture"
                    step = "acquire-private-draft-archive"
                    for _ in range(8):
                        assert peer.poll() is None, "fixture rsync exited early"
                        attempt = invoke(driver, step, sandbox=sandbox, timeout=70, check=False,
                                         crash="after_private_draft_publication_commit")
                        assert attempt.returncode in (0, 86), (attempt.stdout, attempt.stderr)
                        if attempt.returncode == 86:
                            break
                    assert sql(sequence) == "1", sql("SELECT item,outcome FROM rfc.draft_archive_work")
                    assert attempt.returncode == 86, "expected the worker to exit after committing"
                    invoke(driver, step, sandbox=sandbox, timeout=70)
                    assert sql(sequence) == "1", "retry advanced the already committed publication"
                finally:
                    peer.terminate()
        finally:
            server.shutdown()
            thread.join(timeout=5)
    assert sql("SELECT publication_sequence FROM rfc.draft_active_generation") == "0"
    assert sql("SET ROLE rfc_serve_private; SELECT count(*) FROM rfc_private_read.draft_artifacts") == "1"
    assert sql("SET ROLE rfc_serve; SELECT count(*) FROM rfc_public_read.draft_public_revisions") == "0"
    assert sql("SELECT count(*) FROM rfc.private_draft_outbox") == "1"
    projected = root / "mirror/serve/private/blobs/blake3"
    assert original in [path.read_bytes() for path in projected.glob("*/*")]
    with candidate() as rpc:
        if rpc:
            tools = {tool["name"] for tool in rpc("tools/list")["tools"]}
            assert {"get", "draft_get"} <= tools, tools
            draft = rpc("tools/call", name="draft_get", arguments={"id": revision, "format": "base64"})
            assert not draft.get("isError"), draft
            assert base64.b64encode(original).decode() in json.dumps(draft), draft
            rfc = rpc("tools/call", name="get", arguments={"id": 2119, "format": "base64"})
            assert not rfc.get("isError"), rfc
            raw = b"Synthetic private fixture\r\n\r\nOriginal bytes MUST remain intact.\r\n"
            assert base64.b64encode(raw).decode() in json.dumps(rfc), rfc
        invoke(f"{APP}-sync", "policy", "restrict", "--draft", revision, "--deny", "metadata",
               "--reason", "legal_takedown", "--review-ref", "synthetic fixture takedown", "--expect-epoch", "1")
        if rpc:
            denied = rpc("tools/call", name="draft_get", arguments={"id": revision, "format": "base64"})
            assert denied.get("isError"), denied
            print("Authenticated MCP returned byte-exact RFC and Draft originals and rejected the live takedown")
    assert sql("SET ROLE rfc_serve_private; SELECT count(*) FROM rfc_private_read.draft_artifacts") == "0"
    print("Private Draft acquisition published the original bytes and then enforced the takedown")


@contextmanager
def private_serve(candidate, ripgrep, root, ca, ca_key, settings):
    if candidate is None:
        yield None
        return
    cert, key = certificate(root, "mcp", ca, ca_key, server=True)
    secret = os.urandom(32)
    token = encode(secret)
    now = int(time.time())
    credentials = private_file(root / "credentials.json", json.dumps([{
        "verifier": hashlib.sha256(secret).hexdigest(), "not_before": now - 1, "expires_at": now + 120,
    }]))
    environment = fixture_environment(root, cert, key, "bearer", credentials_file=credentials)
    config = Path(environment["RFC_SERVE_CONFIG_FILE"])
    with config.open("a") as file:
        file.write("\n[draft]\nexpose = true\n")
    cursor = root / "cursor.bin"
    cursor.write_bytes(os.urandom(48))
    cursor.chmod(0o600)
    worker_dir = root / "worker-bin"
    worker_dir.mkdir()
    shutil.copyfile(ripgrep, worker_dir / "rg").chmod(0o555)
    with socket.socket() as ingress, socket.socket() as admin:
        ingress.bind(("127.0.0.1", 0))
        admin.bind(("127.0.0.1", 0))
        authority = f"127.0.0.1:{ingress.getsockname()[1]}"
        admin_authority = f"127.0.0.1:{admin.getsockname()[1]}"
    environment.update(settings)
    environment.update(RFC_MCP_BIND=authority, RFC_MCP_ADMIN_BIND=admin_authority, RFC_MCP_HOSTS=authority,
                       RFC_MCP_CURSOR_KEY_FILE=str(cursor), RFC_MIRROR_LAYOUT="projection",
                       RFC_MIRROR_ROOT="/mirror")
    command = [
        "bwrap", "--die-with-parent", "--ro-bind", "/usr", "/usr", "--ro-bind", "/etc", "/etc",
        "--symlink", "usr/bin", "/bin", "--symlink", "usr/lib", "/lib", "--symlink", "usr/lib64", "/lib64",
        "--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp", "--chdir", "/tmp",
        "--ro-bind", worker_dir, "/usr/local/bin",
        "--ro-bind", candidate.resolve(), "/serve-candidate", "--ro-bind", root / "mirror/serve/private", "/mirror",
    ]
    for path in (cert, key, credentials, config, cursor, ca, Path(settings["RFC_DB_PASSWORD_FILE"])):
        command.extend(("--ro-bind", path, path))
    context = ssl.create_default_context(cafile=ca)

    def rpc(method, **params):
        meta = {"io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientCapabilities": {}}
        headers = {
            "Content-Type": "application/json", "Accept": "application/json, text/event-stream",
            "MCP-Protocol-Version": "2026-07-28", "Mcp-Method": method, "Authorization": f"Bearer {token}",
        }
        if "name" in params:
            headers["Mcp-Name"] = params["name"]
        request = urllib.request.Request(f"https://{authority}/mcp", json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": method, "params": {"_meta": meta, **params},
        }).encode(), headers)
        with urllib.request.urlopen(request, context=context, timeout=5) as response:
            result = json.load(response)
            assert "result" in result, result
            return result["result"]

    logs = root / "serve.log"
    with logs.open("w") as stderr, subprocess.Popen([*command, "/serve-candidate"],
                                                    env=environment, stderr=stderr) as serve:
        try:
            deadline = time.monotonic() + 20
            while True:
                try:
                    with urllib.request.urlopen(f"http://{admin_authority}/ready", timeout=3):
                        break
                except OSError:
                    assert serve.poll() is None and time.monotonic() < deadline, logs.read_text()[-4096:]
                    time.sleep(0.15)
            yield rpc
        finally:
            serve.terminate()
            serve.wait(timeout=10)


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
    parser.add_argument("--context", help="Docker context, or use the active Docker endpoint")
    parser.add_argument("--host-network", action="store_true", help="bind PostgreSQL to a disposable loopback port")
    parser.add_argument("--postgres-image", default=postgres_image())
    parser.add_argument("--binaries", type=Path, required=True)
    parser.add_argument("--serve-image")
    parser.add_argument("--private-draft", action="store_true", help="exercise a local Private archive and takedown")
    parser.add_argument("--serve-candidate", type=Path, help="exercise Private MCP with a disposable activation candidate")
    parser.add_argument("--static-ripgrep", type=Path, help="static ripgrep executable for the candidate's confined worker")
    parser.add_argument("--official-draft-review-ref", help="approve a bounded comparison of two official Drafts")
    parser.add_argument("--official-rfc", action="store_true", help="reconcile the three official RFC sample IDs")
    args = parser.parse_args()
    if args.serve_candidate and (not args.private_draft or not args.static_ripgrep):
        parser.error("--serve-candidate requires --private-draft and --static-ripgrep")
    run(args)
