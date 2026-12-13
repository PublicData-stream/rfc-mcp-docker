#!/usr/bin/env python3
"""Qualify the Phase 16 Compose overlays with disposable synthetic sources."""

import argparse
import base64
from contextlib import contextmanager
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile
import time
from types import SimpleNamespace

from oxibelt_ingress import DEFAULT_IMAGE, NAME, fingerprint, make_ca, request
from private_ingress import certificate, encode, openssl, private_file, sign

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("phase16_phase7", ROOT / "scripts/phase7/integration.py")
phase7 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(phase7)
phase2 = phase7.phase5.phase2
PRIVATE_SERVE = f"{phase7.SERVE}-private"
PUBLIC_NAME = "rfc.example.invalid"
REVISION = "draft-test-phase16-compose-00"
DRAFT = b"draft-test-phase16-compose-00\r\n\r\nSynthetic Draft original.\r\n\x0c\r\n"
WAIT_SECONDS = 220


def copy_from(docker, image, member, destination):
    identity = phase7.phase0.capture([*docker, "create", "--network", "none", image])
    try:
        phase7.phase0.run([*docker, "cp", f"{identity}:{member}", str(destination)])
    finally:
        phase7.phase0.run([*docker, "rm", identity], stdout=subprocess.DEVNULL)


def make_seed(directory, docker, prefix):
    directory.mkdir()
    (directory / "certs").mkdir()
    (directory / "postgres").mkdir()
    (directory / "mirror").mkdir()
    phase7.phase0.make_ca(directory / "certs", "ca")
    phase7.phase0.make_leaf(directory / "certs", "postgres", directory / "postgres")
    seed = SimpleNamespace(directory=directory, docker=docker, key=secrets.token_bytes(48),
                           passwords={role: secrets.token_urlsafe(32)
                                      for role in ("postgres", "rfc_serve", "rfc_sync", "rfc_serve_private")},
                           env={"PHASE1_IMAGE_PREFIX": prefix}, source=directory / "source")
    seed.originals = phase2.prepare(seed)
    for name in ("draft-https", "draft-rsync"):
        (seed.source / name).mkdir()
        (seed.source / name / f"{REVISION}.txt").write_bytes(DRAFT)
        (seed.source / name / f"{REVISION}.xml").write_text(f'<rfc docName="{REVISION}"><front/></rfc>\n')
    uri = "/api/v1/doc/document/1/"
    (seed.source / "draft-tracker.json").write_text(json.dumps({
        "document": [{"id": 1, "name": REVISION[:-3], "rev": "00", "resource_uri": uri}],
        "docevent": [{"id": 1, "doc": uri, "rev": "00", "type": "new_revision", "time": "2026-01-01T00:00:00Z"}],
        "state": [], "relateddocument": [],
    }))
    (seed.source / "draft-mode").write_text("normal")
    with (seed.source / "rsyncd.conf").open("a") as config:
        config.write("\n[id-archive]\npath = /fixture-source/draft-rsync\n")
    return seed


class Deployment(phase7.Deployment):
    def __init__(self, work, seed, prefix, spool, audit, backup, mode, proxy_image):
        work.mkdir()
        self.mode = mode
        self.files = [
            ROOT / ("compose.yml" if mode == "dual" else "deploy/compose.private-only.yml"),
            ROOT / "deploy/compose.private.yml",
        ]
        if mode == "dual":
            self.files.append(ROOT / "deploy/compose.dual-edge.yml")
        super().__init__(work, seed, prefix, spool, audit, backup)
        self.originals = seed.originals
        self.edge_ca, ca_key = make_ca(work, "edge-ca")
        self.client = certificate(work, "approved-client", self.edge_ca, ca_key, server=False)
        self.unapproved = certificate(work, "unapproved-client", self.edge_ca, ca_key, server=False)
        foreign_ca, foreign_key = make_ca(work, "foreign-ca")
        self.untrusted = certificate(work, "untrusted-client", foreign_ca, foreign_key, server=False)
        self.private_peer = f"{self.net}.83"
        self.private_backend = f"{self.net}.82"
        self.private_auth = self.keys / "application"
        self.private_auth.mkdir()
        self.policy_journal = self.keys / "journal"
        self.policy_journal.mkdir()
        self.config = work / "private-serve.toml"
        self.proxy_config = work / "private-edge.toml"
        self.registry = self.private_auth / "clients.json"
        self.keys_for_private(seed)
        self.env.update({
            "RFC_PRIVATE_INGRESS_SUBNET": f"{self.net}.80/28",
            "RFC_PRIVATE_INGRESS_SERVE_IP": self.private_backend,
            "RFC_PRIVATE_INGRESS_PROXY_IP": self.private_peer,
            "RFC_PRIVATE_DB_SUBNET": f"{self.net}.96/28",
            "RFC_PRIVATE_NOTIFY_SUBNET": f"{self.net}.112/28",
            "RFC_PRIVATE_NOTIFY_SERVE_IP": f"{self.net}.114",
            "RFC_PRIVATE_MCP_HOSTS": NAME,
            "RFC_PRIVATE_MCP_ORIGINS": f"https://{NAME}",
            "RFC_PRIVATE_EDGE_IP": "127.0.0.1",
            "RFC_PRIVATE_EDGE_PORT": "0",
            "RFC_PUBLIC_EDGE_IP": "127.0.0.1",
            "RFC_PUBLIC_EDGE_PORT": "0",
            "RFC_MCP_HOSTS": PUBLIC_NAME,
            "RFC_MCP_ORIGINS": f"https://{PUBLIC_NAME}",
            "RFC_PRIVATE_SERVE_CONFIG_HOST_FILE": str(self.config),
            "RFC_PRIVATE_AUTH_HOST_DIR": str(self.private_auth),
            "RFC_POLICY_JOURNAL_HOST_DIR": str(self.policy_journal),
            "RFC_SYNC_PRIVATE_SERVE_KEY_ID": "private-notification-v1",
            "RFC_OXIBELT_IMAGE": proxy_image,
            "RFC_PRIVATE_OXIBELT_CONFIG_HOST_FILE": str(self.proxy_config),
            "RFC_PRIVATE_OXIBELT_CERT_DIR": str(self.edge_keys("private-edge", NAME, ca_key)),
        })
        self.private_fingerprint = fingerprint(self.keys / "private-edge/fullchain.pem")
        if mode == "dual":
            public_config = work / "public-edge.toml"
            public_config.write_text((ROOT / "deploy/oxibelt.dual.toml.example").read_text()
                                     .replace("172.30.70.2", f"{self.net}.2"))
            public_config.chmod(0o444)
            self.env.update(RFC_OXIBELT_CONFIG_HOST_FILE=str(public_config),
                            RFC_OXIBELT_CERT_DIR=str(self.edge_keys("public-edge", PUBLIC_NAME, ca_key)))
        hba = Path(self.env["RFC_PG_HBA"])
        hba.write_text((ROOT / f"deploy/pg_hba.{mode}.conf.example").read_text()
                       .replace("172.30.70.", self.net + ".").replace("172.30.71.16/28", f"{self.net}.96/28"))
        mode_config = "dual" if mode == "dual" else "private"
        replacement(self.ingestion, (ROOT / f"deploy/ingestion.{mode_config}.toml.example").read_text()
                    .replace('review_ref = ""', 'review_ref = "synthetic fixture review"')
                    .replace('budget_ref = ""', 'budget_ref = "synthetic fixture budget"')
                    .replace("projected_storage_bytes = 68719476736", "projected_storage_bytes = 1048576"))
        self.configure_auth("mtls")
        self.configure_upstream(seed)

    def keys_for_private(self, seed):
        notify = secrets.token_bytes(48)
        for label, uid, payload in (
            ("BOOTSTRAP_PRIVATE_SERVE_DB_PASSWORD", 70, seed.passwords["rfc_serve_private"].encode()),
            ("PRIVATE_SERVE_DB_PASSWORD", 10001, seed.passwords["rfc_serve_private"].encode()),
            ("PRIVATE_SERVE_CURSOR_KEY", 10001, secrets.token_bytes(48)),
            ("PRIVATE_SERVE_NOTIFY_KEY", 10001, notify),
            ("PRIVATE_SYNC_NOTIFY_KEY", 10002, notify),
        ):
            path = self.keys / f"{uid}-{label}"
            path.write_bytes(payload)
            path.chmod(0o400)
            self.env["RFC_" + label] = str(path)
        self.key_ownership('for key in /keys/[0-9]*-PRIVATE* /keys/70-BOOTSTRAP_PRIVATE*; do '
                           'test -f "$key" || continue; file=${key##*/}; uid=${file%%-*}; chown "$uid:$uid" "$key"; done; '
                           'chown 10002:10002 /keys/journal; chmod 0700 /keys/journal; chmod 0755 /keys/application')

    def edge_keys(self, directory, hostname, ca_key):
        dest = self.keys / directory
        dest.mkdir()
        cert, key = certificate(self.work, hostname, self.edge_ca, ca_key, server=True, dns=hostname)
        shutil.copyfile(cert, dest / "fullchain.pem")
        shutil.copyfile(key, dest / "privkey.pem")
        shutil.copyfile(self.edge_ca, dest / "client-ca.pem")
        self.key_ownership(f"chmod 0400 /keys/{directory}/privkey.pem; chown 10001:10001 /keys/{directory}/privkey.pem")
        return dest

    def command(self, *args, extra=None):
        compose = [*self.docker, "compose", "--project-directory", str(ROOT), "-p", self.name]
        for path in self.files + ([extra] if extra else []):
            compose.extend(("-f", str(path)))
        return [*compose, *phase7.phase0.compose_args(*args)]

    def use_preloaded_postgres(self, image):
        pinned = next(line.split("@", 1)[1] for line in (ROOT / "compose.yml").read_text().splitlines()
                      if "image: docker.io/library/postgres:" in line)
        actual = phase7.phase0.capture([*self.docker, "image", "inspect", "--format", "{{.Id}}", image])
        assert actual == pinned, "preloaded PostgreSQL differs from the pinned image"
        overlay = self.work / "preloaded-postgres.json"
        overlay.write_text(json.dumps({"services": {"postgres": {"image": image}}}))
        self.files.append(overlay)

    def configure_upstream(self, seed):
        driver = self.work / "fixture-sync"
        copy_from(self.docker, f"{self.prefix}-control-fixture", "/rfc-phase6-sync", driver)
        driver.chmod(0o555)
        overlay = self.work / "offline-upstream.json"
        overlay.write_text(json.dumps({
            "services": {
                phase7.SYNC: {
                    "environment": {"RFC_DISCOVERY_FIXTURES": "1"},
                    "volumes": [f"{self.ca}:/phase2/ca.crt:ro", f"{driver}:/usr/local/bin/rfc-mcp-docker-sync:ro"],
                },
                "fixtures": {
                    "image": f"{self.prefix}-fixtures",
                    "entrypoint": ["python3", "-B", "/endpoint.py"],
                    "read_only": True, "cap_drop": ["ALL"], "pids_limit": 64,
                    "tmpfs": ["/tmp:size=16m,mode=1777,noexec,nosuid,nodev"],
                    "networks": ["sync_egress"],
                    "volumes": [f"{seed.source}:/fixture-source:ro", f"{ROOT}/scripts/phase2/endpoint.py:/endpoint.py:ro"],
                },
            },
            "networks": {"sync_egress": {"internal": True}},
        }))
        self.files.append(overlay)

    def configure_auth(self, method):
        serve = (ROOT / f"deploy/serve.private-{method}.toml.example").read_text()
        replacement(self.config, serve.replace("172.30.71.3", self.private_peer))
        proxy = "private" if method == "mtls" else "private-token"
        source = (ROOT / f"deploy/oxibelt.{proxy}.toml.example").read_text()
        replacement(self.proxy_config, source.replace("172.30.71.2", self.private_backend))
        if method == "mtls":
            self.write_registry(self.registry, [fingerprint(self.client[0])])
        elif method == "bearer":
            secret = secrets.token_bytes(32)
            now = int(time.time())
            self.write_registry(self.private_auth / "credentials.json", [{
                "verifier": hashlib.sha256(secret).hexdigest(),
                "not_before": now - 1, "expires_at": now + 900,
            }])
            return encode(secret)
        else:
            key = self.work / "issuer.key"
            openssl("genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-out", key)
            modulus = openssl("rsa", "-in", key, "-noout", "-modulus").strip().split(b"=", 1)[1]
            now = int(time.time())
            issuer = "https://id.example.invalid"
            self.write_registry(self.private_auth / "jwks.json", {
                "issuer": issuer, "fetched_at": now, "expires_at": now + 900,
                "keys": [{"kid": "fixture-key", "kty": "RSA", "alg": "RS256", "use": "sig",
                          "n": encode(bytes.fromhex(modulus.decode())), "e": "AQAB"}],
            })
            self.write_registry(self.private_auth / "subjects.json", {"subjects": ["reader"]})
            return sign(key, {"iss": issuer, "aud": f"https://{NAME}/mcp", "sub": "reader", "jti": "compose-oidc",
                              "client_id": "fixture-client", "scope": "rfc-mcp:read", "iat": now, "exp": now + 900})

    def write_registry(self, path, value):
        temporary = private_file(path.with_suffix(".new"), json.dumps(value))
        temporary.replace(path)
        self.key_ownership(f"chown 10001:10001 /keys/application/{path.name}")

    def start_data(self, *, publication_timeout=WAIT_SECONDS):
        self.run("--profile", "tools", "run", "--rm", "--no-deps", "volume-admin", timeout=45)
        self.run("up", "-d", "--wait", "postgres", timeout=180)
        self.run("run", "--rm", "--no-deps", "sync-rights-preflight", "policy", "init-ledger", timeout=45)
        self.run("up", "-d", "--wait", "--wait-timeout", "90", timeout=120)
        self.wait_published(timeout=publication_timeout)

    def wait_published(self, *, timeout=WAIT_SECONDS):
        wait(lambda: self.sql("-c", "SELECT count(*) FROM rfc.private_publication_lanes "
                             "WHERE publication_sequence > 0") == "2", "Private RFC and Draft publication", timeout)
        if self.mode == "dual":
            wait(lambda: int(self.sql("-c", "SELECT publication_sequence FROM rfc.active_generation")) > 0,
                 "Public RFC publication", timeout)

    def edge_port(self, service):
        return int(self.capture("port", service, "8443").rsplit(":", 1)[1])

    def switch_auth(self, method):
        token = self.configure_auth(method)
        self.run("up", "-d", "--no-deps", "--force-recreate", "--wait", PRIVATE_SERVE, "oxibelt-private", timeout=90)
        return self.edge_port("oxibelt-private"), token

    def deny_direct_backend(self, token):
        probe = """
import http.client
import os
import sys

backend = http.client.HTTPConnection(sys.argv[1], 8780, timeout=5)
try:
    backend.request('POST', '/mcp', headers={
        'Host': sys.argv[2], 'Authorization': 'Bearer ' + os.environ['FIXTURE_TOKEN'],
        'X-Forwarded-Proto': 'https', 'X-RFC-MCP-Client-Cert-Verified': 'none',
    })
    backend.getresponse()
except (ConnectionError, TimeoutError, http.client.RemoteDisconnected):
    pass
else:
    raise AssertionError('Private backend accepted HTTP from an untrusted peer')
"""
        phase7.phase0.run([
            *self.docker, "run", "--rm", "--read-only", "--cap-drop", "ALL",
            "--security-opt", "no-new-privileges:true", "--network", f"{self.name}_private_ingress",
            "--env", "FIXTURE_TOKEN", "--entrypoint", "python3", f"{self.prefix}-fixtures",
            "-B", "-c", probe, self.private_backend, NAME,
        ], env={**os.environ, "FIXTURE_TOKEN": token})

    def deny_bad_proxy_context(self, token):
        proxy = self.capture("ps", "-q", "oxibelt-private")
        probe = """
import http.client
import os
import sys

for context in (
    [("X-Forwarded-Proto", "https")],
    [("X-Forwarded-Proto", "https"), ("X-RFC-MCP-Client-Cert-Verified", "verified")],
    [("X-Forwarded-Proto", "https"), ("X-Forwarded-Proto", "http"),
     ("X-RFC-MCP-Client-Cert-Verified", "none")],
):
    backend = http.client.HTTPConnection(sys.argv[1], 8780, timeout=5)
    try:
        backend.putrequest("POST", "/mcp", skip_host=True)
        backend.putheader("Host", sys.argv[2])
        backend.putheader("Authorization", "Bearer " + os.environ["FIXTURE_TOKEN"])
        for name, value in context:
            backend.putheader(name, value)
        backend.endheaders()
        response = backend.getresponse()
        assert response.status == 401, response.status
    finally:
        backend.close()
"""
        phase7.phase0.run([
            *self.docker, "run", "--rm", "--read-only", "--cap-drop", "ALL",
            "--security-opt", "no-new-privileges:true", "--network", f"container:{proxy}",
            "--env", "FIXTURE_TOKEN", "--entrypoint", "python3", f"{self.prefix}-fixtures",
            "-B", "-c", probe, self.private_backend, NAME,
        ], env={**os.environ, "FIXTURE_TOKEN": token})

    def close(self):
        try:
            services = [phase7.SYNC]
            if ROOT / "deploy/compose.private.yml" in self.files:
                services.append(PRIVATE_SERVE)
            if self.mode == "dual":
                services.append(phase7.SERVE)
            self.run("stop", *services, timeout=40)
            self.run("--profile", "tools", "run", "--rm", "--no-deps", "volume-admin",
                     "find /mirror -mindepth 1 -maxdepth 1 -exec rm -rf {} +; "
                     "chown 0:0 /mirror; chmod 0755 /mirror", timeout=45)
        finally:
            try:
                super().close()
            finally:
                paths = "/keys/application /keys/journal /keys/private-edge"
                if self.mode == "dual":
                    paths += " /keys/public-edge"
                self.key_ownership('owner=$(stat -c "%u:%g" /keys); chown -R "$owner" ' + paths)


def replacement(path, content):
    new = path.with_suffix(".new")
    new.write_text(content)
    new.chmod(0o444)
    new.replace(path)


def wait(check, label, timeout=WAIT_SECONDS):
    stop = time.monotonic() + timeout
    while time.monotonic() < stop:
        if check():
            return
        time.sleep(1)
    raise AssertionError(f"timed out waiting for {label}")


@contextmanager
def deployed(work, docker, prefix, mode, proxy_image):
    seed = make_seed(work / "seed", docker, prefix)
    with (phase2.capped_stage(seed, mebibytes=5120, inodes=65536, label="spool") as spool,
          phase2.capped_stage(seed, mebibytes=1024, inodes=4096, label="audit") as audit,
          phase2.capped_stage(seed, mebibytes=256, inodes=4096, label="backup", owner=70) as backup):
        stack = Deployment(work / (work.name + "-runtime"), seed, prefix, spool, audit, backup, mode, proxy_image)
        try:
            yield stack
        except Exception:
            subprocess.run(stack.command("logs", "--no-color", "--tail", "35"), env=stack.env, check=False, timeout=35)
            raise
        finally:
            stack.close()


def tool(stack, service, name, arguments, **credentials):
    status, peer, body = request(stack.edge_port(service), stack.edge_ca, method="tools/call",
                                 params={"name": name, "arguments": arguments}, **credentials)
    assert status == 200, (status, body[:512])
    return peer, json.loads(body)["result"]


def assert_original(result, expected):
    assert not result.get("isError"), result
    assert base64.b64encode(expected).decode() in json.dumps(result), result


def qualify(stack):
    stack.start_data()
    assert stack.sql("-c", "SELECT max(version) FROM rfc.schema_migrations") == "23"
    private_port = stack.edge_port("oxibelt-private")
    assert request(private_port, stack.edge_ca, client=stack.unapproved)[0] == 401
    for identity in (None, stack.untrusted):
        try:
            request(private_port, stack.edge_ca, client=identity)
        except OSError:
            continue
        raise AssertionError("Private edge accepted a TLS connection without a trusted client certificate")
    peer, result = tool(stack, "oxibelt-private", "get", {"id": 100, "format": "base64"}, client=stack.client)
    assert peer == stack.private_fingerprint
    assert_original(result, stack.originals[100])
    _, draft = tool(stack, "oxibelt-private", "draft_get", {"id": REVISION, "format": "base64"}, client=stack.client)
    assert_original(draft, DRAFT)
    for lane, table in (("rfc", "private_rfc_outbox"), ("internet_draft", "private_draft_outbox")):
        wait(lambda: int(stack.sql("-c", f"SELECT count(*) FROM rfc.{table} WHERE delivered_at IS NOT NULL")) > 0,
             f"{lane} Private publication acknowledgment")
    assert stack.sql("-c", "SET ROLE rfc_serve_private; SELECT count(*) FROM rfc_private_read.draft_artifacts") == "1"
    if stack.mode == "dual":
        public_port = stack.edge_port("oxibelt")
        status, _, body = request(public_port, stack.edge_ca, hostname=PUBLIC_NAME, host=PUBLIC_NAME)
        assert status == 200, (status, body[:512])
        assert request(public_port, stack.edge_ca, hostname=PUBLIC_NAME, host=NAME)[0] == 404
        assert request(private_port, stack.edge_ca, client=stack.client, host=PUBLIC_NAME)[0] == 404
        assert stack.sql("-c", "SET ROLE rfc_serve; SELECT count(*) FROM rfc_public_read.draft_public_revisions") == "0"
        public = {"hostname": PUBLIC_NAME, "host": PUBLIC_NAME}
        private = {"client": stack.client}
        _, public_page = tool(stack, "oxibelt", "list", {"limit": 1}, **public)
        _, private_page = tool(stack, "oxibelt-private", "list", {"limit": 1}, **private)
        for service, foreign, authentication in (
            ("oxibelt", private_page, public), ("oxibelt-private", public_page, private),
        ):
            cursor = foreign["structuredContent"]["next_cursor"]
            assert cursor
            _, denied = tool(stack, service, "list", {"limit": 1, "cursor": cursor}, **authentication)
            assert denied.get("isError"), denied
    else:
        assert stack.sql("-c", "SELECT publication_sequence FROM rfc.active_generation") == "0"
    stack.write_registry(stack.registry, [])
    assert request(private_port, stack.edge_ca, client=stack.client)[0] == 401

    private_port, token = stack.switch_auth("bearer")
    headers = [("Client-Cert", ":AA==:"), ("X-RFC-MCP-Client-Cert-Verified", "verified"),
               ("X-Forwarded-Proto", "http")]
    assert request(private_port, stack.edge_ca, headers=headers)[0] == 401
    assert request(private_port, stack.edge_ca, token=token, headers=headers)[0] == 200
    stack.deny_direct_backend(token)
    stack.deny_bad_proxy_context(token)
    stack.write_registry(stack.private_auth / "credentials.json", [])
    assert request(private_port, stack.edge_ca, token=token)[0] == 401

    private_port, token = stack.switch_auth("oidc")
    assert request(private_port, stack.edge_ca)[0] == 401
    status, _, metadata = request(private_port, stack.edge_ca, method=None, path="/.well-known/oauth-protected-resource/mcp")
    assert status == 200 and json.loads(metadata)["resource"] == f"https://{NAME}/mcp"
    assert request(private_port, stack.edge_ca, token=token)[0] == 200
    stack.write_registry(stack.private_auth / "subjects.json", {"subjects": ["reader"], "revoked_token_ids": ["compose-oidc"]})
    assert request(private_port, stack.edge_ca, token=token)[0] == 401
    print(f"Phase 16 {stack.mode} Compose publication, authenticated MCP reads, and revocation passed", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", default="rootless")
    parser.add_argument("--image-prefix", required=True)
    parser.add_argument("--proxy-image", default=DEFAULT_IMAGE)
    parser.add_argument("--preloaded-postgres", help="local tag for the exact pinned image in an offline engine")
    parser.add_argument("--mode", choices=("private", "dual"), required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rfc-phase16-compose-", dir="/tmp") as work:
        with deployed(Path(work), ["docker", "--context", args.context], args.image_prefix, args.mode,
                      args.proxy_image) as stack:
            if args.preloaded_postgres:
                stack.use_preloaded_postgres(args.preloaded_postgres)
            qualify(stack)


if __name__ == "__main__":
    main()
