#!/usr/bin/env python3
"""Exercise the pinned OxiBelt HTTP routes against the Private Serve fixture."""

import argparse
from contextlib import contextmanager
import hashlib
import http.client
import json
import os
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import tempfile
import time
from urllib.parse import urlsplit

from private_ingress import certificate, encode, fixture, fixture_environment, issuer_service, openssl, private_file, sign

ROOT = Path(__file__).resolve().parents[2]
NAME = "rfc-private.example.invalid"
DEFAULT_IMAGE = "ghcr.io/oxibelt/oxibelt-dataplane-strict@sha256:fcdbb89f35bf64b960ed3b11c3f218535d26577bee4ddc625a082e3138bb2d6d"


def available_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def request(port, ca, *, hostname=NAME, host=NAME, client=None, token=None, path="/mcp",
            method="tools/list", params=None, headers=()):
    context = ssl.create_default_context(cafile=ca)
    if client:
        context.load_cert_chain(*client)
    with socket.create_connection(("127.0.0.1", port), timeout=8) as stream:
        with context.wrap_socket(stream, server_hostname=hostname) as tls:
            fingerprint = hashlib.sha256(tls.getpeercert(binary_form=True)).hexdigest()
            fields = [("Host", host), ("Connection", "close")]
            if token is not None:
                fields.append(("Authorization", f"Bearer {token}"))
            if method is None:
                verb, body = "GET", b""
            else:
                verb = "POST"
                data = {"_meta": {"io.modelcontextprotocol/protocolVersion": "2026-07-28",
                                  "io.modelcontextprotocol/clientCapabilities": {}}, **(params or {})}
                body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": data}).encode()
                fields.extend((("Content-Type", "application/json"), ("Accept", "application/json, text/event-stream"),
                               ("MCP-Protocol-Version", "2026-07-28"), ("Mcp-Method", method),
                               ("Content-Length", str(len(body)))))
                if "name" in data:
                    fields.append(("Mcp-Name", data["name"]))
            fields = "".join(f"{key}: {value}\r\n" for key, value in [*fields, *headers])
            tls.sendall(f"{verb} {path} HTTP/1.1\r\n{fields}\r\n".encode() + body)
            response = http.client.HTTPResponse(tls)
            response.begin()
            return response.status, fingerprint, response.read()


def fingerprint(path):
    return hashlib.sha256(openssl("x509", "-in", path, "-outform", "DER")).hexdigest()


def make_ca(root, label):
    ca, key = root / f"{label}.crt", root / f"{label}.key"
    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={label}",
            "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign",
            "-addext", "subjectKeyIdentifier=hash", "-days", "1", "-keyout", key, "-out", ca)
    ca.chmod(0o644)
    return ca, key


def render_proxy(root, backend, port, *, mode):
    basename = "oxibelt.private.toml.example" if mode == "mtls" else "oxibelt.private-token.toml.example"
    source = (ROOT / "deploy" / basename).read_text()
    config = root / f"proxy-{mode}.toml"
    config.write_text(source.replace("0.0.0.0:8443", f"127.0.0.1:{port}")
                      .replace("172.30.71.2:8780", urlsplit(backend).netloc))
    config.chmod(0o444)
    return config


@contextmanager
def proxy(docker, image, config, certs):
    args = ["--network", "host", "--read-only", "--cap-drop", "ALL",
            "--security-opt", "no-new-privileges:true", "--tmpfs", "/tmp:mode=1777,nosuid,nodev,noexec",
            "--user", f"{os.getuid()}:{os.getgid()}",
            "--mount", f"type=bind,source={certs},target=/etc/oxibelt/cert,readonly",
            "--mount", f"type=bind,source={config},target=/etc/oxibelt/config/oxibelt.toml,readonly"]
    docker("run", "--rm", *args, image, "--check")
    identity = docker("run", "-d", *args, image, text=True, capture_output=True).stdout.strip()
    try:
        yield
    except Exception:
        docker("logs", "--tail", "20", identity)
        raise
    finally:
        docker("rm", "-f", identity, stdout=subprocess.DEVNULL)


def wait_request(port, ca, **kwargs):
    deadline = time.monotonic() + 12
    while True:
        try:
            return request(port, ca, **kwargs)
        except ConnectionRefusedError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.1)


def assert_tools(result, expected_fingerprint):
    status, public_leaf, body = result
    assert public_leaf == expected_fingerprint
    assert status == 200, (status, body[:512])
    assert json.loads(body)["result"]["tools"]


def run(serve, image, context):
    def docker(*args, **options):
        return subprocess.run(["docker", "--context", context, *args], check=True, timeout=45, **options)

    with tempfile.TemporaryDirectory(prefix="rfc-phase16-proxy-", dir="/tmp") as work:
        root = Path(work)
        ca, ca_key = make_ca(root, "edge-ca")
        stranger_ca, stranger_key = make_ca(root, "stranger-ca")
        client = certificate(root, "approved-client", ca, ca_key, server=False)
        other_client = certificate(root, "other-client", ca, ca_key, server=False)
        untrusted = certificate(root, "invalid-client", stranger_ca, stranger_key, server=False)
        edge = certificate(root, NAME, ca, ca_key, server=True, dns=NAME)
        edge_fingerprint = fingerprint(edge[0])
        certs = root / "edge"
        certs.mkdir()
        shutil.copy(edge[0], certs / "fullchain.pem")
        shutil.copy(edge[1], certs / "privkey.pem")
        (certs / "privkey.pem").chmod(0o400)
        shutil.copy(ca, certs / "client-ca.pem")
        registry = private_file(root / "clients.json", json.dumps([fingerprint(client[0])]))
        env = fixture_environment(root, "mtls", clients_file=registry)
        env["RFC_MCP_HOSTS"] = NAME
        port = available_port()
        with fixture(serve, env) as backend:
            with proxy(docker, image, render_proxy(root, backend, port, mode="mtls"), certs):
                assert_tools(wait_request(port, ca, client=client), edge_fingerprint)
                assert request(port, ca, client=other_client)[0] == 401
                assert request(port, ca, client=client, host="other.example.invalid")[0] == 404
                for identity in (None, untrusted):
                    try:
                        request(port, ca, client=identity)
                    except (ssl.SSLError, ConnectionError):
                        continue
                    raise AssertionError("Private edge accepted a connection without a trusted client certificate")
                private_file(registry, "[]")
                assert request(port, ca, client=client)[0] == 401

        secret = os.urandom(32)
        now = int(time.time())
        credentials = private_file(root / "credentials.json", json.dumps([{
            "verifier": hashlib.sha256(secret).hexdigest(), "not_before": now - 1, "expires_at": now + 120,
        }]))
        fields = [("Client-Cert", ":AA==:"), ("Client_Cert", ":AA==:"), ("Client-Cert-Chain", ":AA==:"),
                  ("X-RFC-MCP-Client-Cert-Verified", "verified"), ("X-Forwarded-Proto", "http")]
        env = fixture_environment(root, "bearer", credentials_file=credentials)
        env["RFC_MCP_HOSTS"] = NAME
        with fixture(serve, env) as backend:
            with proxy(docker, image, render_proxy(root, backend, port, mode="bearer"), certs):
                assert wait_request(port, ca, headers=fields)[0] == 401
                assert_tools(request(port, ca, token=encode(secret), headers=fields), edge_fingerprint)
                private_file(credentials, "[]")
                assert request(port, ca, token=encode(secret))[0] == 401

        issuer_cert, issuer_key = certificate(root, "issuer", ca, ca_key, server=True)
        with issuer_service(issuer_cert, issuer_key) as issuer:
            subjects = private_file(root / "subjects.json", '{"subjects":["reader"]}')
            resource = f"https://{NAME}/mcp"
            env = fixture_environment(root, "oidc", issuer=issuer, resource=resource,
                                      jwks_url=issuer + "/jwks", provider_ca_file=ca,
                                      jwks_file=root / "jwks.json", subjects_file=subjects)
            env["RFC_MCP_HOSTS"] = NAME
            subprocess.run([serve, "--refresh-oidc-keys"], env=env, check=True, timeout=20)
            with fixture(serve, env) as backend:
                with proxy(docker, image, render_proxy(root, backend, port, mode="oidc"), certs):
                    status, _, body = wait_request(port, ca, method=None, path="/.well-known/oauth-protected-resource/mcp")
                    assert status == 200 and json.loads(body)["resource"] == resource
                    now = int(time.time())
                    token = sign(issuer_key, {"iss": issuer, "aud": resource, "sub": "reader", "jti": "oidc-test",
                                              "client_id": "fixture-client", "scope": "rfc-mcp:read",
                                              "iat": now - 1, "exp": now + 120})
                    assert_tools(request(port, ca, token=token), edge_fingerprint)
                    private_file(subjects, '{"subjects":["reader"],"revoked_token_ids":["oidc-test"]}')
                    assert request(port, ca, token=token)[0] == 401
    print("OxiBelt terminated Private HTTPS and forwarded verified context for mTLS, bearer, and OIDC")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serve", type=Path, required=True)
    parser.add_argument("--proxy-image", default=DEFAULT_IMAGE)
    parser.add_argument("--context", default="default")
    options = parser.parse_args()
    run(options.serve.resolve(), options.proxy_image, options.context)
