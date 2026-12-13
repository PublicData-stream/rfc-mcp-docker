#!/usr/bin/env python3
"""Exercise Private TLS and authenticators with an isolated MCP fixture."""

import argparse
import base64
from contextlib import contextmanager
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import select
import ssl
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request


def openssl(*args, data=None):
    return subprocess.run(
        ["openssl", *args], input=data, check=True, capture_output=True, timeout=20
    ).stdout


def private_file(path, value):
    path.write_text(value)
    path.chmod(0o600)
    return path


def encode(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def certificate(root, name, ca, ca_key, *, server, dns=None):
    key, csr, cert = (root / f"{name}.{suffix}" for suffix in ("key", "csr", "crt"))
    openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={name}",
            "-keyout", key, "-out", csr)
    common = ("basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
              "subjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid:always\n")
    san = f"DNS:{dns}" if dns else "IP:127.0.0.1"
    extensions = private_file(root / f"{name}.ext", common + (
        f"subjectAltName={san}\nextendedKeyUsage=serverAuth\n"
        if server else "extendedKeyUsage=clientAuth\n"))
    openssl("x509", "-req", "-in", csr, "-CA", ca, "-CAkey", ca_key,
            "-CAcreateserial", "-days", "1", "-extfile", extensions, "-out", cert)
    cert.chmod(0o644)
    return cert, key


def fixture_environment(root, method, *, proxy=None, **fields):
    if proxy is None:
        proxy = {"transport": "http", "trusted_peers": ["127.0.0.1"]}
    config = 'serving_mode = "private"\n[private_auth.proxy]\n'
    config += "".join(f"{key} = {json.dumps(value)}\n" for key, value in proxy.items())
    config += f'[private_auth.mechanism]\nmethod = "{method}"\n'
    config += "".join(f"{key} = {json.dumps(str(value))}\n" for key, value in fields.items())
    path = private_file(root / "serve.toml", config)
    return {**os.environ, "RFC_SERVE_CONFIG_FILE": str(path)}


def proxy_headers(cert=None):
    headers = {
        "X-Forwarded-Proto": "https",
        "X-RFC-MCP-Client-Cert-Verified": "none",
    }
    if cert is not None:
        der = openssl("x509", "-in", cert, "-outform", "DER")
        headers["X-RFC-MCP-Client-Cert-Verified"] = "verified"
        headers["Client-Cert"] = f":{base64.b64encode(der).decode()}:"
    return headers


@contextmanager
def fixture(binary, env, *, scheme="http"):
    with subprocess.Popen([binary, "--phase16-ingress-fixture"], env=env, text=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
        try:
            assert select.select([process.stdout], [], [], 12)[0], "fixture startup timed out"
            port_line = process.stdout.readline()
            if not port_line:
                raise AssertionError(f"Private ingress startup failed: {process.stderr.read(2048)}")
            port = int(port_line)
            yield f"{scheme}://127.0.0.1:{port}"
        finally:
            process.terminate()
            process.wait(timeout=10)


def request(endpoint, ca=None, *, token=None, client=None, path="/mcp", get=False, forwarded=None):
    context = ssl.create_default_context(cafile=ca)
    if client is not None:
        context.load_cert_chain(*client)
    headers = {
        "Content-Type": "application/json", "Accept": "application/json, text/event-stream",
        "MCP-Protocol-Version": "2026-07-28", "Mcp-Method": "tools/list",
    }
    headers.update(proxy_headers() if forwarded is None else forwarded)
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    metadata = {
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {},
    }
    body = None if get else json.dumps({
        "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {"_meta": metadata},
    }).encode()
    try:
        with urllib.request.urlopen(urllib.request.Request(endpoint + path, body, headers),
                                    context=context, timeout=5) as response:
            return response.status, response.headers, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, error.headers, None


def sign(key, claims, *, typ="at+jwt"):
    header = {"alg": "RS256", "kid": "fixture-key", "typ": typ}
    signed = ".".join(encode(json.dumps(part).encode()) for part in (header, claims))
    signature = openssl("dgst", "-sha256", "-sign", key, data=signed.encode())
    return signed + "." + encode(signature)


@contextmanager
def issuer_service(cert, key):
    modulus = openssl("rsa", "-in", key, "-noout", "-modulus").strip().split(b"=", 1)[1]
    modulus = encode(bytes.fromhex(modulus.decode()))

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            if self.path == "/.well-known/openid-configuration":
                value = {"issuer": issuer, "jwks_uri": issuer + "/jwks"}
            elif self.path == "/jwks":
                value = {"keys": [{"kid": "fixture-key", "kty": "RSA", "alg": "RS256",
                                   "use": "sig", "n": modulus, "e": "AQAB"}]}
            else:
                self.send_error(404)
                return
            payload = json.dumps(value).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        issuer = f"https://127.0.0.1:{server.server_port}"
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, key)
        server.socket = tls.wrap_socket(server.socket, server_side=True)
        worker = threading.Thread(target=server.serve_forever)
        worker.start()
        try:
            yield issuer
        finally:
            server.shutdown()
            worker.join(timeout=5)


def run(binary):
    with tempfile.TemporaryDirectory(prefix="rfc-phase16-auth-", dir="/tmp") as work:
        root = Path(work)
        ca, ca_key = root / "ca.crt", root / "ca.key"
        openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=fixture CA",
                "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign",
                "-addext", "subjectKeyIdentifier=hash", "-days", "1", "-keyout", ca_key, "-out", ca)
        ca.chmod(0o644)
        cert, key = certificate(root, "serve", ca, ca_key, server=True)
        client = certificate(root, "client", ca, ca_key, server=False)
        fingerprint = hashlib.sha256(openssl("x509", "-in", client[0], "-outform", "DER")).hexdigest()
        registry = private_file(root / "clients.json", json.dumps([fingerprint]))
        env = fixture_environment(root, "mtls", clients_file=registry)
        verified = proxy_headers(client[0])
        with fixture(binary, env) as endpoint:
            assert request(endpoint, forwarded={})[0] == 401
            assert request(endpoint)[0] == 401
            assert request(endpoint, forwarded=verified | {"X-Forwarded-Proto": "http"})[0] == 401
            assert request(endpoint, forwarded=verified | {"Client-Cert": ":AA==:"})[0] == 401
            assert request(endpoint, forwarded=verified | {"Client-Cert-Chain": ":AA==:"})[0] == 401
            assert request(endpoint, forwarded=verified | {"Client_Cert": ":AA==:"})[0] == 401
            assert request(endpoint, forwarded=verified, token="conflicting")[0] == 401
            assert request(endpoint, forwarded=verified)[0] == 200
            private_file(registry, "[]")
            assert request(endpoint, forwarded=verified)[0] == 401

        secret = bytes(range(32))
        now = int(time.time())
        creds = private_file(root / "bearer.json", json.dumps([{
            "verifier": hashlib.sha256(secret).hexdigest(),
            "not_before": now - 1, "expires_at": now + 120,
        }]))
        env = fixture_environment(root, "bearer", credentials_file=creds)
        with fixture(binary, env) as endpoint:
            assert request(endpoint, ca)[0] == 401
            assert request(endpoint, ca, token=encode(secret), path="/mcp?fixture=1")[0] == 401
            assert request(endpoint, ca, token=encode(secret))[0] == 200
            private_file(creds, "[]")
            assert request(endpoint, ca, token=encode(secret))[0] == 401

        proxy_client = certificate(root, "proxy", ca, ca_key, server=False)
        proxy_fingerprint = hashlib.sha256(openssl("x509", "-in", proxy_client[0], "-outform", "DER")).hexdigest()
        proxy_clients = private_file(root / "proxy-clients.json", json.dumps([proxy_fingerprint]))
        private_file(creds, json.dumps([{
            "verifier": hashlib.sha256(secret).hexdigest(), "not_before": now - 1, "expires_at": now + 120,
        }]))
        proxy = {"transport": "mtls", "certificate_file": str(cert), "private_key_file": str(key),
                 "proxy_ca_file": str(ca), "proxy_clients_file": str(proxy_clients)}
        env = fixture_environment(root, "bearer", proxy=proxy, credentials_file=creds)
        with fixture(binary, env, scheme="https") as endpoint:
            assert request(endpoint, ca, token=encode(secret), client=proxy_client)[0] == 200
            for identity in (None, client):
                try:
                    request(endpoint, ca, token=encode(secret), client=identity)
                except (OSError, urllib.error.URLError):
                    pass
                else:
                    raise AssertionError("unauthorized backend TLS peer reached HTTP")
            assert request(endpoint, ca, token=encode(secret), client=proxy_client, forwarded={})[0] == 401

        with issuer_service(cert, key) as issuer:
            subjects = private_file(root / "subjects.json", '{"subjects":["reader"]}')
            jwks = root / "jwks.json"
            resource = "https://private.fixture.invalid/mcp"
            env = fixture_environment(root, "oidc", issuer=issuer,
                                      resource=resource, jwks_url=issuer + "/jwks",
                                      provider_ca_file=ca, jwks_file=jwks, subjects_file=subjects)
            subprocess.run([binary, "--refresh-oidc-keys"], env=env, check=True, timeout=20,
                           stdout=subprocess.DEVNULL)
            with fixture(binary, env) as endpoint:
                status, headers, _ = request(endpoint, ca)
                assert status == 401 and "resource_metadata=" in headers["WWW-Authenticate"]
                status, _, metadata = request(
                    endpoint, ca, path="/.well-known/oauth-protected-resource/mcp", get=True)
                assert status == 200 and metadata["authorization_servers"] == [issuer]
                now = int(time.time())
                claims = {"iss": issuer, "aud": resource, "sub": "reader", "jti": "test",
                          "client_id": "fixture-client", "scope": "rfc-mcp:read",
                          "iat": now - 1, "exp": now + 120}
                token = sign(key, claims)
                assert request(endpoint, ca, token=token)[0] == 200
                assert request(endpoint, ca, token=sign(key, claims | {"aud": issuer}))[0] == 401
                assert request(endpoint, ca, token=sign(key, claims, typ="JWT"))[0] == 401
                private_file(subjects, '{"subjects":["reader"],"revoked_token_ids":["test"]}')
                assert request(endpoint, ca, token=token)[0] == 401
    print("Phase 16 Private ingress fixture passed mTLS, bearer, and OIDC authentication")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serve", type=Path, required=True)
    run(parser.parse_args().serve.resolve())
