#!/usr/bin/env python3
"""Exercise the OxiBelt stream route against the native Private mTLS fixture."""

import argparse
import hashlib
import http.client
import json
from pathlib import Path
import socket
import ssl
import subprocess
import tempfile
import time
from urllib.parse import urlsplit

from private_ingress import certificate, fixture, fixture_environment, openssl, private_file

ROOT = Path(__file__).resolve().parents[2]
NAME = "rfc-private.example.invalid"


def available_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def request(port, ca, hostname, client=None):
    context = ssl.create_default_context(cafile=ca)
    if client:
        context.load_cert_chain(*client)
    with socket.create_connection(("127.0.0.1", port), timeout=4) as stream:
        with context.wrap_socket(stream, server_hostname=hostname) as tls:
            fingerprint = hashlib.sha256(tls.getpeercert(binary_form=True)).digest()
            body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {"_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientCapabilities": {},
            }}}).encode()
            head = (f"POST /mcp HTTP/1.1\r\nHost: {NAME}\r\n"
                    "Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\n"
                    "MCP-Protocol-Version: 2026-07-28\r\nMcp-Method: tools/list\r\nConnection: close\r\n"
                    f"Content-Length: {len(body)}\r\n\r\n")
            tls.sendall(head.encode() + body)
            response = http.client.HTTPResponse(tls)
            response.begin()
            return response.status, fingerprint, response.read()


def run(serve, image):
    def docker(*args, **options):
        return subprocess.run(["docker", *args], check=True, timeout=45, **options)

    with tempfile.TemporaryDirectory(prefix="rfc-phase16-proxy-", dir="/tmp") as work:
        root = Path(work)
        ca, ca_key = root / "ca.crt", root / "ca.key"
        openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=fixture CA",
                "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign",
                "-addext", "subjectKeyIdentifier=hash", "-days", "1",
                "-keyout", ca_key, "-out", ca)
        ca.chmod(0o644)
        client = certificate(root, "client", ca, ca_key, server=False)
        server_key = root / "server.key"
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={NAME}",
                "-keyout", server_key, "-out", root / "server.csr")
        server_ext = private_file(root / "server.ext",
                                  f"subjectAltName=DNS:{NAME}\nextendedKeyUsage=serverAuth\n"
                                  "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
                                  "subjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid:always\n")
        server_cert = root / "server.crt"
        openssl("x509", "-req", "-in", root / "server.csr", "-CA", ca, "-CAkey", ca_key,
                "-CAcreateserial", "-days", "1", "-extfile", server_ext, "-out", server_cert)
        server_cert.chmod(0o644)
        server_key.chmod(0o600)
        server_fingerprint = hashlib.sha256(openssl("x509", "-in", server_cert, "-outform", "DER")).digest()
        client_fingerprint = hashlib.sha256(openssl("x509", "-in", client[0], "-outform", "DER")).hexdigest()
        registry = private_file(root / "clients.json", json.dumps([client_fingerprint]))
        env = fixture_environment(root, server_cert, server_key, "mtls", client_ca_file=ca, clients_file=registry)
        env["RFC_MCP_HOSTS"] = NAME
        certs = root / "cert"
        certs.mkdir()
        openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=fixture edge",
                "-days", "1", "-keyout", certs / "privkey.pem", "-out", certs / "fullchain.pem")
        # The fixtures stay beneath a private host directory. Docker binds the
        # certificate subdirectory and the proxy sees only this disposable pair.
        certs.chmod(0o755)
        for path in certs.iterdir():
            path.chmod(0o444)
        with fixture(serve, env) as backend:
            proxy_port, loopback_port = available_port(), available_port()
            while loopback_port == proxy_port:
                loopback_port = available_port()
            source = (ROOT / "deploy/oxibelt.private.toml.example").read_text()
            config = root / "proxy.toml"
            config.write_text(source.replace("127.0.0.1:8443", f"127.0.0.1:{loopback_port}")
                              .replace("0.0.0.0:9443", f"127.0.0.1:{proxy_port}")
                              .replace("172.30.71.2:8780", urlsplit(backend).netloc))
            config.chmod(0o444)
            arguments = (
                "--network", "host", "--read-only", "--cap-drop", "ALL",
                "--security-opt", "no-new-privileges:true", "--tmpfs", "/tmp:mode=1777,nosuid,nodev,noexec",
                "--mount", f"type=bind,source={certs},target=/etc/oxibelt/cert,readonly",
            )
            dual = root / "dual.toml"
            dual.write_bytes((ROOT / "deploy/oxibelt.dual.toml.example").read_bytes())
            dual.chmod(0o444)
            for example in (config, dual):
                mount = f"type=bind,source={example},target=/etc/oxibelt/config/oxibelt.toml,readonly"
                docker("run", "--rm", *arguments, "--mount", mount, image, "--check")
            mount = f"type=bind,source={config},target=/etc/oxibelt/config/oxibelt.toml,readonly"
            name = docker("run", "-d", *arguments, "--mount", mount, image, text=True, capture_output=True).stdout.strip()
            try:
                deadline = time.monotonic() + 12
                while True:
                    try:
                        status, fingerprint, body = request(proxy_port, ca, NAME, client)
                        break
                    except ConnectionRefusedError:
                        if time.monotonic() >= deadline:
                            raise
                        time.sleep(0.1)
                assert fingerprint == server_fingerprint, "the peer certificate differs from Private Serve's certificate"
                assert status == 200, (status, body[:512])
                assert json.loads(body)["result"]["tools"]
                for hostname, supplied in ((NAME, None), ("other.example.invalid", client)):
                    try:
                        request(proxy_port, ca, hostname, supplied)
                    except (ssl.SSLError, ConnectionError):
                        pass
                    else:
                        raise AssertionError("Private proxy accepted traffic without the correct SNI and mTLS credential")
                private_file(registry, "[]")
                assert request(proxy_port, ca, NAME, client)[0] == 401
            except Exception:
                docker("logs", "--tail", "20", name)
                raise
            finally:
                docker("rm", "-f", name, stdout=subprocess.DEVNULL)
    print("OxiBelt preserved the Private TLS identity, client certificate and revocation checks")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serve", type=Path, required=True)
    parser.add_argument("--proxy-image", required=True)
    options = parser.parse_args()
    run(options.serve.resolve(), options.proxy_image)
