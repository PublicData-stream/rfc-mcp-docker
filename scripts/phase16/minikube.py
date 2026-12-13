#!/usr/bin/env python3
"""Run the Schema 23 Private edge and corpus workflow on a disposable Minikube profile."""

import argparse
import base64
from contextlib import contextmanager
import hashlib
import importlib.util
from ipaddress import ip_network
import json
import os
from pathlib import Path
import re
import select
import shutil
import subprocess
import sys
import tempfile
import time

from compose_integration import (DRAFT, NAME, PUBLIC_NAME, REVISION, ROOT, assert_original,
                                 copy_from, make_seed, wait)
from oxibelt_ingress import DEFAULT_IMAGE, fingerprint, make_ca, request
from private_ingress import certificate, encode, private_file

SPEC = importlib.util.spec_from_file_location("phase16_kube_probe", ROOT / "scripts/https-discovery/minikube.py")
common = importlib.util.module_from_spec(SPEC)
sys.path.insert(0, str(Path(SPEC.origin).parent))
try:
    SPEC.loader.exec_module(common)
finally:
    sys.path.pop(0)
POSTGRES = next(line.split("image: ", 1)[1] for line in (ROOT / "compose.yml").read_text().splitlines()
                if "image: docker.io/library/postgres:" in line)
SYNC_COMMAND = "/usr/local/bin/rfc-mcp-docker-sync"
DATABASE_TOOLS = {"init-policy", "rights-preflight", "project-public", "project-private", "policy-operator"}


class Deployment(common.Probe):
    def __init__(self, profile, context, prefix, work, mode):
        super().__init__(profile, context, prefix, work, "/tmp", "/tmp")
        self.mode = mode
        self.node_disk = f"/var/lib/{self.namespace}"
        self.pg_image = f"{self.namespace}-postgres"
        self.edge_image = f"{self.namespace}-edge"

    def apply(self, kind, name, spec):
        if kind != "Pod":
            return super().apply(kind, name, spec)
        spec["automountServiceAccountToken"] = False
        self.apply_resource({"apiVersion": "v1", "kind": "Pod",
                             "metadata": {"name": name, "labels": {
                                 "app": name, "app.kubernetes.io/name": "rfc-mcp",
                                 "app.kubernetes.io/component": "storage-preflight" if name in DATABASE_TOOLS else name}},
                             "spec": spec})

    def node_command(self, *args):
        return self.execute([*self.docker, "exec", "--user", "0", self.node, *args])

    def configmap(self, name, **data):
        self.apply_resource({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name}, "data": data})

    def secret(self, name, **files):
        self.apply_resource({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": name},
                             "data": {key: base64.b64encode(Path(path).read_bytes()).decode()
                                      for key, path in files.items()}})

    def provision_node(self):
        self.apply_resource({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": self.namespace}})
        self.apply_resource({
            "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
            "metadata": {"name": "fixture-egress"},
            "spec": {"podSelector": {"matchExpressions": [{"key": "app.kubernetes.io/component",
                     "operator": "NotIn", "values": ["private-edge", "private-serve"]}]},
                     "policyTypes": ["Egress"], "egress": [{"to": [{"podSelector": {}}]},
                         {"to": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}},
                                  "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}}}],
                          "ports": [{"protocol": "UDP", "port": 53}, {"protocol": "TCP", "port": 53}]}]},
        })
        self.node_command("sh", "-ec", 'mkdir -m 0755 "$1" "$2"; mount --bind "$1" "$2"; '
                          'test "$(stat -f -c %t "$2")" = ef53', "sh", self.node_disk, self.node_work)
        for source, image in ((POSTGRES, self.pg_image), (DEFAULT_IMAGE, self.edge_image)):
            self.execute([*self.docker, "tag", source, image])
        try:
            self.load([self.pg_image, self.edge_image] +
                      [f"{self.prefix}-{role}" for role in ("serve", "sync", "feed", "maintenance", "fixtures")])
        finally:
            self.execute([*self.docker, "image", "rm", self.pg_image, self.edge_image])

    def upload(self, directory):
        tar = self.work / "node-input.tar"
        self.execute(["tar", "-cf", str(tar), "-C", str(directory), "."])
        with tar.open("rb") as stream:
            subprocess.run([*self.docker, "exec", "--user", "0", "-i", self.node,
                            "tar", "-xf", "-", "-C", self.node_work], stdin=stream, check=True, timeout=80)
        tar.unlink()

    def inputs(self):
        seed = make_seed(self.work / "seed", self.docker, self.prefix)
        self.rfc_originals = seed.originals
        source = self.work / "node-input"
        source.mkdir()
        shutil.copytree(seed.source, source / "source")
        shutil.copytree(seed.directory / "postgres", source / "db")
        pools = json.loads(self.kubectl("get", "ippools.crd.projectcalico.org", "-o", "json"))
        cidrs = [ip_network(item["spec"]["cidr"]) for item in pools["items"] if not item["spec"].get("disabled")]
        assert cidrs and all(network.is_private for network in cidrs), cidrs
        roles = ["rfc_sync", "rfc_serve_private"]
        if self.mode == "dual":
            roles.append("rfc_serve")
        (source / "db/pg_hba.conf").write_text(
            "local all postgres peer\nlocal all all reject\n" +
            "".join(f"hostssl rfc {role} {network} scram-sha-256\n" for network in cidrs for role in roles)
        )

        shutil.copytree(ROOT / "migrations", source / "migrations")
        shutil.copyfile(ROOT / "scripts/phase2/endpoint.py", source / "endpoint.py")
        shutil.copyfile(seed.directory / "certs/ca.crt", source / "db-ca.crt")
        copy_from(self.docker, f"{self.prefix}-control-fixture", "/rfc-phase6-sync", source / "fixture-sync")
        (source / "fixture-sync").chmod(0o555)
        for path in ("pgdata", "pgsocket", "backups", "mirror", "spool", "audit", "journal", "bootstrap"):
            (source / path).mkdir(mode=0o700)
        for role, password in seed.passwords.items():
            private_file(source / role, password)
            private_file(source / "bootstrap" / role, password)
        for filename in ("feed-key", "public-notify", "private-notify", "public-cursor", "private-cursor"):
            path = source / filename
            path.write_bytes(os.urandom(48))
            path.chmod(0o400)
        cfg = (ROOT / f"deploy/ingestion.{self.mode}.toml.example").read_text()
        (source / "ingestion.toml").write_text(cfg.replace('review_ref = ""', 'review_ref = "synthetic fixture"')
                                              .replace('budget_ref = ""', 'budget_ref = "synthetic fixture"')
                                              .replace("projected_storage_bytes = 68719476736",
                                                       "projected_storage_bytes = 1048576"))
        self.upload(source)
        self.node_command("sh", "-ec", """
            cd "$1"
            chown -R 70:70 db postgres pgdata pgsocket backups bootstrap
            chown -R 10002:10002 mirror spool audit journal rfc_sync feed-key private-notify public-notify
            chmod 0755 mirror
            chmod 0400 db/postgres.key
            chown 10001:10001 rfc_serve public-cursor private-cursor
            cp public-notify public-receiver
            cp feed-key feed-sender
            chown 10001:10001 public-receiver
            chown 10003:10003 feed-sender
        """, "sh", self.node_work)
        self.source = source

    def maintenance(self, name, *args, data="pgdata", mirror="mirror"):
        self.pod(name, f"{self.prefix}-maintenance", 70, ["python3", "-B", "/usr/local/libexec/rfc-maintain.py", *args],
                 env={"RFC_STORAGE_SCHEMA_TARGET": "23", "RFC_PROVISION_PRIVATE_SERVE": "1",
                      "RFC_PRIVATE_ONLY": "1" if self.mode == "private" else "0"},
                 mounts=(self.host("data", "/var/lib/postgresql", data, False),
                         self.host("backups", "/backups", "backups", False),
                         self.host("mirror", "/mirror", mirror), self.host("secrets", "/run/secrets", "bootstrap")),
                 scratch="128Mi")
        return self.done(name)

    def database_start(self, data="pgdata", *, provision=True):
        if provision:
            self.maintenance("db-maintenance", data=data)
        self.kubectl("apply", "-f", str(ROOT / "deploy/kubernetes/database-network-policy.yaml"))
        self.service("postgres", [5432])
        self.pod("postgres", self.pg_image, 70,
                 ["/usr/local/bin/docker-entrypoint.sh", "postgres", "-c", "ssl=on",
                  "-c", "ssl_cert_file=/db/postgres.crt", "-c", "ssl_key_file=/db/postgres.key",
                  "-c", "hba_file=/db/pg_hba.conf"],
                 env={"POSTGRES_USER": "postgres", "POSTGRES_DB": "rfc", "PGDATA": "/data/19/docker",
                      "POSTGRES_PASSWORD_FILE": "/run/keys/postgres",
                      "POSTGRES_INITDB_ARGS": "--encoding=UTF8 --locale=C --locale-provider=icu "
                                              "--icu-locale=und --auth-host=scram-sha-256 --auth-local=peer"},
                 mounts=(self.host("data", "/data", data, False), self.host("socket", "/run/postgresql", "pgsocket", False),
                         self.host("db", "/db", "db"), self.host("password", "/run/keys/postgres", "postgres"),
                         self.host("migrations", "/migrations", "migrations")), readiness=5432)
        self.ready("pod/postgres")

    def ready(self, resource):
        self.kubectl("wait", "--for=condition=Ready", resource, "--timeout=85s", timeout=100)

    def done(self, name):
        deadline = time.monotonic() + 150
        while time.monotonic() < deadline:
            state = self.kubectl("get", "pod", name, "-o", "jsonpath={.status.phase}").strip()
            if state == "Succeeded":
                return self.kubectl("logs", name).strip()
            if state == "Failed":
                raise AssertionError(f"Minikube job {name} failed: {self.kubectl('logs', name)[-3000:]}")
            time.sleep(1)
        raise AssertionError(f"Minikube job {name} did not finish: {self.kubectl('describe', 'pod', name)}")

    def sync_operation(self, name, *args):
        self.pod(name, f"{self.prefix}-sync", 10002, [SYNC_COMMAND, *args],
                 env=self.writer_env(), mounts=self.writer_mounts(), scratch="512Mi")
        return self.done(name)

    def writer_env(self):
        return {"RFC_DB_HOST": "postgres", "RFC_DB_CA_FILE": "/db-ca.crt",
                "RFC_DB_PASSWORD_FILE": "/writer-password", "RFC_POLICY_JOURNAL_DIR": "/policy-journal",
                "RFC_SYNC_CONFIG_FILE": "/ingestion.toml"}

    def writer_mounts(self):
        return (self.host("ca", "/db-ca.crt", "db-ca.crt"), self.host("writer", "/writer-password", "rfc_sync"),
                self.host("mirror", "/mirror", "mirror", False),
                self.host("policy-journal", "/policy-journal", "journal", False),
                self.host("config", "/ingestion.toml", "ingestion.toml"),
                self.host("spool", "/rfc-https-spool", "spool", False),
                self.host("audit", "/rfc-rsync-audit", "audit", False))

    def projections(self, *, initialize):
        if initialize:
            self.sync_operation("init-policy", "policy", "init-ledger")
        self.sync_operation("rights-preflight", "policy", "refresh-startup")
        if self.mode == "dual":
            self.sync_operation("project-public", "--prepare-public-projection")
        self.sync_operation("project-private", "--prepare-private-projection")
        name = self.namespace + "-mirror"
        self.apply_resource({
            "apiVersion": "v1", "kind": "PersistentVolume", "metadata": {"name": name},
            "spec": {"capacity": {"storage": "1Gi"}, "accessModes": ["ReadOnlyMany"], "storageClassName": "",
                     "persistentVolumeReclaimPolicy": "Retain",
                     "hostPath": {"path": f"{self.node_work}/mirror", "type": "Directory"}},
        })
        self.apply_resource({
            "apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": {"name": "rfc-mirror"},
            "spec": {"accessModes": ["ReadOnlyMany"], "storageClassName": "",
                     "volumeName": name, "resources": {"requests": {"storage": "1Gi"}}},
        })

    def edge_inputs(self):
        self.edge_ca, edge_ca_key = make_ca(self.work, "edge-ca")
        backend_ca, backend_ca_key = make_ca(self.work, "backend-server-ca")
        proxy_ca, proxy_ca_key = make_ca(self.work, "backend-proxy-ca")
        edge = certificate(self.work, NAME, self.edge_ca, edge_ca_key, server=True, dns=NAME)
        backend = certificate(self.work, "rfc-private-serve", backend_ca, backend_ca_key,
                              server=True, dns="rfc-private-serve")
        proxy = certificate(self.work, "rfc-private-edge", proxy_ca, proxy_ca_key, server=False)
        self.client = certificate(self.work, "client", self.edge_ca, edge_ca_key, server=False)
        self.other = certificate(self.work, "other", self.edge_ca, edge_ca_key, server=False)
        self.proxy_fingerprint = fingerprint(proxy[0])
        self.edge_fingerprint = fingerprint(edge[0])
        self.serve_files = {"db-ca.crt": self.source / "db-ca.crt",
                            "database-password": self.source / "rfc_serve_private",
                            "cursor-key": self.source / "private-cursor",
                            "notification-key": self.source / "private-notify",
                            "backend.crt": backend[0], "backend.key": backend[1], "proxy-ca.crt": proxy_ca,
                            "proxy-clients.json": private_file(self.work / "proxies.json",
                                                               json.dumps([self.proxy_fingerprint]))}
        self.edge_files = {"fullchain.pem": edge[0], "privkey.pem": edge[1], "client-ca.pem": self.edge_ca,
                           "backend-ca.pem": backend_ca, "proxy-client.pem": proxy[0], "proxy-client.key": proxy[1]}
        self.configmap("rfc-private-serve-environment", RFC_MCP_HOSTS=NAME, RFC_MCP_ORIGINS=f"https://{NAME}")
        self.secret("rfc-private-edge", **self.edge_files)
        self.credentials("mtls")
        if self.mode == "dual":
            edge = certificate(self.work, PUBLIC_NAME, self.edge_ca, edge_ca_key, server=True, dns=PUBLIC_NAME)
            public = self.work / "public"
            public.mkdir()
            shutil.copy(edge[0], public / "fullchain.pem")
            shutil.copy(edge[1], public / "privkey.pem")
            (public / "privkey.pem").chmod(0o400)
            (public / "oxibelt.toml").write_text((ROOT / "deploy/oxibelt.dual.toml.example").read_text()
                                                  .replace("172.30.70.2", "public-serve"))
            stage = self.work / "edge-inputs"
            stage.mkdir()
            shutil.copytree(public, stage / "public-edge")
            self.upload(stage)
            self.node_command("chown", "10001:10001", f"{self.node_work}/public-edge/privkey.pem")

    def credentials(self, method, *, revoked=False):
        fields = self.serve_files.copy()
        auth = self.work / "application.json"
        if method == "mtls":
            fields["clients.json"] = private_file(auth, json.dumps([] if revoked else [fingerprint(self.client[0])]))
        else:
            now = int(time.time())
            if not revoked:
                self.token_bytes = os.urandom(32)
            fields["credentials.json"] = private_file(auth, json.dumps([] if revoked else [{
                "verifier": hashlib.sha256(self.token_bytes).hexdigest(), "not_before": now - 1, "expires_at": now + 600,
            }]))
        self.secret("rfc-private-serve", **fields)
        cfg = (ROOT / f"deploy/serve.private-{method}.toml.example").read_text()
        cfg = cfg.replace('transport = "http"\ntrusted_peers = ["172.30.71.3"]',
                          'transport = "mtls"\ncertificate_file = "/run/private-auth/backend.crt"\n'
                          'private_key_file = "/run/private-auth/backend.key"\n'
                          'proxy_ca_file = "/run/private-auth/proxy-ca.crt"\n'
                          'proxy_clients_file = "/run/private-auth/proxy-clients.json"')
        self.configmap("rfc-private-serve", **{"serve.toml": cfg})
        sample = "private" if method == "mtls" else "private-token"
        oxi = (ROOT / f"deploy/oxibelt.{sample}.toml.example").read_text()
        oxi = oxi.replace("http://172.30.71.2:8780", "https://rfc-private-serve:8780")
        oxi = oxi.replace("[proxy.forwarded_headers]", '[proxy]\ntrusted_ca_certs = ["backend-ca.pem"]\n\n[proxy.forwarded_headers]')
        oxi = oxi.replace("[[routes]]", '[upstreams.tls.client_identity]\ncert_chain = "proxy-client.pem"\n'
                          'private_key = "proxy-client.key"\n\n[[routes]]', 1)
        self.configmap("rfc-private-edge", **{"oxibelt.toml": oxi})

    def private_workloads(self):
        manifest = ROOT / "deploy/kubernetes/private-edge.yaml"
        documents = self.kubectl("create", "--dry-run=client", "-f", str(manifest), "-o", "json").strip()
        decoder = json.JSONDecoder()
        while documents:
            resource, end = decoder.raw_decode(documents)
            documents = documents[end:].lstrip()
            if resource["kind"] == "Deployment":
                spec = resource["spec"]["template"]["spec"]
                for container in spec["containers"] + spec["initContainers"]:
                    container["image"] = (self.edge_image if container["name"] == "oxibelt"
                                          else f"{self.prefix}-serve")
                    container["imagePullPolicy"] = "Never"
            self.apply_resource(resource)

    def start_public(self):
        self.service("public-serve", [8780, 8782])
        self.pod("public-serve", f"{self.prefix}-serve", 10001, ["/usr/local/bin/rfc-mcp-docker-serve"],
                 env={"RFC_DB_HOST": "postgres", "RFC_DB_CA_FILE": "/db-ca.crt",
                      "RFC_DB_PASSWORD_FILE": "/database-password", "RFC_MIRROR_LAYOUT": "projection",
                      "RFC_MCP_BIND": "$(POD_IP):8780", "RFC_MCP_HOSTS": PUBLIC_NAME,
                      "RFC_SERVE_NOTIFY_BIND": "$(POD_IP):8782", "RFC_SYNC_SERVE_KEY_ID": "notification-v1",
                      "RFC_SYNC_SERVE_KEY_FILE": "/notification-key", "RFC_MCP_CURSOR_KEY_FILE": "/cursor-key"},
                 mounts=(self.host("ca", "/db-ca.crt", "db-ca.crt"),
                         self.host("database-password", "/database-password", "rfc_serve"),
                         self.host("mirror", "/mirror", "mirror/serve/public"),
                         self.host("notify", "/notification-key", "public-receiver"),
                         self.host("cursor", "/cursor-key", "public-cursor")),
                 readiness=8780, bind_ip=True)
        self.pod("public-edge", self.edge_image, 10001,
                 ["/usr/local/bin/oxibelt-dataplane-strict", "--config", "/etc/oxibelt/cert/oxibelt.toml"],
                 mounts=(self.host("edge", "/etc/oxibelt/cert", "public-edge"),), readiness=8443)
        self.service("public-edge", [8443])

    def daemon(self):
        self.service("fixtures", [8443, 8873])
        self.pod("fixtures", f"{self.prefix}-fixtures", 10004, ["python3", "-B", "/endpoint.py"],
                 mounts=(self.host("source", "/fixture-source", "source"),
                         self.host("handler", "/endpoint.py", "endpoint.py")), readiness=8443)
        self.ready("pod/fixtures")
        self.pod("sync", f"{self.prefix}-sync", 10002, [SYNC_COMMAND],
                 env={**self.writer_env(), "RFC_DISCOVERY_FIXTURES": "1", "RFC_SYNC_CONTROL_BIND": "$(POD_IP):8783",
                      "RFC_FEED_SYNC_KEY_ID": "feed-v1", "RFC_FEED_SYNC_KEY_FILE": "/feed-key",
                      "RFC_SYNC_PRIVATE_SERVE_ADDR": self.address("rfc-private-serve", 8782),
                      "RFC_SYNC_PRIVATE_SERVE_KEY_ID": "private-notification-v1",
                      "RFC_SYNC_PRIVATE_SERVE_KEY_FILE": "/private-notify",
                      **({"RFC_SYNC_SERVE_ADDR": self.address("public-serve", 8782),
                          "RFC_SYNC_SERVE_KEY_ID": "notification-v1", "RFC_SYNC_SERVE_KEY_FILE": "/public-notify"}
                         if self.mode == "dual" else {})},
                 mounts=(*self.writer_mounts(), self.host("driver", SYNC_COMMAND, "fixture-sync"),
                         self.host("fixture-ca", "/phase2/ca.crt", "db-ca.crt"),
                         self.host("notify", "/private-notify", "private-notify"),
                         self.host("public-notify", "/public-notify", "public-notify"),
                         self.host("feed", "/feed-key", "feed-key")), scratch="512Mi", readiness=8783, bind_ip=True)
        self.service("sync", [8783])
        self.ready("pod/sync")
        self.pod("feed", f"{self.prefix}-feed", 10003, ["/usr/local/bin/rfc-mcp-docker-feed"],
                 env={"RFC_FEED_SYNC_ADDR": self.address("sync", 8783), "RFC_FEED_SYNC_KEY_ID": "feed-v1",
                      "RFC_FEED_SYNC_KEY_FILE": "/feed-key"},
                 mounts=(self.host("feed", "/feed-key", "feed-sender"),))

    def verify_network(self):
        self.kubectl("exec", "fixtures", "--", "python3", "-B", "-c", """
import socket
try:
    connection = socket.create_connection(('rfc-private-serve', 8780), timeout=4)
except TimeoutError:
    pass
else:
    connection.close()
    raise AssertionError('NetworkPolicy allowed an unrelated workload to connect to Private Serve')
""")

    @contextmanager
    def edge(self, service="rfc-private-edge", port=443):
        command = [*self.kube, "port-forward", "--address=127.0.0.1", f"svc/{service}", f":{port}"]
        with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as process:
            try:
                assert select.select([process.stdout], [], [], 20)[0], f"port-forward timeout for {service}"
                line = process.stdout.readline()
                found = re.search(r"Forwarding from 127\.0\.0\.1:(\d+)", line)
                assert found, line
                yield int(found[1])
            finally:
                process.terminate()
                process.wait(timeout=15)

    def originals(self, port, **auth):
        for tool, arguments, expected in (
            ("get", {"id": 100, "format": "base64"}, self.rfc_originals[100]),
            ("draft_get", {"id": REVISION, "format": "base64"}, DRAFT),
        ):
            status, leaf, body = request(port, self.edge_ca, method="tools/call",
                                         params={"name": tool, "arguments": arguments}, **auth)
            assert status == 200 and leaf == self.edge_fingerprint, (status, body[:512])
            assert_original(json.loads(body)["result"], expected)

    def rollout(self, *deployments):
        for name in deployments:
            self.kubectl("rollout", "restart", f"deployment/{name}")
            self.kubectl("rollout", "status", f"deployment/{name}", "--timeout=90s", timeout=105)

    def start_data(self):
        self.provision_node()
        self.inputs()
        self.database_start()
        self.projections(initialize=True)
        self.edge_inputs()
        self.private_workloads()
        if self.mode == "dual":
            self.start_public()
        self.daemon()
        wait(lambda: self.database("-c", "SELECT count(*) FROM rfc.private_publication_lanes WHERE publication_sequence > 0")
             == "2", "Minikube Private RFC and Draft publication")

    def qualify(self):
        self.start_data()
        self.kubectl("rollout", "status", "deployment/rfc-private-serve", "--timeout=85s", timeout=100)
        self.kubectl("rollout", "status", "deployment/rfc-private-edge", "--timeout=85s", timeout=100)
        self.verify_network()
        with self.edge() as port:
            self.originals(port, client=self.client)
            assert request(port, self.edge_ca, client=self.other)[0] == 401
            assert request(port, self.edge_ca, client=self.client, host=PUBLIC_NAME)[0] == 404
        if self.mode == "dual":
            wait(lambda: int(self.database("-c", "SELECT publication_sequence FROM rfc.active_generation")) > 0,
                 "Minikube Public publication")
            with self.edge("public-edge", 8443) as port:
                assert request(port, self.edge_ca, hostname=PUBLIC_NAME, host=PUBLIC_NAME)[0] == 200
                assert request(port, self.edge_ca, hostname=PUBLIC_NAME, host=NAME)[0] == 404
        else:
            assert self.database("-c", "SELECT publication_sequence FROM rfc.active_generation") == "0"
        for table in ("private_rfc_outbox", "private_draft_outbox"):
            wait(lambda: int(self.database("-c", f"SELECT count(*) FROM rfc.{table} WHERE delivered_at IS NOT NULL")) > 0,
                 f"Minikube {table} notification acknowledgment")
        self.credentials("mtls", revoked=True)
        self.rollout("rfc-private-serve")
        with self.edge() as port:
            assert request(port, self.edge_ca, client=self.client)[0] == 401
        self.credentials("bearer")
        self.rollout("rfc-private-serve", "rfc-private-edge")
        with self.edge() as port:
            self.originals(port, token=encode(self.token_bytes))
            assert request(port, self.edge_ca)[0] == 401
        print(f"Phase 16 {self.mode} Minikube backend mTLS, Private corpus, ingress policies, and pod replacement passed")

    def close(self):
        self.kubectl("delete", "namespace", self.namespace, "--ignore-not-found=true", "--timeout=120s", timeout=135)
        self.kubectl("delete", "pv", self.namespace + "-mirror", "--ignore-not-found=true", "--timeout=60s")
        self.node_command("sh", "-ec", 'if mountpoint -q "$2"; then umount "$2"; fi; rm -rf -- "$1" "$2"',
                          "sh", self.node_disk, self.node_work)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", required=True)
    parser.add_argument("--context", required=True)
    parser.add_argument("--image-prefix", required=True)
    parser.add_argument("--mode", choices=("private", "dual"), required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rfc-phase16-kube-", dir="/tmp") as work:
        deployment = Deployment(args.profile, args.context, args.image_prefix, Path(work), args.mode)
        try:
            deployment.qualify()
        except Exception:
            print(deployment.kubectl("get", "pods", "-o", "wide"), flush=True)
            for pod in ("postgres", "sync", "fixtures"):
                subprocess.run([*deployment.kube, "logs", "--tail=35", pod], check=False, timeout=15)
            raise
        finally:
            deployment.close()


if __name__ == "__main__":
    main()
