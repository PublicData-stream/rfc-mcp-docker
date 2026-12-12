"""Run the private Phase 10 qualification matrix in a disposable namespace."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import runpy
import secrets
import select
import shutil
import subprocess

from phase10_matrix import DRAFT, HISTORY, INVENTORY, OLD, failed, lifecycle, paused, phase7
from minikube import POSTGRES, Probe
from automatic_upgrade import SCHEMA_TARGET


class KubeBackend:
    def __init__(self, probe):
        self.probe = probe

    def sql(self, query):
        return self.probe.database("-c", query)

    def command(self, *args, crash=None, pause=None):
        settings = [f"RFC_PHASE3_{name}={value}"
                    for name, value in (("CRASH", crash), ("PAUSE", pause)) if value]
        return [*self.probe.kube, "exec", *(("-i",) if pause else ()), "draft-fixture", "--",
                "env", *settings, "/rfc-phase10-fixture", *map(str, args)]

    def fixture(self, *args):
        return self.probe.execute(self.command(*args)).strip()

    def reject_fixture(self, message, *args, crash=None, code=None):
        # kubectl may wrap a process status in its own error on older clients.
        failed(self.command(*args, crash=crash), message)

    def reject_sql(self, query, message):
        failed([*self.probe.kube, "exec", "postgres", "--", "psql", "-XqAt",
                "-v", "ON_ERROR_STOP=1", "-d", "rfc", "-c", query], message)

    def pin_reader(self, generation, length):
        return paused(self.command("read", generation, length, pause="draft_reader_guarded"),
                      "paused draft_reader_guarded")

    @contextmanager
    def pause_sql(self, query):
        command = [*self.probe.kube, "exec", "-i", "postgres", "--", "psql",
                   "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", "rfc"]
        with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as process:
            try:
                process.stdin.write(query + "\n")
                process.stdin.flush()
                assert select.select([process.stdout], [], [], 20)[0]
                assert process.stdout.readline().strip() == "locked"
                yield
            finally:
                process.stdin.close()
                process.wait(timeout=20)


class Matrix(Probe):
    mirror = "mirror"
    legacy_image = None

    def apply(self, kind, name, spec):
        if kind == "Pod":
            spec["automountServiceAccountToken"] = False
        super().apply(kind, name, spec)

    def node_command(self, *args):
        return self.execute([*self.docker, "exec", "--user", "0", self.node, *args])

    def prepare_inputs(self, seed, *, rfc_only=False):
        directory = self.work / "minikube-input"
        directory.mkdir()
        (directory / "certs").mkdir()
        (directory / "db").mkdir()
        phase7.phase0.make_ca(directory / "certs", "ca")
        phase7.phase0.make_leaf(directory / "certs", "postgres", directory / "db")
        shutil.copyfile(directory / "certs/ca.crt", directory / "ca.crt")
        shutil.rmtree(directory / "certs")
        shutil.copytree(phase7.ROOT / "migrations", directory / "migrations")
        shutil.copytree(seed.source, directory / "source")
        shutil.copyfile(seed.directory / "certs/ca.crt", directory / "fixture-ca.crt")
        shutil.copyfile(phase7.ROOT / "scripts/phase2/endpoint.py", directory / "fixture-endpoint.py")
        shutil.copy2(self.driver, directory / ("publication-driver" if rfc_only else "draft-driver"))
        (directory / "draft-spool").mkdir(mode=0o700)
        if not rfc_only:
            phase11 = runpy.run_path(str(phase7.ROOT / "scripts/phase11/integration.py"))
            phase11["prepare_drafts"](directory / "source")
            self.revisions = phase11["REVISIONS"]
        (directory / "mirror").mkdir()
        for name in ("blobs", "generation-locks"):
            shutil.copytree(seed.directory / "mirror" / name, directory / "mirror" / name)
        if self.legacy_image:
            shutil.copytree(directory / "mirror", directory / "legacy-mirror")
        for name in ("pgdata", "clean-pgdata", "pgsocket", "backups", "restore-pgdata", "downgrade-pgdata",
                     "policy-pgdata", "metadata-pgdata"):
            (directory / name).mkdir(mode=0o700)
        self.passwords = {role: secrets.token_hex(32) for role in ("postgres", "rfc_serve", "rfc_sync")}
        for role, secret in self.passwords.items():
            target = directory / role
            target.write_text(secret)
            target.chmod(0o400)
        for name, content in (("cursor-key", seed.key), ("notify-key", secrets.token_bytes(48))):
            target = directory / name
            target.write_bytes(content)
            target.chmod(0o400)
        tar = self.work / "minikube-input.tar"
        self.execute(["tar", "-cf", str(tar), "-C", str(directory), "."])
        with tar.open("rb") as stream:
            subprocess.run([*self.docker, "exec", "--user", "0", "-i", self.node,
                            "tar", "-xf", "-", "-C", self.node_work], stdin=stream, check=True, timeout=100)
        tar.unlink()
        self.node_command("sh", "-ec", """
            cd "$1"
            mount -t tmpfs -o mode=0700,size=256m tmpfs backups
            chown -R 70:70 pgdata clean-pgdata pgsocket backups restore-pgdata downgrade-pgdata policy-pgdata metadata-pgdata db postgres
            chmod 0400 db/postgres.key
            chown -R 10002:10002 mirror rfc_sync draft-spool
            if test -d legacy-mirror; then chown -R 10002:10002 legacy-mirror; fi
            chown 10001:10001 cursor-key notify-key rfc_serve
        """, "sh", self.node_work)

    def postgres(self, data):
        self.pod("postgres", self.pg_image, 70, ["/usr/local/bin/docker-entrypoint.sh", "postgres",
                 "-c", "ssl=on", "-c", "ssl_cert_file=/phase1/postgres.crt",
                 "-c", "ssl_key_file=/phase1/postgres.key"], env={
                     "POSTGRES_USER": "postgres", "POSTGRES_DB": "rfc",
                     "POSTGRES_PASSWORD_FILE": "/run/secrets/postgres", "PGDATA": "/data/19/docker",
                     "POSTGRES_INITDB_ARGS": "--encoding=UTF8 --locale=C --locale-provider=icu "
                     "--icu-locale=und --auth-host=scram-sha-256 --auth-local=peer",
                 }, mounts=(self.host("data", "/data", data, False),
                            self.host("socket", "/run/postgresql", "pgsocket", False),
                            self.host("db", "/phase1", "db"),
                            self.host("backups", "/backups", "backups"),
                            self.host("postgres-password", "/run/secrets/postgres", "postgres"),
                            self.host("migrations", "/migrations", "migrations")),
                 readiness=5432)
        try:
            self.kubectl("wait", "--for=condition=Ready", "pod/postgres", "--timeout=65s", timeout=80)
        except subprocess.CalledProcessError:
            print(self.kubectl("describe", "pod/postgres"), flush=True)
            print(self.kubectl("logs", "pod/postgres"), flush=True)
            raise

    def bootstrap(self, *, legacy_schema=False):
        if legacy_schema:
            self.database(input=phase7.legacy_roles())
        else:
            self.database("-f", "/migrations/roles.sql")
        self.database(input="".join(f"ALTER ROLE {role} PASSWORD '{self.passwords[role]}';\n"
                                   for role in ("rfc_sync", "rfc_serve")))
        self.database("-f", "/migrations/bootstrap.sql")

    def maintenance(self, name, *args, expect_failure=False, data="pgdata"):
        self.pod(name, f"{self.prefix}-maintenance", 70,
                 ["python3", "-B", "/usr/local/libexec/rfc-maintain.py", *args],
                 env={"RFC_STORAGE_SCHEMA_TARGET": str(SCHEMA_TARGET)}, mounts=(
                    self.host("db", "/var/lib/postgresql", data, False),
                    self.host("backups", "/backups", "backups", False),
                    self.host("mirror", "/mirror", self.mirror),
                 ))
        expected = "Failed" if expect_failure else "Succeeded"
        self.kubectl("wait", f"pod/{name}", f"--for=jsonpath={{.status.phase}}={expected}",
                     "--timeout=140s", timeout=150)
        return self.kubectl("logs", name)

    def restore(self, archive):
        with archive.open("rb") as stream:
            subprocess.run([*self.kube, "exec", "-i", "postgres", "--", "pg_restore",
                            "--exit-on-error", "--single-transaction", "-U", "postgres", "-d", "rfc"],
                           stdin=stream, check=True, timeout=60)

    def applications(self, image=None, *, expose_drafts=False, legacy_schema=False):
        database = {"RFC_DB_HOST": "postgres", "RFC_DB_CA_FILE": "/ca.crt",
                    "RFC_DB_PASSWORD_FILE": "/role-password"}
        ca = self.host("ca", "/ca.crt", "ca.crt")
        serve_mirror = self.mirror
        mirror_env = {}
        if not legacy_schema:
            self.pod("prepare-public-projection", f"{self.prefix}-sync", 10002,
                     ["/usr/local/bin/rfc-mcp-docker-sync", "--prepare-public-projection"],
                     env=database, mounts=(ca, self.host("writer", "/role-password", "rfc_sync"),
                                           self.host("mirror", "/mirror", self.mirror, False)))
            try:
                self.kubectl("wait", "pod/prepare-public-projection", "--for=jsonpath={.status.phase}=Succeeded",
                             "--timeout=75s", timeout=85)
            except subprocess.CalledProcessError:
                print(self.kubectl("logs", "prepare-public-projection"), flush=True)
                raise
            self.stop("prepare-public-projection")
            serve_mirror = f"{self.mirror}/serve/public"
            mirror_env = {"RFC_MIRROR_LAYOUT": "projection"}
        draft_env, draft_mounts = {}, ()
        if expose_drafts:
            self.node_command("sh", "-ec", 'printf "[draft]\\nexpose = true\\nallow_sample = true\\n" >"$1/draft-serve.toml"; chmod 0444 "$1/draft-serve.toml"',
                              "sh", self.node_work)
            draft_env = {"RFC_SERVE_CONFIG_FILE": "/draft-serve.toml"}
            draft_mounts = (self.host("draft-config", "/draft-serve.toml", "draft-serve.toml"),)
        self.pod("serve", image or f"{self.prefix}-serve", 10001,
                 ["/usr/local/bin/rfc-mcp-docker-serve"], env={
                    **database, **draft_env, **mirror_env,
                    "RFC_MCP_BIND": "$(POD_IP):8780", "RFC_MCP_HOSTS": "rfc.test",
                    "RFC_SERVE_NOTIFY_BIND": "$(POD_IP):8782",
                    "RFC_SYNC_SERVE_KEY_ID": "fixture-notify", "RFC_SYNC_SERVE_KEY_FILE": "/notify-key",
                    "RFC_MCP_CURSOR_KEY_FILE": "/cursor-key",
                 }, mounts=(ca, self.host("mirror", "/mirror", serve_mirror),
                            self.host("reader", "/role-password", "rfc_serve"),
                            self.host("cursor", "/cursor-key", "cursor-key"),
                            self.host("notify", "/notify-key", "notify-key"), *draft_mounts), readiness=8780, bind_ip=True)
        self.kubectl("wait", "--for=condition=Ready", "pod/serve", "--timeout=85s", timeout=95)

    def open_driver(self):
        self.pod("draft-fixture", f"{self.prefix}-sync", 10002, ["/bin/sleep", "1800"],
                 env={"RFC_DB_HOST": "postgres", "RFC_DB_CA_FILE": "/ca.crt",
                      "RFC_DB_PASSWORD_FILE": "/role-password"}, mounts=(
                    self.host("ca", "/ca.crt", "ca.crt"),
                    self.host("writer", "/role-password", "rfc_sync"),
                    self.host("mirror", "/mirror", self.mirror, False),
                    self.host("fixture-driver", "/rfc-phase10-fixture", "draft-driver"),
                    self.host("fixture-ca", "/phase2/ca.crt", "fixture-ca.crt"),
                    self.host("draft-spool", "/rfc-https-spool", "draft-spool", False),
                 ))
        self.kubectl("wait", "--for=condition=Ready", "pod/draft-fixture", "--timeout=50s", timeout=60)

    def rpc(self, method, **params):
        body, headers = phase7.phase5.envelope(method, params)
        address = self.kubectl("get", "pod/serve", "-o", "jsonpath={.status.podIP}")
        response = self.kubectl("exec", "-i", "fixtures", "--", "python3", "-B", "-c", """
import http.client
import json
import sys
address, body, headers = json.load(sys.stdin)
conn = http.client.HTTPConnection(address, 8780, timeout=10)
conn.request("POST", "/mcp", json.dumps(body), headers)
response = conn.getresponse()
assert response.status == 200, response.status
print(response.read().decode())
""", input=json.dumps((address, body, headers)))
        return json.loads(response)["result"]

    def parity_snapshot(self):
        tools = self.rpc("tools/list")
        assert {tool["name"] for tool in tools["tools"]} == {"list", "search", "get", "table", "rg"}
        document = self.rpc("tools/call", name="get", arguments={"id": 2119, "format": "base64"})
        assert not document["isError"], document
        listing = self.rpc("tools/call", name="list", arguments={"limit": 1})
        assert not listing["isError"] and listing["structuredContent"]["next_cursor"]
        return tools, document, listing["structuredContent"]["next_cursor"]

    def stop(self, *names):
        self.kubectl("delete", "pod", *names, "--wait=true", "--timeout=80s", timeout=90)

    def run_matrix(self, seed, archive):
        self.apply_resource({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": self.namespace}})
        self.node_command("mkdir", "-m", "0755", self.node_work)
        self.execute([*self.docker, "tag", POSTGRES, self.pg_image])
        try:
            self.load([self.pg_image, *(f"{self.prefix}-{suffix}" for suffix in
                                        ("serve", "sync", "fixtures", "maintenance")),
                       *([self.legacy_image] if self.legacy_image else [])])
        finally:
            self.execute([*self.docker, "image", "rm", self.pg_image])
        self.prepare_inputs(seed)
        self.service("postgres", [5432])
        self.postgres("clean-pgdata")
        self.bootstrap()
        self.database("-f", "/migrations/migrate.sql")
        assert self.database("-c", HISTORY).splitlines() == list(map(str, range(1, SCHEMA_TARGET + 1)))
        assert self.database("-c", DRAFT) == "|0"
        print("Minikube fresh Draft storage install passed", flush=True)
        self.stop("postgres")

        self.postgres("pgdata")
        self.bootstrap(legacy_schema=True)
        self.restore(archive)
        incumbent = self.database("-c", INVENTORY["pointer"])
        self.database("-c", "CREATE TABLE rfc.draft_series (collision boolean)")
        self.stop("postgres")
        assert "already exists" in self.maintenance("failed-migration", expect_failure=True)
        self.postgres("pgdata")
        assert self.database("-c", HISTORY).splitlines() == list(map(str, range(1, 15)))
        assert self.database("-c", INVENTORY["pointer"]) == incumbent
        self.database("-c", "DROP TABLE rfc.draft_series")

        self.pod("fixtures", f"{self.prefix}-fixtures", 10004, ["python3", "-B", "/fixture-endpoint.py"],
                 mounts=(self.host("source", "/fixture-source", "source"),
                         self.host("endpoint", "/fixture-endpoint.py", "fixture-endpoint.py")),
                 readiness=8443)
        self.service("fixtures", [8443, 8873])
        self.kubectl("wait", "--for=condition=Ready", "pod/fixtures", "--timeout=50s")
        if self.legacy_image:
            self.applications(self.legacy_image, legacy_schema=True)
            legacy_baseline = self.parity_snapshot()[:2]
            self.stop("serve")
        self.applications(legacy_schema=True)
        tools, document, cursor = self.parity_snapshot()
        if self.legacy_image:
            assert legacy_baseline[1]["structuredContent"]["original"] == document["structuredContent"]["original"]
        self.stop("serve", "postgres")
        assert f"application schema 14 to {SCHEMA_TARGET}" in self.maintenance("upgrade")
        self.postgres("pgdata")
        self.applications()
        assert self.parity_snapshot()[:2] == (tools, document)
        continued = self.rpc("tools/call", name="list", arguments={"limit": 1, "cursor": cursor})
        assert not continued["isError"], continued
        assert self.database("-c", "SELECT rights_epoch FROM rfc.policy_state") == "1"
        print("Minikube populated migration and RFC cursor replay passed", flush=True)
        self.open_driver()
        backend = KubeBackend(self)
        last = lifecycle(backend)
        pending = backend.fixture("stage", 15, "metadata")
        backend.fixture("acquire-drafts", *self.revisions)
        acquisition = json.loads(backend.fixture("acquisition", "status", "--json"))["window"]
        assert acquisition["result"]["inventory"] == "stable", acquisition
        assert acquisition["artifacts"][f"{self.revisions[0]}.txt"]["outcome"] == "verified", acquisition
        assert acquisition["artifacts"][f"{self.revisions[3]}.txt"]["outcome"] == "byte_disagreement", acquisition
        assert self.parity_snapshot()[:2] == (tools, document)
        self.stop("draft-fixture", "serve", "postgres")
        report = self.maintenance("backup", "--backup-only")
        backup = re.search(r"Verified backup: (pg19-schema[0-9]+-[0-9TZ]+-[0-9a-f]+)", report)
        assert backup, report
        self.mirror = "restored-mirror"
        self.node_command("sh", "-ec", """
            cp -R "$1/backups/$2/mirror" "$1/restored-mirror"
            find "$1/restored-mirror" -type d -exec chmod 0755 {} +
            find "$1/restored-mirror" -type f -exec chmod 0444 {} +
            chown -R 10002:10002 "$1/restored-mirror"
        """, "sh", self.node_work, backup[1])
        self.postgres("restore-pgdata")
        self.bootstrap()
        self.kubectl("exec", "postgres", "--", "pg_restore", "--exit-on-error",
                     "--single-transaction", "-U", "postgres", "-d", "rfc",
                     f"/backups/{backup[1]}/corpus.dump")
        self.database("-c", "SELECT setval('rfc.generations_id_seq',1,false)")
        self.database("-f", "/migrations/restore-drafts.sql")
        assert self.database("-c", "SELECT rights_epoch FROM rfc.policy_state") == "2"
        assert self.database("-c", "SELECT count(*) FROM rfc.draft_restrictions") == "1"
        self.applications()
        assert self.database("-c", DRAFT) == f"{last}|15"
        assert self.parity_snapshot()[:2] == (tools, document)
        self.open_driver()
        backend = KubeBackend(self)
        assert bytes(json.loads(backend.fixture("read", last, len(OLD)))) == OLD
        assert backend.fixture("publish", pending, 15) == "16"
        assert int(backend.fixture("stage", 16, "metadata")) > int(pending)
        if not self.legacy_image:
            self.phase12(backend)
        if self.legacy_image:
            self.stop("draft-fixture", "serve", "postgres")
            self.mirror = "legacy-mirror"
            self.postgres("downgrade-pgdata")
            self.bootstrap(legacy_schema=True)
            self.restore(archive)
            assert self.database("-c", HISTORY).splitlines() == list(map(str, range(1, 15)))
            assert self.database("-c", "SELECT to_regclass('rfc.draft_generations') IS NULL") == "t"
            self.applications(self.legacy_image, legacy_schema=True)
            assert self.parity_snapshot()[:2] == legacy_baseline, "restored schema 14 contract differs from its baseline"
            print("Minikube restored the pre-upgrade pair with the schema-14 Serve image", flush=True)
        print("Minikube maintenance, mixed-corpus backup/restore, and RFC MCP parity passed", flush=True)

    def phase12(self, backend):
        revision, second = self.revisions[:2]

        def sync(*args, payload=None):
            return self.kubectl("exec", *(("-i",) if payload else ()), "draft-fixture",
                                "--", "rfc-mcp-docker-sync", *args, input=payload)

        report = json.loads(sync("policy", "explain", "--draft", revision))
        evidence = report["observation"]
        original = evidence["artifacts"]["txt"]
        decision = {
            "revision": revision, "format": "txt", "digest": original["https_digest"],
            "byte_length": original["bytes"], "evidence": evidence["evidence"],
            "registry": report["registry"], "classifier": report["classifier"],
            "review_ref": "Phase 12 synthetic fixture",
            "operations": ["pagination", "internal_search", "retention", "metadata"],
            "attribution": "Phase 12 synthetic fixture",
            "license": {"family": "fixture", "version": "1", "section": "synthetic",
                        "url": "https://example.invalid/fixture"},
            "notices": [{"category": "fixture", "start_byte": 0, "end_byte": 2}],
            "quotes": [],
        }
        sync("policy", "approve", "--draft", revision, payload=json.dumps(decision))
        self.database("-c", "UPDATE rfc.draft_acquisition_windows SET started_us=started_us-86400000001")
        self.kubectl("exec", "draft-fixture", "--", "env", "RFC_DRAFT_FIXTURE_STAGE=1",
                     "/rfc-phase10-fixture", "acquire-drafts", revision, second, timeout=120)
        ready = json.loads(sync("draft", "status", "--json"))["staging"]
        assert ready["state"] == "ready", ready
        generation = str(ready["id"])
        sync("draft", "publish", generation, "--expect-sequence", "16")
        self.stop("draft-fixture", "serve", "postgres")
        report = self.maintenance("policy-backup", "--backup-only", data="restore-pgdata")
        backup = re.search(r"Verified backup: (pg19-schema[0-9]+-[0-9TZ]+-[0-9a-f]+)", report)
        assert backup, report
        self.postgres("restore-pgdata")
        self.applications()
        self.open_driver()
        rfc_cursor = self.parity_snapshot()[2]
        assert int(self.database("-c", "SELECT rights_epoch FROM rfc.policy_state")) == 2
        sync("policy", "restrict", "--draft", revision, "--deny", "internal_search",
             "--reason", "rights_revoked", "--review-ref", "Phase 12 fixture", "--expect-epoch", "2")
        denied = self.rpc("tools/call", name="list", arguments={"limit": 1, "cursor": rfc_cursor})
        assert denied["isError"] and denied["structuredContent"]["code"] == "cursor_expired", denied
        draft_cursor = backend.fixture("draft-token", generation, revision)
        assert backend.fixture("resume", generation, revision, draft_cursor) == "continued"
        sync("policy", "restrict", "--rfc", "102", "--deny", "internal_search",
             "--reason", "rights_revoked", "--review-ref", "Phase 12 fixture", "--expect-epoch", "3")
        backend.reject_fixture("cursor_expired", "resume", generation, revision, draft_cursor)
        ledger = sync("draft", "export-ledger")
        self.stop("draft-fixture", "serve", "postgres")
        self.mirror = "policy-mirror"
        self.node_command("sh", "-ec", """
            cp -R "$1/backups/$2/mirror" "$1/policy-mirror"
            find "$1/policy-mirror" -type d -exec chmod 0755 {} +
            find "$1/policy-mirror" -type f -exec chmod 0444 {} +
            chown -R 10002:10002 "$1/policy-mirror"
        """, "sh", self.node_work, backup[1])
        self.postgres("policy-pgdata")
        self.bootstrap()
        self.kubectl("exec", "postgres", "--", "pg_restore", "--exit-on-error",
                     "--single-transaction", "-U", "postgres", "-d", "rfc",
                     f"/backups/{backup[1]}/corpus.dump")
        self.database("-f", "/migrations/restore-drafts.sql")
        assert self.database("-c", "SELECT rights_epoch FROM rfc.policy_state") == "2"
        self.open_driver()
        sync("draft", "replay-ledger", "4", payload=ledger)
        assert sync("draft", "export-ledger").strip() == ledger.strip()
        backend.reject_fixture("cursor_expired", "resume", generation, revision, draft_cursor)
        assert self.database("-c", DRAFT) == f"{generation}|17"
        assert backend.fixture("verify", generation)
        self.applications()
        self.parity_snapshot()
        print("Minikube staged a reviewed Draft and invalidated cursors in both corpora", flush=True)
        print("Minikube restored a format-7 pair and replayed newer denials before ingress", flush=True)
        self.phase13(revision, second, generation, sync)

    def phase13(self, revision, second, legacy_generation, sync):
        for target in (revision, second):
            report = json.loads(sync("policy", "explain", "--draft", target))
            sync("policy", "approve-metadata", "--draft", target, "--evidence", report["metadata_evidence"],
                 "--review-ref", "Phase 13 synthetic metadata review")
        self.database("-c", "UPDATE rfc.draft_acquisition_windows SET started_us=started_us-86400000001 "
                      "WHERE started_us=(SELECT max(started_us) FROM rfc.draft_acquisition_windows)")
        self.kubectl("exec", "draft-fixture", "--", "env", "RFC_DRAFT_FIXTURE_STAGE=1",
                     "/rfc-phase10-fixture", "acquire-drafts", revision, second, timeout=120)
        ready = json.loads(sync("draft", "status", "--json"))["staging"]
        sync("draft", "publish", str(ready["id"]), "--expect-sequence", "17")
        assert self.database("-c", "SELECT manifest_format FROM rfc.draft_generations WHERE id="
                             + str(ready["id"])) == "8"
        assert self.database("-c", "SELECT manifest_format FROM rfc.draft_generations WHERE id="
                             + legacy_generation) == "7"
        tools, rfc, rfc_cursor = self.parity_snapshot()
        self.stop("serve")
        self.applications(expose_drafts=True)
        enabled = self.rpc("tools/list")
        assert enabled["tools"][:5] == tools["tools"] and len(enabled["tools"]) == 11
        assert self.rpc("tools/call", name="get", arguments={"id": 2119, "format": "base64"}) == rfc
        listing = self.rpc("tools/call", name="draft_list", arguments={})
        assert [entry["id"] for entry in listing["structuredContent"]["items"]] == sorted([revision, second])
        draft_page = self.rpc("tools/call", name="draft_list", arguments={"limit": 1})
        draft_cursor = draft_page["structuredContent"]["next_cursor"]
        assert draft_cursor
        for tool, cursor in (("list", draft_cursor), ("draft_list", rfc_cursor)):
            result = self.rpc("tools/call", name=tool, arguments={"limit": 1, "cursor": cursor})
            assert result["isError"] and result["structuredContent"]["code"] == "cursor_invalid", result
        assert self.database("-c", "SELECT has_table_privilege('rfc_serve','rfc.draft_metadata_approvals','SELECT')") == "f"
        self.stop("draft-fixture", "serve", "postgres")
        report = self.maintenance("metadata-backup", "--backup-only", data="policy-pgdata")
        backup = re.search(r"Verified backup: (pg19-schema[0-9]+-[0-9TZ]+-[0-9a-f]+)", report)
        assert backup, report
        self.mirror = "metadata-mirror"
        self.node_command("sh", "-ec", """
            cp -R "$1/backups/$2/mirror" "$1/metadata-mirror"
            find "$1/metadata-mirror" -type d -exec chmod 0755 {} +
            find "$1/metadata-mirror" -type f -exec chmod 0444 {} +
            chown -R 10002:10002 "$1/metadata-mirror"
        """, "sh", self.node_work, backup[1])
        self.postgres("metadata-pgdata")
        self.bootstrap()
        self.kubectl("exec", "postgres", "--", "pg_restore", "--exit-on-error", "--single-transaction",
                     "-U", "postgres", "-d", "rfc", f"/backups/{backup[1]}/corpus.dump")
        self.database("-f", "/migrations/restore-drafts.sql")
        self.applications(expose_drafts=True)
        assert self.rpc("tools/call", name="draft_list", arguments={}) == listing
        print("Minikube verified scoped Draft exposure, RFC parity and a restored format-8 pair", flush=True)

    def close_matrix(self):
        self.kubectl("delete", "namespace", self.namespace, "--ignore-not-found", "--timeout=120s", timeout=130)
        self.node_command("sh", "-ec", 'if mountpoint -q "$1/backups"; then umount "$1/backups"; fi; rm -rf -- "$1"',
                          "sh", self.node_work)


def minikube(args, work, seed, driver, archive):
    for name in ("MINIKUBE_HOME", "KUBECONFIG"):
        value = os.environ.get(name)
        if not value or Path("/tmp") not in Path(value).resolve().parents:
            raise ValueError(f"set {name} to a disposable path under /tmp")
    probe = Matrix(args.minikube_profile, args.context, args.image_prefix, work, "/tmp", "/tmp")
    probe.legacy_image = args.schema14_serve_image
    probe.driver = driver
    try:
        probe.run_matrix(seed, archive)
    except BaseException:
        for command in (("get", "pods", "-o", "wide"),
                        ("get", "endpointslices", "-o", "wide"),
                        ("logs", "pod/serve", "--tail=40"),
                        ("logs", "pod/postgres", "--tail=40")):
            try:
                print(probe.kubectl(*command), flush=True)
            except (subprocess.SubprocessError, OSError):
                pass  # Preserve the original fixture failure.
        raise
    finally:
        probe.close_matrix()
