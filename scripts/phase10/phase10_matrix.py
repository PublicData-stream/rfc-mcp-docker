#!/usr/bin/env python3
"""Qualify private Draft publication and the schema-15 maintenance window."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import select
import shutil
import subprocess
import sys
import tarfile
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "https-discovery"))
from automatic_upgrade import (  # noqa: E402
    FEED, HISTORY, INVENTORY, SERVE, SYNC, dump, phase7, prepare_seed, source_sql,
)

OLD = b"old test Draft\r\n\x0c\xff\n"
NEW = b"corrected test Draft\r\n\x0c\xff\n"
DRAFT = "SELECT generation_id,publication_sequence FROM rfc.draft_active_generation"
REMOVAL_REFERENCE = "https://datatracker.ietf.org/doc/statement-iesg-iesg-statement-on-removal-of-an-internet-draft-from-the-ietf-web-site-20121025/"
REMOVAL_FIXTURE = "draft-test-backup-removal-00"
NEWER_REMOVAL_FIXTURE = "draft-test-newer-removal-00"
RFC_OUTBOX = "SELECT generation_id,publication_sequence FROM rfc.notification_outbox ORDER BY publication_sequence"
VOLUME_ADMIN = ("--profile", "tools", "run", "--rm", "--no-deps", "volume-admin")


def failed(command, message, code=None, **options):
    result = subprocess.run(command, text=True, capture_output=True, timeout=100, **options)
    assert result.returncode != 0 and (code is None or result.returncode == code), result
    assert message in result.stdout + result.stderr, result


@contextmanager
def paused(command, marker, **options):
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True, **options) as process:
        try:
            assert select.select([process.stdout], [], [], 40)[0], marker
            assert process.stdout.readline().strip() == marker, marker
            yield
        finally:
            if process.poll() is None:
                process.stdin.write("\n")
                process.stdin.flush()
            stdout, _ = process.communicate(timeout=45)
            assert process.returncode == 0, stdout


def lifecycle(backend):
    """Run identically with real database, CAS, and fixture processes on both engines."""
    fixture, sql = backend.fixture, backend.sql
    rfc_before = tuple(sql(query) for query in (*INVENTORY.values(), RFC_OUTBOX))
    rfc_generation = rfc_before[0].split("|")[0]
    assert sql(DRAFT) == "|0"
    assert sql("""SELECT count(*) FROM rfc.draft_archive_aliases
                  WHERE filename LIKE 'draft-%'""") == "4"
    for role in ("rfc_serve", "rfc_sync"):
        assert sql(f"SELECT has_table_privilege('{role}','rfc.draft_generations','UPDATE')") == "f"
    assert sql("SELECT has_table_privilege('rfc_serve','rfc.draft_observations','SELECT')") == "f"
    assert sql("SELECT has_function_privilege('rfc_serve','rfc.draft_begin(bigint)','EXECUTE')") == "f"
    backend.reject_sql("SET ROLE rfc_sync; INSERT INTO rfc.draft_series VALUES ('draft-test-no-lock')",
                       "corpus coordinator must be held")
    backend.reject_sql("SELECT pg_advisory_lock(-1); INSERT INTO rfc.draft_series VALUES ('draft-a%2fb')",
                       "check constraint")
    backend.reject_sql("UPDATE rfc.draft_active_generation SET generation_id=" + rfc_generation +
                       ",publication_sequence=1", "foreign key constraint")

    expired = fixture("stage", 0, "expired")
    backend.reject_fixture("Draft source proof expired", "publish", expired, 0)
    fixture("discard", expired)
    old = fixture("stage", 0, "old")
    stale = fixture("stage", 0, "metadata")
    assert int(old) > int(rfc_generation) and int(stale) > int(old)
    with backend.pause_sql("SELECT 'locked' FROM (SELECT pg_advisory_lock(-5::bigint)) AS fence;"):
        backend.reject_fixture("live backup", "discard", stale)
    assert fixture("verify", old) == sql(f"SELECT encode(manifest_digest,'hex') FROM rfc.draft_generations WHERE id={old}")
    backend.reject_fixture("Error:", "verify", rfc_generation)

    # A corrupt stored seal cannot be replayed or treated as another corpus.
    content = sql(f"SELECT encode(manifest_bytes,'hex') FROM rfc.draft_generations WHERE id={old}")
    sql(f"UPDATE rfc.draft_generations SET manifest_bytes=convert_to('[5]', 'UTF8') WHERE id={old}")
    backend.reject_fixture("stored Draft generation manifest differs", "publish", old, 0)
    sql(f"UPDATE rfc.draft_generations SET manifest_bytes=decode('{content}','hex') WHERE id={old}")
    backend.reject_fixture("crash at before_draft_publication_commit", "publish", old, 0,
                           crash="before_draft_publication_commit", code=86)
    assert sql(DRAFT) == "|0" and sql("SELECT count(*) FROM rfc.draft_outbox") == "0"
    backend.reject_fixture("crash at after_draft_publication_commit", "publish", old, 0,
                           crash="after_draft_publication_commit", code=86)
    assert fixture("publish", old, 0) == "1"   # Same committed event, no duplicate.
    assert sql(DRAFT) == f"{old}|1" and sql("SELECT count(*) FROM rfc.draft_outbox") == "1"
    backend.reject_fixture("Draft publication sequence conflict", "publish", stale, 0)
    fixture("discard", stale)
    for variant in ("mismatch", "unreviewed"):
        backend.reject_fixture("quarantined archive evidence", "stage", 1, variant)
    assert sql(DRAFT) == f"{old}|1"
    assert int(sql("SELECT count(*) FROM rfc.draft_checkpoints WHERE kind='quarantine'")) >= 3

    new = fixture("stage", 1, "corrected")
    assert fixture("publish", new, 1) == "2"
    assert bytes(json.loads(fixture("read", old, len(OLD)))) == OLD
    assert bytes(json.loads(fixture("read", new, len(NEW)))) == NEW
    assert sql("SELECT count(*) FROM rfc.draft_corrections") == "1"
    assert fixture("rollback", old, 2) == "3"
    assert sql(DRAFT) == f"{old}|3"
    # Sync cannot update sealed metadata and cannot append after freeze.
    backend.reject_sql(f"SET ROLE rfc_sync; UPDATE rfc.draft_generation_revisions SET active=true WHERE generation_id={old}",
                       "permission denied")
    backend.reject_sql("SELECT pg_advisory_lock(-1); SET ROLE rfc_sync; "
                       f"INSERT INTO rfc.draft_coverage (generation_id,facet,coverage) VALUES ({old},'xml','partial')",
                       "Draft generation membership is sealed")
    backend.reject_sql("""SELECT pg_advisory_lock(-1);
        INSERT INTO rfc.draft_rights_receipts
        SELECT decode(repeat('ee',32),'hex'),artifact,evidence,decision,byte_length,0,byte_length+1
        FROM rfc.draft_rights_receipts LIMIT 1""", "check constraint")

    # A verified checkpoint keeps the old exact bytes through retirement.
    old_digest = sql(f"""SELECT encode(a.digest,'hex') FROM rfc.draft_artifact_versions a
                      JOIN rfc.draft_generation_artifacts m ON m.artifact=a.identity WHERE m.generation_id={old}""")
    sql(f"""
        SELECT pg_advisory_lock(-1);
        INSERT INTO rfc.draft_checkpoints
        SELECT decode(repeat('5a',32),'hex'),m.name,m.revision,m.format,'checkpoint',
               p.https_observation,m.artifact,m.source_proof,clock_timestamp()+interval '1 hour'
        FROM rfc.draft_generation_artifacts m JOIN rfc.draft_source_proofs p ON p.identity=m.source_proof
        WHERE m.generation_id={old}
    """)
    # Expire quarantine leases independently, leaving the explicit checkpoint.
    sql("UPDATE rfc.draft_checkpoints SET expires_at=clock_timestamp()-interval '1 second' WHERE kind='quarantine'")
    for expected in range(3, 8):
        recent = fixture("stage", expected, "metadata")
        assert fixture("publish", recent, expected) == str(expected + 1)
    sql("UPDATE rfc.draft_generations SET retired_at=clock_timestamp()-interval '25 hours' WHERE state='retained'")
    with backend.pin_reader(new, len(NEW)):
        fixture("gc")
        assert sql(f"SELECT state FROM rfc.draft_generations WHERE id={new}") == "retained"
    fixture("gc")
    assert sql(f"SELECT state FROM rfc.draft_generations WHERE id={new}") == "deleted"
    assert sql(f"SELECT state FROM rfc.draft_generations WHERE id={old}") == "deleted"
    assert sql(f"SELECT EXISTS (SELECT FROM rfc.blobs WHERE digest=decode('{old_digest}','hex'))") == "t"
    # A temporary RFC-side observation independently pins the same digest.
    event = "d10d10d1-0d10-4d10-8d10-d10d10d10d10"
    sql(f"""INSERT INTO rfc.control_events (id,observation_digest,observed_at,status)
            VALUES ('{event}',decode('{old_digest}','hex'),clock_timestamp(),'completed')""")
    sql("UPDATE rfc.draft_checkpoints SET expires_at=clock_timestamp()-interval '1 second' WHERE kind='checkpoint'")
    fixture("gc")
    assert sql(f"SELECT EXISTS (SELECT FROM rfc.blobs WHERE digest=decode('{old_digest}','hex'))") == "t"
    sql(f"DELETE FROM rfc.control_events WHERE id='{event}'")
    backend.reject_fixture("crash at after_blob_unlink", "gc", crash="after_blob_unlink", code=86)
    assert sql(f"SELECT EXISTS (SELECT FROM rfc.blob_deletion_queue WHERE digest=decode('{old_digest}','hex'))") == "t"
    fixture("gc")
    assert sql(f"SELECT EXISTS (SELECT FROM rfc.blob_deletion_queue WHERE digest=decode('{old_digest}','hex'))") == "f"
    assert sql(f"SELECT EXISTS (SELECT FROM rfc.blobs WHERE digest=decode('{old_digest}','hex'))") == "f"
    assert sql("SELECT count(*) FROM rfc.draft_corrections") == "1"

    # Point Draft membership at existing RFC bytes, then retire Draft membership.
    shared, = sql("""SELECT encode(d.txt_digest,'hex') FROM rfc.active_generation a
                      JOIN rfc.generation_documents m ON m.generation_id=a.generation_id
                      JOIN rfc.document_versions d ON d.identity=m.document_version
                      WHERE m.rfc_id=2119""").splitlines()
    shared_gen = fixture("stage", 8, "file", f"/mirror/blobs/blake3/{shared[:2]}/{shared}")
    assert fixture("publish", shared_gen, 8) == "9"
    for expected in range(9, 14):
        recent = fixture("stage", expected, "metadata")
        assert fixture("publish", recent, expected) == str(expected + 1)
    sql("UPDATE rfc.draft_generations SET retired_at=clock_timestamp()-interval '25 hours' WHERE state='retained'")
    fixture("gc")
    assert sql(f"SELECT state FROM rfc.draft_generations WHERE id={shared_gen}") == "deleted"
    assert sql(f"SELECT EXISTS (SELECT FROM rfc.blobs WHERE digest=decode('{shared}','hex'))") == "t"
    assert rfc_before[:2] == tuple(sql(query) for query in tuple(INVENTORY.values())[:2])
    assert rfc_before[-1] == sql(RFC_OUTBOX)
    assert sql("SELECT NOT EXISTS (SELECT FROM rfc.generations JOIN rfc.draft_generations USING (id))") == "t"
    last = fixture("stage", 14, "old")
    assert fixture("publish", last, 14) == "15"
    print("Typed keys, private publication, commit replay, read guards, and shared GC passed", flush=True)
    return last


def extract_driver(docker, prefix, work):
    image = f"{prefix}-draft-fixture"
    phase7.phase0.prepare_fixture_image(docker, phase7.ROOT, "phase10-fixture", image)
    container = phase7.phase1.capture([*docker, "create", image])
    target = work / "draft-driver"
    try:
        subprocess.run([*docker, "cp", f"{container}:/rfc-phase10-fixture", str(target)], check=True, timeout=40)
    finally:
        subprocess.run([*docker, "rm", container], check=True, stdout=subprocess.DEVNULL, timeout=20)
    target.chmod(0o755)
    return target


class ComposeBackend:
    def __init__(self, stack, driver):
        self.stack, self.driver = stack, driver
        self.container = f"{stack.name}-draft-fixture"

    def __enter__(self):
        self.stack.capture("run", "--rm", "--detach", "--no-deps", "--name", self.container,
                           "-v", f"{self.driver}:/draft-driver:ro", "--entrypoint", "/bin/sleep",
                           "sync-db-preflight", "1800")
        return self

    def __exit__(self, *error):
        subprocess.run([*self.stack.docker, "rm", "-f", self.container],
                       stdout=subprocess.DEVNULL, check=True, timeout=30)

    def sql(self, query):
        return self.stack.sql("-c", query)

    def command(self, *args, crash=None, pause=None, stdin=False):
        options = []
        for name, value in (("CRASH", crash), ("PAUSE", pause)):
            if value:
                options.extend(("-e", f"RFC_PHASE3_{name}={value}"))
        return [*self.stack.docker, "exec", *(("-i",) if pause or stdin else ()), *options,
                self.container, "/draft-driver", *map(str, args)]

    def fixture(self, *args):
        return phase7.phase1.capture(self.command(*args), env=self.stack.env, timeout=100)

    def reject_fixture(self, message, *args, crash=None, code=None):
        failed(self.command(*args, crash=crash), message, code, env=self.stack.env)

    def reject_sql(self, query, message):
        failed(self.stack.command("exec", "-T", "postgres", *phase7.phase1.SQL_OPTIONS,
                                  "-U", "postgres", "-d", "rfc", "-c", query), message, env=self.stack.env)

    def pin_reader(self, generation, length):
        return paused(self.command("read", generation, length, pause="draft_reader_guarded"),
                      "paused draft_reader_guarded", env=self.stack.env)

    def pause_sql(self, query):
        @contextmanager
        def holding():
            command = self.stack.command("exec", "-T", "postgres", *phase7.phase1.SQL_OPTIONS,
                                         "-U", "postgres", "-d", "rfc")
            with subprocess.Popen(command, env=self.stack.env, stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, text=True) as process:
                try:
                    process.stdin.write(query + "\n")
                    process.stdin.flush()
                    assert select.select([process.stdout], [], [], 15)[0]
                    assert process.stdout.readline().strip() == "locked"
                    yield
                finally:
                    process.stdin.close()
                    process.wait(timeout=15)
        return holding()


def rfc_contract(stack):
    tools, _ = stack.client.rpc("tools/list")
    assert {tool["name"] for tool in tools["tools"]} == {"list", "search", "get", "table", "rg"}
    document, _ = stack.client.rpc("tools/call", name="get", arguments={"id": 2119, "format": "base64"})
    assert not document["isError"], document
    listing, _ = stack.client.rpc("tools/call", name="list", arguments={"limit": 1})
    assert not listing["isError"] and listing["structuredContent"]["next_cursor"]
    return tools, document, listing["structuredContent"]["next_cursor"]


def seed_rfc(seed, archive):
    seed.start()
    phase7.phase1.capture(seed.psql(), env=seed.env, input=source_sql(13))
    phase7.phase1.capture([*seed.psql(), "-v", "online_byte_index=1", "-f", "/migrations/migrate.sql"],
                         env=seed.env)
    assert seed.sql("SELECT max(version) FROM rfc.schema_migrations") == "14"
    seed.prepare_reviews()
    seed.run("up", "-d", "--wait", "fixtures", timeout=80)
    seed.activate(int(seed.reconcile()["generation_id"]), 0)
    seed.activate(int(seed.reconcile()["generation_id"]), 1)
    phase7.phase1.capture(seed.app("sync", "-T", args=("policy", "restrict", "--rfc", "101",
        "--deny", "internal_search", "--reason", "rights_revoked", "--review-ref",
        "phase 10 fixture", "--expect-epoch", "0")), env=seed.env)
    dump(seed.command, seed.env, archive)
    assert seed.sql("SELECT max(version) FROM rfc.schema_migrations") == "14"
    seed.run("stop", "fixtures", "postgres")


def read_backup(stack, report, target, schema_target):
    summary = re.search(
        rf"^Verified backup: (pg19-schema{schema_target}-[0-9TZ]+-[0-9a-f]+)$", report, re.MULTILINE,
    )
    assert summary, report
    target.mkdir()
    with tempfile.TemporaryFile(dir=target) as stream:
        subprocess.run(stack.command("run", "--rm", "--no-deps", "-T", "--entrypoint", "tar", "db-maintenance",
                                     "-cf", "-", "-C", f"/backups/{summary[1]}", "."),
                       env=stack.env, stdout=stream, check=True, timeout=80)
        stream.seek(0)
        with tarfile.open(fileobj=stream) as backup:
            backup.extractall(target, filter="data")
    receipt = json.loads((target / "receipt.json").read_text())
    phase7.phase1.assert_migration_history(receipt["history"], schema_target)
    inventory_version = next(version for schema, version in ((23, 8), (22, 7), (20, 6), (19, 5),
                                                             (17, 4), (16, 3), (15, 2))
                             if schema_target >= schema)
    assert receipt["inventory_version"] == inventory_version, receipt


def clean_restore_mirror(stack):
    stack.run("stop", "test-proxy", SERVE)
    # Empty the disposable bind mount before the host traverses the private restore tree.
    stack.run(*VOLUME_ADMIN, "find /mirror -mindepth 1 -maxdepth 1 -exec rm -rf -- {} +; "
              "chown 0:0 /mirror; chmod 0755 /mirror")


def restore_compose(work, seed, prefix, driver, mixed, last, pending, tools, document, ledger):
    restored = work / f"{work.name}-restore"
    restored.mkdir()
    (restored / "tls").mkdir()
    phase7.phase0.make_leaf(seed.directory / "certs", "localhost", restored / "tls")
    with phase7.deployment(restored, seed, prefix, label_prefix="d10-restore-") as stack:
        stack.env["RFC_MIRROR_DIR"] = str(mixed / "mirror")
        try:
            stack.provision(migrate=False, restore_schema=stack.storage_schema_version())
            stack.run(*VOLUME_ADMIN, "find /mirror -type d -exec chmod 0755 {} +; "
                      "find /mirror -type f -exec chmod 0444 {} +; chown -R 10002:10002 /mirror")
            stack.restore(mixed / "corpus.dump")
            # Simulate a logical restore with an allocator behind the Draft IDs.
            stack.sql("-c", "SELECT setval('rfc.generations_id_seq',1,false)")
            stack.sql("-f", "/migrations/restore-drafts.sql")
            assert stack.sql("-c", "SELECT rights_epoch FROM rfc.policy_state") == "2"
            assert stack.sql("-c", "SELECT count(*) FROM rfc.draft_restrictions") == "1"
            with ComposeBackend(stack, driver) as backend:
                subprocess.run(backend.command("acquisition", "replay-ledger", "3", stdin=True),
                               input=ledger, text=True, check=True, timeout=25, env=stack.env)
                assert json.loads(backend.fixture("acquisition", "export-ledger")) == json.loads(ledger)
            stack.open(SERVE, "test-proxy")
            assert rfc_contract(stack)[:2] == (tools, document)
            assert stack.sql("-c", DRAFT) == f"{last}|15"
            with ComposeBackend(stack, driver) as backend:
                assert bytes(json.loads(backend.fixture("read", last, len(OLD)))) == OLD
                assert backend.fixture("publish", pending, 15) == "16"
                allocated = backend.fixture("stage", 16, "metadata")
                assert int(allocated) > int(pending)
        finally:
            clean_restore_mirror(stack)


def open_schema14_compose(stack):
    overlay = stack.work / "schema14-serve.yml"
    overlay.write_text(f"""services:
  {SERVE}:
    environment:
      RFC_MIRROR_LAYOUT: !reset null
    volumes: !override
      - type: volume
        source: mirror
        target: /mirror
        read_only: true
        volume: {{nocopy: true}}
""")
    phase7.phase5.run(stack.command("up", "-d", "--no-deps", "--wait", SERVE, "test-proxy", extra=overlay),
                      env=stack.env, timeout=120)
    port = int(stack.capture("port", "test-proxy", "8443").rsplit(":", 1)[1])
    stack.client = phase7.phase5.Client(port, stack.ca)


def restore_legacy_compose(work, seed, prefix, image, archive, legacy, baseline):
    case = work / f"{work.name}-downgrade"
    case.mkdir()
    (case / "tls").mkdir()
    phase7.phase0.make_leaf(seed.directory / "certs", "localhost", case / "tls")
    with phase7.deployment(case, seed, prefix, label_prefix="d10-downgrade-") as stack:
        stack.env["RFC_MIRROR_DIR"] = str(legacy)
        stack.env["RFC_SERVE_IMAGE"] = image
        try:
            stack.provision(migrate=False)
            stack.run(*VOLUME_ADMIN, "chown -R 10002:10002 /mirror")
            stack.restore(archive)
            assert stack.sql("-c", HISTORY).splitlines() == list(map(str, range(1, 15)))
            assert stack.sql("-c", "SELECT to_regclass('rfc.draft_generations') IS NULL") == "t"
            open_schema14_compose(stack)
            assert rfc_contract(stack)[:2] == baseline, "restored schema 14 contract differs from its baseline"
        finally:
            clean_restore_mirror(stack)
    print("Restored the pre-upgrade pair with the schema-14 Serve image", flush=True)


def compose(work, seed, prefix, driver, archive, legacy_image=None):
    if legacy_image:
        legacy = work / "legacy-mirror"
        legacy.mkdir()
        for directory in ("blobs", "generation-locks"):
            shutil.copytree(seed.directory / "mirror" / directory, legacy / directory)
    fresh = work / f"{work.name}-fresh"
    fresh.mkdir()
    with phase7.deployment(fresh, seed, prefix, label_prefix="d10-fresh-") as stack:
        mirror = fresh / "empty-mirror"
        mirror.mkdir()
        stack.env["RFC_MIRROR_DIR"] = str(mirror)
        stack.provision()
        assert stack.sql("-c", DRAFT) == "|0"
    upgraded = work / f"{work.name}-upgraded"
    upgraded.mkdir()
    (upgraded / "tls").mkdir()
    phase7.phase0.make_leaf(seed.directory / "certs", "localhost", upgraded / "tls")
    with phase7.deployment(upgraded, seed, prefix, label_prefix="d10-upgrade-") as stack:
        stack.provision(migrate=False)
        stack.restore(archive)
        # Failure must be transactional and leave the old state restartable.
        before = stack.sql("-c", INVENTORY["pointer"])
        stack.sql("-c", "CREATE TABLE rfc.draft_series (collision boolean)")
        stack.run("stop", "postgres")
        failed(stack.command("run", "--rm", "--no-deps", "db-maintenance"), "already exists", env=stack.env)
        stack.run("up", "-d", "--no-deps", "--wait", "postgres", timeout=100)
        assert stack.sql("-c", HISTORY).splitlines() == list(map(str, range(1, 15)))
        assert stack.sql("-c", INVENTORY["pointer"]) == before
        stack.sql("-c", "DROP TABLE rfc.draft_series")
        if legacy_image:
            current_image = stack.env["RFC_SERVE_IMAGE"]
            stack.env["RFC_SERVE_IMAGE"] = legacy_image
            open_schema14_compose(stack)
            legacy_baseline = rfc_contract(stack)[:2]
            stack.run("stop", "test-proxy", SERVE)
            stack.env["RFC_SERVE_IMAGE"] = current_image
        # Same binary reads the exact old generations before the maintenance cutover.
        open_schema14_compose(stack)
        tools, document, cursor = rfc_contract(stack)
        if legacy_image:
            assert legacy_baseline[1]["structuredContent"]["original"] == document["structuredContent"]["original"]
        stack.run("stop", "test-proxy", FEED, SYNC, SERVE, "postgres")
        stack.open(SERVE, "test-proxy")
        upgraded_tools, upgraded_document, _ = rfc_contract(stack)
        assert (upgraded_tools, upgraded_document) == (tools, document)
        result, _ = stack.client.rpc("tools/call", name="list", arguments={"limit": 1, "cursor": cursor})
        assert not result["isError"], result
        assert stack.sql("-c", "SELECT rights_epoch FROM rfc.policy_state") == "1"
        assert stack.sql("-c", INVENTORY["readable"]).splitlines() == ["1", "2"]
        retained = json.loads(stack.capture("run", "--rm", "--no-deps", "-T", "-v",
            f"{work / 'publication-driver'}:/fixture-driver:ro", "--entrypoint", "/fixture-driver",
            "serve-db-preflight", "read", "1"))
        assert str(retained["generation"]) == "1" and retained["body"]
        with ComposeBackend(stack, driver) as backend:
            last = lifecycle(backend)
            pending = backend.fixture("stage", 15, "metadata")
            backend.fixture("acquisition", "confirm-removal", REMOVAL_FIXTURE, REMOVAL_REFERENCE, 1)
        assert rfc_contract(stack)[:2] == (tools, document)
        schema_target = stack.storage_schema_version()
        stack.run("stop", "test-proxy", SERVE)
        stack.sql("-c", "CREATE ROLE phase10_unexpected")
        stack.run("stop", "postgres")
        receipts = ("run", "--rm", "--no-deps", "--entrypoint", "/bin/sh", "db-maintenance",
                    "-ec", "find /backups -type f -name receipt.json | sort")
        prior_receipts = stack.capture(*receipts)
        assert prior_receipts, "the schema 14 upgrade did not leave a verified receipt"
        backup = stack.command("run", "--rm", "--no-deps", "db-maintenance", "--backup-only")
        failed(backup, "unexpected PostgreSQL roles", env=stack.env)
        stack.run("up", "-d", "--no-deps", "--wait", "postgres", timeout=100)
        stack.sql("-c", "DROP ROLE phase10_unexpected")
        stack.run("stop", "postgres")
        stack.run(*VOLUME_ADMIN, "ln /mirror/generation-locks/1 /mirror/phase10-unaccounted-fence")
        try:
            failed(backup, "invalid generation fence link count 1", env=stack.env)
        finally:
            stack.run(*VOLUME_ADMIN, "rm /mirror/phase10-unaccounted-fence")
        assert stack.capture(*receipts) == prior_receipts
        report = stack.capture("run", "--rm", "--no-deps", "db-maintenance", "--backup-only", timeout=150)
        mixed = work / "mixed-backup"
        read_backup(stack, report, mixed, schema_target)
        stack.run("up", "-d", "--no-deps", "--wait", "postgres", timeout=100)
        with ComposeBackend(stack, driver) as backend:
            backend.fixture("acquisition", "confirm-removal", NEWER_REMOVAL_FIXTURE, REMOVAL_REFERENCE, 2)
            ledger = backend.fixture("acquisition", "export-ledger")
    restore_compose(work, seed, prefix, driver, mixed, last, pending, tools, document, ledger)
    if legacy_image:
        restore_legacy_compose(work, seed, prefix, legacy_image, archive, legacy, legacy_baseline)
    print("Verified maintenance window, paired mixed-corpus backup/restore, and RFC MCP parity", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", default="rootless")
    parser.add_argument("--image-prefix", required=True)
    parser.add_argument("--minikube-profile")
    parser.add_argument("--schema14-serve-image", help="pre-change Serve image for the paired downgrade rehearsal")
    args = parser.parse_args()
    if not __debug__:
        parser.error("this probe requires assertions")
    docker = ["docker", "--context", args.context]
    if args.schema14_serve_image:
        version = phase7.phase1.capture([*docker, "run", "--rm", "--network", "none",
                                          args.schema14_serve_image, "--storage-schema-version"])
        if version != "14":
            parser.error("the downgrade rehearsal requires an image that targets schema 14")
    with tempfile.TemporaryDirectory(prefix="rfc-phase10-", dir="/tmp") as directory:
        work = Path(directory)
        driver = extract_driver(docker, args.image_prefix, work)
        seed = prepare_seed(work, args.image_prefix, docker)
        archive = work / "schema14.dump"
        try:
            seed_rfc(seed, archive)
            if args.minikube_profile:
                from minikube_matrix import minikube
                minikube(args, work, seed, driver, archive)
            else:
                compose(work, seed, args.image_prefix, driver, archive, args.schema14_serve_image)
        finally:
            seed.close()
