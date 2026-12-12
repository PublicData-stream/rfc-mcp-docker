#!/usr/bin/env python3
"""Exercise a populated schema 18 upgrade and Draft outbox recovery in Compose."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase10"))
from phase10_matrix import (  # noqa: E402
    ComposeBackend, DRAFT, HISTORY, INVENTORY, NEWER_REMOVAL_FIXTURE, OLD, VOLUME_ADMIN,
    clean_restore_mirror,
    REMOVAL_FIXTURE, REMOVAL_REFERENCE, SERVE, SYNC, dump, extract_driver, failed,
    phase7, prepare_seed, read_backup, rfc_contract, seed_rfc, source_sql,
)


def wait_for(test, description, seconds=55):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if test():
            return
        time.sleep(0.5)
    raise AssertionError(description)


def spool_python(stack):
    return [*stack.docker, "run", "--rm", "--network", "none", "--user", "10002:10002",
            "--read-only", "--cap-drop", "ALL", "-v", f"{stack.spool}:/spool",
            "--entrypoint", "python3", f"{stack.prefix}-fixtures", "-B", "-c"
    ]


def check_disk_reserve(stack, sql):
    initial = stack.ingestion.read_text()
    enabled = initial.replace("enabled = false", "enabled = true").replace(
        "sample_revisions = []", 'sample_revisions = ["draft-test-disk-pressure-00"]\n'
        'inspection_review_ref = "Phase 14 disposable capacity fixture"',
    )
    assert enabled != initial
    def configure(content):
        replacement = stack.ingestion.with_suffix(".next")
        replacement.write_text(content)
        replacement.chmod(0o444)
        replacement.replace(stack.ingestion)

    fill = """
import os
root = "/spool"
stats = os.statvfs(root)
available = stats.f_bavail * stats.f_frsize
reserve = (4096 + 640 + 4) * 1024**2
assert 0 < available - reserve < 512 * 1024**2, available
with open(root + "/phase14-fill", "wb") as fill:
    os.posix_fallocate(fill.fileno(), 0, available - reserve)
"""
    offline = spool_python(stack)
    subprocess.run([*offline, fill], check=True, timeout=35)
    try:
        configure(enabled)
        # Keep the RFC queue in a durable retry window without contacting upstream.
        sql("UPDATE rfc.sync_jobs SET next_attempt_at=clock_timestamp()+interval '5 minutes' "
            "WHERE state IN ('pending','running')")
        if sql("SELECT count(*) FROM rfc.sync_jobs WHERE state IN ('pending','running')") == "0":
            sql("INSERT INTO rfc.sync_jobs(next_attempt_at) VALUES(clock_timestamp()+interval '5 minutes')")
        stack.run("up", "-d", "--no-deps", "--force-recreate", SYNC)
        wait_for(lambda: "draft_work_deferred" in stack.capture("logs", "--no-color", SYNC)
                 and "capacity_deferred" in stack.capture("logs", "--no-color", SYNC),
                 "Draft work did not defer while RFC spool reserve remained available")
        assert sql("SELECT count(*) FROM rfc.draft_acquisition_windows") == "0"
    finally:
        stack.run("stop", SYNC)
        configure(initial)
        subprocess.run([*offline, "from pathlib import Path; Path('/spool/phase14-fill').unlink()"],
                       check=True, timeout=35)


def check_staging_enospc(stack, sql, driver, backend, sequence):
    fill = """
import errno
import os
from pathlib import Path
root = Path("/spool")
(root / "blobs/blake3").mkdir(parents=True, mode=0o755)
for name in ("staging", "quarantine"):
    (root / name).mkdir(mode=0o700)
stats = os.statvfs(root)
block = stats.f_frsize
with (root / "phase14-fill").open("wb") as file:
    offset = stats.f_bavail * block - 1024**2
    os.posix_fallocate(file.fileno(), 0, offset)
    while True:
        try:
            os.posix_fallocate(file.fileno(), offset, block)
        except OSError as error:
            if error.errno != errno.ENOSPC:
                raise
            break
        offset += block
"""
    cleanup = """
import shutil
from pathlib import Path
root = Path("/spool")
(root / "phase14-fill").unlink(missing_ok=True)
for name in ("blobs", "staging", "quarantine"):
    if (root / name).exists():
        shutil.rmtree(root / name)
"""
    before = (sql(DRAFT), sql("SELECT count(*) FROM rfc.draft_generations"))
    offline = spool_python(stack)
    try:
        subprocess.run([*offline, fill], check=True, timeout=35)
        failed(stack.command("run", "--rm", "--no-deps", "-T",
                             "-v", f"{stack.spool}:/mirror", "-v", f"{driver}:/draft-driver:ro",
                             "--entrypoint", "/draft-driver", "sync-db-preflight", "stage", str(sequence), "corrected"),
               "No space left on device", env=stack.env)
        assert (sql(DRAFT), sql("SELECT count(*) FROM rfc.draft_generations")) == before
    finally:
        subprocess.run([*offline, cleanup], check=True, timeout=35)
    ready = backend.fixture("stage", sequence, "corrected")
    assert sql(f"SELECT state FROM rfc.draft_generations WHERE id={ready}") == "ready"
    backend.fixture("discard", ready)
    print("Draft staging rolled back on ENOSPC and succeeded on the normal mirror", flush=True)


def exercise(work, seed, archive, driver, prefix):
    case = work / f"{work.name}-schema18"
    (case / "tls").mkdir(parents=True)
    phase7.phase0.make_leaf(seed.directory / "certs", "localhost", case / "tls")
    with phase7.deployment(case, seed, prefix, label_prefix="d14-") as stack:
        target = stack.storage_schema_version()
        assert target >= 19
        stack.provision(migrate=False)
        stack.restore(archive)
        stack.capture("exec", "-T", "postgres", *phase7.phase1.SQL_OPTIONS, "-U", "postgres",
                      "-d", "rfc", input=source_sql(18))
        sql = lambda query: stack.sql("-c", query)
        pointer = sql(INVENTORY["pointer"])
        assert sql("SELECT max(version) FROM rfc.schema_migrations") == "18"
        with ComposeBackend(stack, driver) as backend:
            first = backend.fixture("stage", 0, "old")
            assert backend.fixture("publish", first, 0) == "1"
            second = backend.fixture("stage", 1, "corrected")
            assert backend.fixture("publish", second, 1) == "2"
            ready = backend.fixture("stage", 2, "metadata")
            backend.fixture("acquisition", "confirm-removal", REMOVAL_FIXTURE, REMOVAL_REFERENCE, 1)
        sql(f"""
            SELECT pg_advisory_lock(-1);
            INSERT INTO rfc.draft_checkpoints
            SELECT decode(repeat('5a',32),'hex'),m.name,m.revision,m.format,'checkpoint',
                   p.https_observation,m.artifact,m.source_proof,clock_timestamp()+interval '1 hour'
            FROM rfc.draft_generation_artifacts m JOIN rfc.draft_source_proofs p ON p.identity=m.source_proof
            WHERE m.generation_id={first}
        """)
        journal = ("SELECT publication_sequence,encode(event_identity,'hex'),generation_id,action "
                   "FROM rfc.draft_outbox ORDER BY publication_sequence")
        events = sql(journal)
        assert len(events.splitlines()) == 2

        sql("ALTER TABLE rfc.draft_outbox ADD COLUMN attempts integer")
        stack.run("stop", "postgres")
        failed(stack.command("run", "--rm", "--no-deps", "db-maintenance"), "already exists", env=stack.env)
        stack.run("up", "-d", "--no-deps", "--wait", "postgres")
        assert sql(HISTORY).splitlines() == list(map(str, range(1, 19)))
        assert sql(DRAFT) == f"{second}|2" and sql(journal) == events
        sql("ALTER TABLE rfc.draft_outbox DROP COLUMN attempts")
        stack.run("stop", "postgres")
        backup_log = stack.capture("run", "--rm", "--no-deps", "db-maintenance", timeout=175)
        backup = work / "schema18-backup"
        read_backup(stack, backup_log, backup, 18)
        stack.open(SERVE, "test-proxy")
        tools, document, cursor = rfc_contract(stack)
        assert sql(HISTORY).splitlines() == list(map(str, range(1, target + 1)))
        assert sql(DRAFT) == f"{second}|2" and sql(journal) == events
        assert sql(f"SELECT state FROM rfc.draft_generations WHERE id={ready}") == "ready"
        assert sql("SELECT count(*) FROM rfc.draft_checkpoints") == "1"
        assert sql("SELECT rights_epoch FROM rfc.policy_state") == "2"
        assert sql("SELECT has_table_privilege('rfc_serve','rfc.draft_outbox','SELECT')") == "f"
        assert sql(f"SET ROLE rfc_serve; SELECT rfc.observe_draft_publication(2,{second},"
                   "decode(repeat('00',32),'hex'),'publish')") == "conflict"
        assert sql("SELECT has_column_privilege('rfc_sync','rfc.draft_outbox','event_identity','UPDATE')") == "f"

        # A stopped receiver leaves durable attempts and publishes no new generation.
        stack.run("stop", SERVE)
        sql("INSERT INTO rfc.sync_jobs(next_attempt_at) VALUES(clock_timestamp()+interval '5 minutes')")
        stack.run("up", "-d", "--no-deps", SYNC)
        wait_for(lambda: sql("SELECT max(attempts)>0 FROM rfc.draft_outbox") == "t",
                 "Draft sender did not reserve a retry")
        assert sql("SELECT count(*) FROM rfc.draft_outbox WHERE delivered_at IS NOT NULL") == "0"
        stack.open(SERVE, "test-proxy")
        sql("UPDATE rfc.draft_outbox SET next_attempt_at=clock_timestamp() WHERE delivered_at IS NULL")
        wait_for(lambda: sql("SELECT count(*) FROM rfc.draft_outbox WHERE delivered_at IS NULL") == "0",
                 "historical events did not replay")
        assert sql("SELECT outcome FROM rfc.draft_outbox ORDER BY publication_sequence") == "superseded\nobserved"
        # Replay the durable state left by a sender that lost its acknowledgment.
        attempts = int(sql("SELECT attempts FROM rfc.draft_outbox WHERE publication_sequence=2"))
        sql("UPDATE rfc.draft_outbox SET delivered_at=NULL,outcome=NULL,next_attempt_at=clock_timestamp() "
            "WHERE publication_sequence=2")
        wait_for(lambda: sql("SELECT outcome FROM rfc.draft_outbox WHERE publication_sequence=2") == "observed",
                 "a repeated Draft event was not acknowledged")
        assert int(sql("SELECT attempts FROM rfc.draft_outbox WHERE publication_sequence=2")) > attempts
        assert sql(journal) == events and sql(INVENTORY["pointer"]) == pointer
        assert rfc_contract(stack)[:2] == (tools, document)
        continuation, _ = stack.client.rpc("tools/call", name="list", arguments={"limit": 1, "cursor": cursor})
        assert not continuation["isError"], continuation
        report = json.loads(stack.capture("exec", "-T", SYNC, "rfc-mcp-docker-sync", "status", "--json"))
        assert report["database"]["data"]["draft"]["publication_sequence"] == 2
        assert report["database"]["data"]["draft"]["pending_notifications"] == 0

        # Terminate just the leader session and require a new owner without moving RFC or Draft state.
        leader = ("SELECT pid FROM pg_locks WHERE locktype='advisory' AND classid=4294967295::oid "
                  "AND objid=4294967293::oid AND objsubid=1 AND granted")
        prior = sql(leader)
        assert prior.isdecimal()
        assert sql(f"SELECT pg_terminate_backend({prior})") == "t"
        wait_for(lambda: sql(leader) not in ("", prior), "Sync did not reacquire its leader lock")
        assert rfc_contract(stack)[:2] == (tools, document)

        stack.run("stop", SYNC)
        check_disk_reserve(stack, sql)
        with ComposeBackend(stack, driver) as backend:
            check_staging_enospc(stack, sql, driver, backend, 2)
            with backend.pause_sql("SELECT 'locked' FROM (SELECT pg_advisory_lock(-1::bigint)) AS fence;"):
                backend.reject_fixture("another synchronization holds the corpus lock", "rollback", first, 2)
                assert sql(DRAFT) == f"{second}|2"
            assert backend.fixture("rollback", first, 2) == "3"
            assert bytes(json.loads(backend.fixture("read", first, len(OLD)))) == OLD
            backend.fixture("acquisition", "confirm-removal", NEWER_REMOVAL_FIXTURE, REMOVAL_REFERENCE, 2)
            ledger = backend.fixture("acquisition", "export-ledger")
        stack.run("up", "-d", "--no-deps", "--force-recreate", SYNC)
        try:
            wait_for(lambda: sql("SELECT outcome FROM rfc.draft_outbox WHERE publication_sequence=3 "
                                 "AND action='rollback'") == "observed",
                     "the Draft rollback was not acknowledged")
            assert sql(INVENTORY["pointer"]) == pointer and sql(DRAFT) == f"{first}|3"
        finally:
            stack.run("stop", SYNC)

    # Restore and upgrade the pair offline before replaying the current ledger.
    restore_case = work / f"{work.name}-restored"
    (restore_case / "tls").mkdir(parents=True)
    phase7.phase0.make_leaf(seed.directory / "certs", "localhost", restore_case / "tls")
    with phase7.deployment(restore_case, seed, prefix, label_prefix="d14-restore-") as stack:
        stack.env["RFC_MIRROR_DIR"] = str(backup / "mirror")
        try:
            stack.provision(migrate=False)
            stack.run(*VOLUME_ADMIN, "find /mirror -type d -exec chmod 0755 {} +; "
                      "find /mirror -type f -exec chmod 0444 {} +; chown -R 10002:10002 /mirror")
            stack.restore(backup / "corpus.dump")
            stack.sql("-f", "/migrations/restore-drafts.sql")
            assert stack.sql("-c", HISTORY).splitlines() == list(map(str, range(1, 19)))
            assert stack.sql("-c", INVENTORY["pointer"]) == pointer
            assert stack.sql("-c", DRAFT) == f"{second}|2"
            assert stack.sql("-c", journal) == events
            assert stack.sql("-c", "SELECT rights_epoch FROM rfc.policy_state") == "2"
            stack.run("stop", "postgres")
            stack.run("up", "-d", "--wait", "postgres", timeout=180)
            assert stack.sql("-c", HISTORY).splitlines() == list(map(str, range(1, target + 1)))
            assert stack.sql("-c", "SELECT rights_epoch FROM rfc.policy_state") == "2"
            with ComposeBackend(stack, driver) as backend:
                subprocess.run(backend.command("acquisition", "replay-ledger", "3", stdin=True),
                               input=ledger, text=True, check=True, timeout=30, env=stack.env)
                assert json.loads(backend.fixture("acquisition", "export-ledger")) == json.loads(ledger)
            stack.open(SERVE, "test-proxy")
            assert rfc_contract(stack)[:2] == (tools, document)
            assert stack.sql("-c", DRAFT) == f"{second}|2"
            assert stack.sql("-c", journal) == events
        finally:
            clean_restore_mirror(stack)
    print("Phase 14 preserved both corpora through migration retry, outbox replay, leader loss, and paired restore.",
          flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", default="rootless")
    parser.add_argument("--image-prefix", required=True)
    args = parser.parse_args()
    docker = ["docker", "--context", args.context]
    with tempfile.TemporaryDirectory(prefix="rfc-phase14-", dir="/tmp") as directory:
        work = Path(directory)
        driver = extract_driver(docker, args.image_prefix, work)
        seed = prepare_seed(work, args.image_prefix, docker)
        try:
            archive = work / "schema14.dump"
            seed_rfc(seed, archive)
            exercise(work, seed, archive, driver, args.image_prefix)
        finally:
            seed.close()


if __name__ == "__main__":
    main()
