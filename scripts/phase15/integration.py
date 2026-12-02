#!/usr/bin/env python3
"""Replay private archive backfill, review, and promotion with synthetic sources."""

import argparse
import base64
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/phase11"))
spec = importlib.util.spec_from_file_location("draft_sources", ROOT / "scripts/phase11/integration.py")
sources = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sources)
spec = importlib.util.spec_from_file_location("draft_wire", ROOT / "scripts/phase13/integration.py")
wire = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wire)

REVISIONS = [f"draft-test-phase-fifteen-series-{index}-00" for index in range(6)]
FIRST = REVISIONS[0]
def original(revision):
    return b"\r\n " + revision.encode() + b"\r\n\x0c\xff\n"


def prepare(project):
    sources.PHASE2.prepare(project)
    sources.prepare_drafts(project.source)
    for transport in ("draft-https", "draft-rsync"):
        folder = project.source / transport
        for path in folder.iterdir():
            path.unlink()
        for revision in REVISIONS:
            (folder / f"{revision}.txt").write_bytes(original(revision))
        (folder / "draft-test-unmapped-OTHER-01.txt").write_bytes(b"unmapped historical fixture\n")
    docs, events = [], []
    for index, revision in enumerate(REVISIONS, 1):
        uri = f"/api/v1/doc/document/{index}/"
        docs.append({"id": index, "name": revision[:-3], "rev": "00", "resource_uri": uri})
        events.append({"id": index, "doc": uri, "rev": "00", "type": "new_revision",
                       "time": "2026-01-01T00:00:00Z"})
    docs[0]["rev"] = "01"
    events.append({"id": len(events) + 1, "doc": docs[0]["resource_uri"], "rev": "01",
                   "type": "new_revision", "time": "2026-01-02T00:00:00Z"})
    (project.source / "draft-tracker.json").write_text(json.dumps({
        "document": docs, "docevent": events, "state": [], "relateddocument": [],
    }))


def volume_admin(project, script, **streams):
    subprocess.run(
        project.command("run", "--rm", "--no-deps", "-T", "volume-admin", script),
        env=project.env, check=True, timeout=60, **streams,
    )


def paired_restore(project, directory, driver, prefix, generation, ledger):
    started = time.monotonic()
    restored = directory / f"{directory.name}-restore"
    restored.mkdir()
    target = sources.PHASE2.Project(restored / restored.name, driver, prefix, project.docker)
    try:
        target.start()
        with (directory / "archive-mirror.tar").open("rb") as mirror:
            volume_admin(target, "tar -xf - -C /mirror", stdin=mirror)
        with (directory / "archive.dump").open("rb") as database:
            subprocess.run(target.command("exec", "-T", "postgres", "pg_restore",
                                          "--exit-on-error", "-U", "postgres", "-d", "rfc"),
                           env=target.env, check=True, stdin=database, timeout=55)
        target.sql("SELECT 1")
        assert target.sql("SELECT generation_id FROM rfc.draft_active_generation") == generation
        assert target.sql("SELECT count(*) FROM rfc.draft_public_revisions") == "1"
        assert target.sql(
            "SELECT bool_and(receipt=rfc.draft_archive_batch_digest(generation_id,members,selection)) "
            "FROM rfc.draft_archive_batches"
        ) == "t"
        subprocess.run(target.app("sync", "-T", args=("draft", "replay-ledger", "1")),
                       env=target.env, input=ledger, check=True, text=True, timeout=45)
        assert target.sql("SELECT rights_epoch FROM rfc.policy_state") == "1"
        assert target.sql("SELECT count(*) FROM rfc.draft_public_revisions") == "0"
        print("Phase 15 restored a paired archive and replayed a newer denial "
              f"in {time.monotonic() - started:.3f} seconds", flush=True)
    finally:
        target.close()


def replay(project, driver, volume, work, prefix):
    def invoke(*args, fixture=False, crash=None, payload=None, expected=0):
        options = ["-T", "-v", f"{volume}:/rfc-https-spool"]
        if fixture:
            options += ["-v", f"{driver}:/draft-driver:ro", "--entrypoint", "/draft-driver"]
        if crash:
            options += ["-e", f"RFC_PHASE3_CRASH={crash}"]
        result = subprocess.run(project.app("sync", *options, args=args), env=project.env, text=True,
                                input=payload, capture_output=True, timeout=125)
        assert result.returncode == expected, (args, result.stdout, result.stderr)
        return result.stdout

    def step(**kwargs):
        return invoke("acquire-draft-archive", fixture=True, **kwargs)

    def status():
        return json.loads(invoke("draft", "status", "--json"))["archive"]

    def review():
        for row in status()["review_queue"]:
            invoke("draft", "archive", "review-gap", row["item"], row["outcome"]["review_evidence"],
                   "synthetic fixture coverage exclusion")

    invoke("draft", "archive", "pause")
    step()
    assert status()["generation_id"] is None
    invoke("draft", "archive", "resume")
    step()
    opening = status()
    assert opening["backlog"] == len(REVISIONS) and opening["state"] == "building", opening
    generation = str(opening["generation_id"])

    step(crash="draft_acquisition_artifact_committed", expected=86)
    checkpoint = status()
    assert checkpoint["batch"], checkpoint
    step()
    assert status()["budget"] == checkpoint["budget"], "resuming charged a second batch reservation"
    assert int(project.sql("SELECT count(*) FROM rfc.draft_archive_batches")) == 1

    # Review observed bytes and metadata through the deployed private CLI.
    report = json.loads(invoke("policy", "explain", "--draft", FIRST))
    obs = report["observation"]
    artifact = obs["artifacts"]["txt"]
    assert artifact["outcome"] == "verified", artifact
    license = {"family": "fixture", "version": "1", "section": "synthetic",
               "url": "https://example.invalid/fixture"}
    approval = {
        "revision": FIRST, "format": "txt", "digest": artifact["https_digest"],
        "byte_length": len(original(FIRST)), "evidence": obs["evidence"],
        "registry": report["registry"], "classifier": report["classifier"],
        "review_ref": "Phase 15 synthetic original",
        "operations": ["full_reproduction", "pagination", "excerpt", "internal_search", "retention", "metadata"],
        "license": license, "attribution": "Phase 15 fixture",
        "notices": [{"category": "fixture", "start_byte": 0, "end_byte": 2}],
        "quotes": [{"start": 0, "end": len(original(FIRST)), "license": license, "legend": None}],
    }
    invoke("policy", "approve", "--draft", FIRST, payload=json.dumps(approval))
    invoke("policy", "approve-metadata", "--draft", FIRST, "--evidence",
           report["metadata_evidence"], "--review-ref", "Phase 15 synthetic metadata")
    invoke("draft", "archive", "retry", FIRST)
    for _ in range(5):
        if status()["backlog"] == 0:
            break
        step()
    finished = status()
    assert finished["backlog"] == 0 and finished["needs_review"] == len(REVISIONS) + 1, finished
    assert int(project.sql("SELECT count(*) FROM rfc.draft_archive_batches")) >= 2
    assert project.sql(
        "SELECT (outcome->'txt'->>'outcome') || '|' || (outcome->'xml'->>'outcome') "
        "FROM rfc.draft_archive_work WHERE item='draft-test-phase-fifteen-series-0-01'"
    ) == "absent|absent"
    step()
    assert status()["state"] == "building"
    started = time.monotonic()
    gc = json.loads(invoke("draft", "gc"))
    assert gc["abandoned_candidates"] == 0, gc
    print(f"Phase 15 archive GC completed in {time.monotonic() - started:.3f} seconds", flush=True)
    assert status()["state"] == "building"
    assert project.sql("SELECT count(*) FROM rfc.draft_generation_artifacts") == "1"
    review()
    # A vanished unmapped filename keeps its own review record.
    unmapped = project.source / "draft-rsync/draft-test-unmapped-OTHER-01.txt"
    unmapped.unlink()
    step()
    assert status()["state"] == "building" and status()["needs_review"] == 1
    assert status()["review_queue"][0]["outcome"]["class"] == "unmapped_absent"
    review()
    step()
    ready = status()
    assert ready["state"] == "ready" and ready["summary"]["items"] == len(REVISIONS) + 2, ready
    assert project.sql("SELECT manifest_format FROM rfc.draft_generations") == "9"
    stale = invoke("draft", "publish", generation, "--expect-sequence", "1", expected=1)
    assert stale == ""
    invoke("draft", "publish", generation, "--expect-sequence", "0")
    invoke("draft", "publish", generation, "--expect-sequence", "0")
    assert project.sql("SELECT count(*) FROM rfc.draft_public_revisions") == "1"
    assert project.sql("SELECT count(*) FROM rfc.draft_public_artifacts") == "1"
    assert project.sql("SELECT publication_sequence FROM rfc.active_generation") == "0"
    assert project.sql("SELECT publication_sequence FROM rfc.draft_active_generation") == "1"
    assert project.sql("SELECT has_table_privilege('rfc_serve','rfc.draft_archive_work','SELECT')") == "f"
    assert status()["state"] == "published"
    client = project.start_mcp()
    for _ in range(25):
        if project.admin("/live").returncode == 0:
            break
        time.sleep(0.2)
    tools = client.rpc("tools/list")[0]["tools"]
    assert [row["name"] for row in tools[5:]] == wire.NAMES, tools
    result = client.rpc("tools/call", name="draft_get", arguments={"id": FIRST})[0]
    assert not result["isError"], result
    delivery = result["structuredContent"]["delivery"]
    assert base64.b64decode(delivery["original"]["content_base64"]) == original(FIRST), result
    print("Phase 15 passed multi-batch recovery, reviewed gaps, inventory drift, and archive promotion", flush=True)

    # Pair the pre-denial database dump with its canonical mirror and then
    # replay the independently exported ledger in a different Compose project.
    with (work / "archive.dump").open("wb") as database:
        subprocess.run(project.command("exec", "-T", "postgres", "pg_dump", "-Fc", "--schema=rfc",
                                       "-U", "postgres", "-d", "rfc"),
                       env=project.env, check=True, stdout=database, timeout=45)
    with (work / "archive-mirror.tar").open("wb") as mirror:
        volume_admin(project, "tar -cf - -C /mirror .", stdout=mirror)
    invoke("policy", "restrict", "--draft", FIRST, "--deny", "metadata", "--reason", "rights_revoked",
           "--review-ref", "Phase 15 synthetic denial", "--expect-epoch", "0")
    ledger = invoke("draft", "export-ledger")
    paired_restore(project, work, driver, prefix, generation, ledger)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", default="rootless")
    parser.add_argument("--image-prefix", required=True)
    args = parser.parse_args()
    docker = ["docker", "--context", args.context]
    with tempfile.TemporaryDirectory(prefix="rfc-phase15-", dir="/tmp") as directory:
        work = Path(directory)
        driver = sources.extract_driver(docker, args.image_prefix, work)
        project = wire.project(work, driver, args.image_prefix, docker)
        serve = work / "serve.toml"
        serve.chmod(0o644)
        serve.write_text("[draft]\nexpose = true\n")
        serve.chmod(0o444)
        volume = f"{work.name}-spool"
        try:
            prepare(project)
            project.start()
            sources.PHASE2.migrate_to_historical_schema(project, 19)
            project.sql("INSERT INTO rfc.draft_acquisition_windows VALUES (1,'{\"revisions\":[]}')")
            project.migrate()
            assert project.sql("SELECT count(*) FROM rfc.draft_acquisition_windows") == "1"
            project.sql("DELETE FROM rfc.draft_acquisition_windows")
            project.assert_current_schema("sync")
            project.run("up", "-d", "--wait", "fixtures", timeout=70)
            subprocess.run([*docker, "volume", "create", volume], check=True, stdout=subprocess.DEVNULL)
            subprocess.run([*docker, "run", "--rm", "--network", "none", "--user", "0",
                            "-v", f"{volume}:/draft-spool", "--entrypoint", "/bin/sh",
                            f"{args.image_prefix}-sync", "-ec", "chown 10002:10002 /draft-spool && chmod 0700 /draft-spool"],
                           check=True, timeout=45)
            replay(project, driver, volume, work, args.image_prefix)
        finally:
            project.close()
            subprocess.run([*docker, "volume", "rm", volume], check=False, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    main()
