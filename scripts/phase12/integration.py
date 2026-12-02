#!/usr/bin/env python3
"""Qualify exact Draft approvals, staged originals and shared rights fencing."""

import argparse
import base64
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase11"))
from integration import BODY, PHASE2, REVISIONS, extract_driver, prepare_drafts  # noqa: E402


def main(wire=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", default="rootless")
    parser.add_argument("--image-prefix", required=True)
    args = parser.parse_args()
    docker = ["docker", "--context", args.context]
    with tempfile.TemporaryDirectory(prefix="rfc-phase12-", dir="/tmp") as directory:
        work = Path(directory)
        driver = extract_driver(docker, args.image_prefix, work)
        container = subprocess.check_output(
            [*docker, "create", f"{args.image_prefix}-serve"], text=True,
        ).strip()
        rg = work / "rg"
        try:
            subprocess.run([*docker, "cp", f"{container}:/usr/local/bin/rg", str(rg)], check=True)
        finally:
            subprocess.run([*docker, "rm", container], check=True, stdout=subprocess.DEVNULL)
        volume = f"{work.name}-spool"
        project = (wire.project(work, driver, args.image_prefix, docker) if wire
                   else PHASE2.Project(work / work.name, driver, args.image_prefix, docker))
        try:
            PHASE2.prepare(project)
            prepare_drafts(project.source)
            if wire:
                wire.prepare(project)
            project.start()
            PHASE2.migrate_to_historical_schema(project, 17 if wire else 16)
            project.sql("BEGIN; SELECT pg_advisory_xact_lock(-4); "
                        "SELECT rfc.deny_source_rights(101,8,'rights_revoked','Phase 12 fixture',0); COMMIT")
            project.migrate()
            project.migrate()
            project.assert_current_schema("sync")
            assert project.sql("SELECT rights_epoch FROM rfc.policy_state") == "1"
            assert project.sql("SELECT has_table_privilege('rfc_serve','rfc.draft_policy_members','SELECT')") == "f"
            project.run("up", "-d", "--wait", "fixtures", timeout=70)
            subprocess.run([*docker, "volume", "create", volume], check=True, stdout=subprocess.DEVNULL)
            subprocess.run([*docker, "run", "--rm", "--network", "none", "--user", "0", "-v",
                            f"{volume}:/draft-spool", "--entrypoint", "/bin/sh", f"{args.image_prefix}-sync",
                            "-ec", "chown 10002:10002 /draft-spool && chmod 0700 /draft-spool"], check=True)
            replay(project, driver, rg, volume, wire)
        finally:
            project.close()
            subprocess.run([*docker, "volume", "rm", volume], check=False, stdout=subprocess.DEVNULL)


def replay(project, driver, rg, volume, wire=None):
    revision = REVISIONS[0]
    filename = f"{revision}.txt"
    second = REVISIONS[1]
    second_original = f"{second}\r\n\r\n1. Introduction\r\n\r\névidence\n".encode()
    for source in ("draft-https", "draft-rsync"):
        (project.source / source / f"{second}.txt").write_bytes(second_original)

    def command(*args, fixture=True, staging=False, pause=None, crash=None):
        options = ("-T", "-v", f"{volume}:/rfc-https-spool")
        if fixture:
            options += ("-v", f"{driver}:/draft-driver:ro", "-v", f"{rg}:/usr/local/bin/rg:ro",
                        "--entrypoint", "/draft-driver")
        if staging:
            options += ("-e", "RFC_DRAFT_FIXTURE_STAGE=1")
        if pause:
            options += ("-e", f"RFC_PHASE3_PAUSE={pause}")
        if crash:
            options += ("-e", f"RFC_PHASE3_CRASH={crash}")
        return project.app("sync", *options, args=args)

    def invoke(*args, fixture=True, staging=False, crash=None, payload=None, expected=0):
        result = subprocess.run(command(*args, fixture=fixture, staging=staging, crash=crash),
                                text=True, capture_output=True, input=payload, env=project.env, timeout=120)
        assert result.returncode == expected, (args, result.stdout, result.stderr)
        return result.stdout.strip()

    def acquire(**kwargs):
        invoke("acquire-drafts", revision, second, *(wire.EXTRA if wire else []), **kwargs)

    def policy(*args, **kwargs):
        return invoke("policy", *args, fixture=False, **kwargs)

    def draft(*args, **kwargs):
        return invoke("draft", *args, fixture=False, **kwargs)

    acquire()
    first = json.loads(policy("explain", "--draft", revision))
    assert project.sql("SELECT count(*) FROM rfc.draft_artifact_versions") == "0"
    assert first["observation"]["artifacts"]["txt"]["outcome"] == "verified"
    license = {"family": "fixture", "version": "1", "section": "synthetic",
               "url": "https://example.invalid/fixture"}
    for target in (revision, second):
        report = json.loads(policy("explain", "--draft", target))
        obs = report["observation"]
        length = obs["artifacts"]["txt"]["bytes"]
        approval = {"revision": target, "format": "txt", "digest": obs["artifacts"]["txt"]["https_digest"],
                    "byte_length": length, "evidence": obs["evidence"], "registry": report["registry"],
                    "classifier": report["classifier"], "review_ref": "synthetic fixture approval",
                    "operations": ["full_reproduction", "pagination", "excerpt", "internal_search",
                                   "retention", "metadata"], "license": license,
                    "attribution": "Phase 12 synthetic fixture",
                    "notices": [{"category": "fixture", "start_byte": 0, "end_byte": 2}],
                    "quotes": [{"start": 0, "end": length, "license": license, "legend": None}]}
        policy("approve", "--draft", target, payload=json.dumps(approval))
    if wire:
        wire.approve(policy, (revision, second, *wire.EXTRA))
    prior_ledger = draft("export-ledger")
    project.sql("UPDATE rfc.draft_acquisition_windows SET started_us=started_us-86400000001")
    acquire(staging=True, crash="draft_acquisition_artifact_committed", expected=86)
    assert project.sql("SELECT count(*) FROM rfc.draft_artifact_versions") == "0"
    acquire(staging=True)
    status = json.loads(draft("status", "--json"))
    generation = str(status["staging"]["id"])
    assert status["staging"]["state"] == "ready", status
    assert project.sql("SELECT count(*) FROM rfc.draft_artifact_versions") == "2"
    assert project.sql("SELECT manifest_format FROM rfc.draft_generations") == ("8" if wire else "7")
    acquire(staging=True)
    assert json.loads(draft("status", "--json")) == status
    if wire:
        before = wire.before_publish(project)
    draft("publish", generation, "--expect-sequence", "0")
    if wire:
        wire.check(project, before, revision, second, second_original)
    assert project.sql("SELECT publication_sequence FROM rfc.active_generation") == "0"
    report = json.loads(invoke("research", generation, revision, str(len(BODY)), "draft-test"))
    assert report["exact"] and report["lexeme"] is None and report["matches"] == [[3, 13]], report
    for operation in ("whole", "page", "excerpt"):
        assert base64.b64decode(report[operation]["original"]["content_base64"]) == BODY
    assert report["page"]["notices"][0]["content"] == "\r\n"
    text = json.loads(invoke("research", generation, second, "2", "évidence"))
    assert text["exact"] and text["lexeme"] and text["structure"]["lines"], text
    invoke("resume", generation, revision, report["cursor"])

    with subprocess.Popen(command("research", generation, revision, str(len(BODY)), "draft-test",
                                  pause="draft_research_buffered"), env=project.env,
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True) as buffered:
        import select
        assert select.select([buffered.stdout], [], [], 25)[0], "timed out waiting for Draft response fence"
        assert buffered.stdout.readline().strip() == "paused draft_research_buffered"
        policy("restrict", "--draft", revision, "--deny", "internal_search,excerpt",
               "--reason", "rights_revoked", "--review-ref", "synthetic denial", "--expect-epoch", "1")
        out, err = buffered.communicate("\n", timeout=20)
        assert buffered.returncode != 0 and not out.strip() and "rights changed" in err, (out, err)

    if wire:
        wire.check_denial(before, revision)
    invoke("resume", generation, revision, report["cursor"], expected=1)
    after = json.loads(invoke("research", generation, revision, str(len(BODY)), "draft-test"))
    assert after["exact"] is None and after["matches"] is None and after["excerpt"] is None, after
    assert after["whole"] is not None and after["page"] is not None, after
    project.sql("UPDATE rfc.draft_acquisition_windows SET started_us=started_us-86400000001 "
                "WHERE started_us=(SELECT max(started_us) FROM rfc.draft_acquisition_windows)")
    acquire(staging=True)
    successor = str(json.loads(draft("status", "--json"))["staging"]["id"])
    draft("publish", successor, "--expect-sequence", "1")
    draft("rollback", generation, "--expect-sequence", "2", expected=1)
    retained = json.loads(invoke("research", generation, revision, str(len(BODY)), "draft-test"))
    assert retained["exact"] is None and retained["excerpt"] is None and retained["page"] is not None
    policy("restrict", "--rfc", "102", "--deny", "internal_search", "--reason", "rights_revoked",
           "--review-ref", "synthetic RFC denial", "--expect-epoch", "2")
    full_ledger = draft("export-ledger")
    assert json.loads(full_ledger)["records"][:-2] == json.loads(prior_ledger)["records"]
    project.sql("DELETE FROM rfc.draft_policy_restrictions; DELETE FROM rfc.policy_restrictions WHERE epoch>1; "
                "UPDATE rfc.policy_state SET rights_epoch=1")
    draft("replay-ledger", "3", payload=full_ledger)
    assert draft("export-ledger") == full_ledger
    if wire:
        wire.check_metadata_denial(before, policy, revision)
    print(f"Phase 12 verified {filename}, guarded reads, current denial, and ordered replay", flush=True)


if __name__ == "__main__":
    main()
