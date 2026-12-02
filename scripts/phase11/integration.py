#!/usr/bin/env python3
"""Replay private Draft acquisition against the TLS and rsync fixture endpoints."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase10"))
from phase10_matrix import extract_driver, phase7  # noqa: E402

PHASE2 = phase7.phase5.phase2
REVISIONS = ["draft-test-a-pair-00", "draft-test-txt-00", "draft-test-removed-00",
             "draft-test-mismatch-00", "draft-test-metadata-00"]
BODY = b"\r\n draft-test-a-pair-00\r\n\x0c\xff\n"


def prepare_drafts(root):
    (root / "draft-mode").write_text("normal")
    for folder in ("draft-https", "draft-rsync"):
        (root / folder).mkdir()
    with (root / "rsyncd.conf").open("a") as config:
        config.write("[id-archive]\npath = /fixture-source/draft-rsync\n")
    contents = {
        f"{REVISIONS[0]}.txt": BODY,
        f"{REVISIONS[0]}.xml": (f'<!DOCTYPE rfc SYSTEM "external.dtd" [<!ENTITY external SYSTEM "about:blank">]>\n'
                                       f'<rfc docName="{REVISIONS[0]}"><front>&external;</front></rfc>').encode(),
        f"{REVISIONS[1]}.txt": f"{REVISIONS[1]}\n".encode(),
        f"{REVISIONS[2]}.txt": (
            f"Synthetic tombstone: Internet-Draft {REVISIONS[2]} removed from the Public I-D Archive.\n".encode()
        ),
        f"{REVISIONS[3]}.txt": f"{REVISIONS[3]}\nX".encode(),
    }
    for filename, body in contents.items():
        (root / "draft-https" / filename).write_bytes(body)
        if filename == f"{REVISIONS[3]}.txt":
            body = body[:-1] + b"Y"
        (root / "draft-rsync" / filename).write_bytes(body)
    docs, events = [], []
    for index, revision in enumerate(REVISIONS, 1):
        uri = f"/api/v1/doc/document/{index}/"
        docs.append({"id": index, "name": revision[:-3], "rev": "00", "resource_uri": uri})
        if revision != REVISIONS[-1]:
            events.append({"id": index, "doc": uri, "rev": "00", "type": "new_revision",
                           "time": "2026-12-01T00:00:00Z"})
    (root / "draft-tracker.json").write_text(json.dumps({
        "document": docs, "docevent": events, "state": [], "relateddocument": [],
    }))


def replay(project, driver, volume):
    def invoke(*args, crash=None, input=None, expected=0):
        options = ("-T", "-v", f"{driver}:/draft-driver:ro", "-v", f"{volume}:/rfc-https-spool",
                   "--entrypoint", "/draft-driver")
        if crash:
            options += ("-e", f"RFC_PHASE3_CRASH={crash}")
        result = subprocess.run(project.app("sync", *options, args=args), text=True,
                                capture_output=True, input=input, env=project.env, timeout=110)
        assert result.returncode == expected, (result.stdout, result.stderr)
        return result.stdout.strip()

    def window():
        return json.loads(invoke("acquisition", "status", "--json"))["window"]

    def mature_window():
        project.sql("UPDATE rfc.draft_acquisition_windows SET started_us=started_us-86400000001 "
                    "WHERE started_us=(SELECT max(started_us) FROM rfc.draft_acquisition_windows)")

    invoke("acquire-drafts", *REVISIONS, crash="draft_acquisition_artifact_committed", expected=86)
    saved = window()
    assert saved["lists"] == 1 and len(saved["artifacts"]) == 1, saved
    invoke("acquire-drafts", *REVISIONS)
    scanned = window()
    assert scanned["artifacts"][f"{REVISIONS[0]}.txt"]["outcome"] == "verified", scanned
    assert scanned["artifacts"][f"{REVISIONS[0]}.xml"]["outcome"] == "verified", scanned
    assert scanned["artifacts"][f"{REVISIONS[1]}.xml"]["outcome"] == "absent", scanned
    assert scanned["artifacts"][f"{REVISIONS[3]}.txt"]["outcome"] == "byte_disagreement", scanned
    assert scanned["result"]["inventory"] == "stable" and scanned["result"]["incomplete"], scanned
    assert scanned["lists"] == 2 and scanned["https_starts"] <= 48
    assert project.sql("SELECT rights_epoch FROM rfc.policy_state") == "2"
    assert project.sql("SELECT publication_sequence FROM rfc.draft_active_generation") == "0"
    assert project.sql("SELECT has_table_privilege('rfc_serve','rfc.draft_restrictions','SELECT')") == "f"
    assert project.sql("SELECT has_table_privilege('rfc_sync','rfc.draft_restrictions','INSERT')") == "f"
    ledger = invoke("acquisition", "export-ledger")
    assert [row["target"]["corpus"] for row in json.loads(ledger)["records"]] == ["Rfc", "Draft"]
    project.sql("DELETE FROM rfc.draft_restrictions; UPDATE rfc.policy_state SET rights_epoch=1")
    invoke("acquisition", "replay-ledger", "2", input=ledger)
    assert json.loads(invoke("acquisition", "export-ledger")) == json.loads(ledger)
    invoke("acquisition", "replay-ledger", "2", input=ledger)
    invoke("acquire-drafts", *REVISIONS)
    assert window() == scanned

    mature_window()
    for directory in ("draft-https", "draft-rsync"):
        (project.source / directory / f"{REVISIONS[0]}.txt").write_bytes(BODY + b"corrected\n")
    (project.source / "draft-mode").write_text("throttle")
    invoke("acquire-drafts", *REVISIONS)
    waiting = window()
    assert waiting["cooldown_us"] > 0 and waiting["result"] is None, waiting
    invoke("acquire-drafts", *REVISIONS)
    assert window() == waiting
    (project.source / "draft-mode").write_text("normal")
    time.sleep(8)
    invoke("acquire-drafts", *REVISIONS)
    updated = window()
    assert updated["artifacts"][f"{REVISIONS[0]}.txt"]["outcome"] == "correction_review", updated
    # The tracker is sealed before body transfer so a staging decision
    # already has submission evidence when the original arrives.
    mature_window()
    (project.source / "draft-mode").write_text("drift")
    invoke("acquire-drafts", *REVISIONS)
    drifting = window()
    assert any(row["observation"]["coverage"] == "incomplete"
               for row in drifting["tracker"]["outcomes"]), drifting
    filename = f"{REVISIONS[0]}.txt"
    old = scanned["artifacts"][filename]["https_digest"]
    new = updated["artifacts"][filename]["https_digest"]
    baseline = "SELECT encode(digest,'hex') FROM rfc.draft_acquisition_baselines WHERE name='draft-test-a-pair' AND format='txt'"
    assert project.sql(baseline) == old
    invoke("acquisition", "approve-correction", REVISIONS[0], "txt", old, new, "fixture correction")
    mature_window()
    (project.source / "draft-mode").write_text("normal")
    for directory in ("draft-https", "draft-rsync"):
        (project.source / directory / f"{REVISIONS[-1]}.txt").write_bytes(f"{REVISIONS[-1]}\n".encode())
    invoke("acquire-drafts", *REVISIONS)
    refreshed = window()
    assert refreshed["artifacts"][filename]["outcome"] == "verified", refreshed
    assert refreshed["artifacts"][f"{REVISIONS[-1]}.txt"]["outcome"] == "verified", refreshed
    assert project.sql(baseline) == new
    print("Draft restart, byte comparison, cooldown, correction review, and shared ledger replay passed", flush=True)



class OfficialSample(PHASE2.Project):
    """Attach only the disposable live sampler to a network with external egress."""

    def prepare(self):
        super().prepare()
        self.override = self.directory / "egress.yml"
        self.override.write_text("services:\n  sync:\n    networks:\n"
                                 "      draft_egress: {gw_priority: 1}\n"
                                 "networks:\n  draft_egress: {}\n")

    def command(self, *args):
        command = super().command(*args)
        index = command.index("-p")
        return [*command[:index], "-f", str(self.override), *command[index:]]

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", default="rootless")
    parser.add_argument("--image-prefix", required=True)
    parser.add_argument("--live", action="store_true", help="compare two official revisions in disposable storage")
    parser.add_argument("--inspection-review-ref", help="documented basis for transient official inspection")
    args = parser.parse_args()
    if args.live and not args.inspection_review_ref:
        parser.error("--live requires --inspection-review-ref")
    docker = ["docker", "--context", args.context]
    with tempfile.TemporaryDirectory(prefix="rfc-phase11-", dir="/tmp") as directory:
        work = Path(directory)
        driver = extract_driver(docker, args.image_prefix, work)
        project_type = OfficialSample if args.live else PHASE2.Project
        project = project_type(work / work.name.lower(), driver, args.image_prefix, docker)
        volume = f"{work.name.lower()}-spool"
        try:
            PHASE2.prepare(project)
            prepare_drafts(project.source)
            project.start()
            PHASE2.migrate_to_historical_schema(project, 15)
            project.sql("BEGIN; SELECT pg_advisory_xact_lock(-4); "
                        "SELECT rfc.deny_source_rights(101,8,'rights_revoked','Phase 11 fixture',0); COMMIT")
            project.migrate()
            assert project.sql("SELECT max(version) FROM rfc.schema_migrations") == "17"
            assert project.sql("SELECT rights_epoch FROM rfc.policy_state") == "1"
            project.run("up", "-d", "--wait", "fixtures", timeout=70)
            subprocess.run([*docker, "volume", "create", volume], check=True, stdout=subprocess.DEVNULL)
            subprocess.run([*docker, "run", "--rm", "--network", "none", "--user", "0", "-v",
                            f"{volume}:/draft-spool", "--entrypoint", "/bin/sh", f"{args.image_prefix}-sync",
                            "-ec", "chown 10002:10002 /draft-spool && chmod 0700 /draft-spool"], check=True)
            if args.live:
                command = project.app("sync", "-T", "-v", f"{driver}:/draft-driver:ro",
                                      "-v", f"{volume}:/rfc-https-spool", "--entrypoint", "/draft-driver",
                                      "-e", f"RFC_DRAFT_INSPECTION_REVIEW_REF={args.inspection_review_ref}",
                                      args=("qualify-official-drafts",))
                subprocess.run(command, check=True, env=project.env, timeout=450)
                command[-1:] = ["acquisition", "status", "--json"]
                report = json.loads(subprocess.check_output(command, env=project.env, text=True))["window"]
                print(json.dumps(report, sort_keys=True))
                assert report["result"]["inventory"] == "stable", "official inventory gate incomplete"
                coverage = report["result"]["coverage"]
                assert len(coverage) == 2 and all(row["txt"] == row["xml"] == "verified" for row in coverage), (
                    "official TXT or XML gate incomplete"
                )
                assert not report["result"]["incomplete"], "official XML or Datatracker gate incomplete"
                assert project.sql("SELECT count(*) FROM rfc.blobs") == "0"
                assert project.sql("SELECT count(*) FROM rfc.draft_artifact_versions") == "0"
                assert project.sql("SELECT count(*) FROM rfc.draft_policy_members") == "0"
            else:
                replay(project, driver, volume)
        finally:
            project.close()
            subprocess.run([*docker, "volume", "rm", volume], check=False, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    main()
