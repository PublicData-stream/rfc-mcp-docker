#!/usr/bin/env python3
"""Qualify the additive Draft API through the actual Serve image."""

import base64
import importlib.util
import json
from pathlib import Path
import secrets
import sys
import time

spec = importlib.util.spec_from_file_location("phase12", Path(__file__).resolve().parents[1] / "phase12" / "integration.py")
phase12 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(phase12)

from phase10_matrix import phase7

PHASE5 = phase7.phase5
EXTRA = ("draft-test-a-pair-01", "draft-test-metadata-00")
NAMES = ["draft_list", "draft_search", "draft_get", "draft_table", "draft_rg", "draft_history"]


class Project(PHASE5.Project):
    external_ingestion = True

    def command(self, *args):
        command = super().command(*args)
        if hasattr(self, "draft_overlay"):
            index = command.index("-p")
            command[index:index] = ["-f", str(self.draft_overlay)]
        return command


def project(work, driver, prefix, docker):
    instance = Project(work / work.name, driver, prefix, docker)
    instance.env.update(PHASE5_DIR=str(work), PHASE5_SCRIPTS=str(PHASE5.HERE), PHASE5_PROXY_IP="")
    key_file = work / "cursor-key"
    key_file.write_bytes(secrets.token_bytes(48))
    key_file.chmod(0o444)
    (work / "fixture-policy.json").touch()
    (work / "tls").mkdir()
    PHASE5.phase1.phase0.make_leaf(instance.directory / "certs", "localhost", work / "tls")
    conf = work / "serve.toml"
    conf.write_text("[draft]\nexpose = true\nallow_sample = true\n")
    conf.chmod(0o444)
    instance.draft_overlay = work / "draft-compose.json"
    instance.draft_overlay.write_text(json.dumps({"services": {"serve": {
        "environment": {"RFC_SERVE_CONFIG_FILE": "/etc/drafts.toml"},
        "volumes": [f"{conf}:/etc/drafts.toml:ro"],
    }}}))
    return instance


def prepare(project):
    path = project.source / "draft-tracker.json"
    tracker = json.loads(path.read_text())
    first, second = tracker["document"][:2]
    latest = tracker["document"][-1]
    first.update(rev="01", title="Verified Draft", states=["/api/v1/doc/state/active/"])
    second.update(title="Original ranges", states=["/api/v1/doc/state/active/"])
    tracker["state"].append({"slug": "active", "resource_uri": "/api/v1/doc/state/active/"})
    for doc, revision in ((first, "01"), (latest, "00")):
        tracker["docevent"].append({"id": len(tracker["docevent"])+1, "doc": doc["resource_uri"],
                                    "rev": revision, "type": "new_revision", "time": "2026-12-02T00:00:00Z"})
    tracker["relateddocument"].append({"id": 1, "source": first["resource_uri"],
                                      "target": "/api/v1/doc/document/rfc9000/",
                                      "relationship":"/api/v1/name/docrelationshipname/became_rfc/"})
    path.write_text(json.dumps(tracker))


def approve(policy, revisions):
    for revision in (revisions[0], revisions[1], revisions[3]):
        report = json.loads(policy("explain", "--draft", revision))
        assert report["metadata_evidence"], report
        policy("approve-metadata", "--draft", revision, "--evidence", report["metadata_evidence"],
               "--review-ref", "synthetic metadata approval")


def before_publish(project):
    client = project.start_mcp()
    for _ in range(25):
        if project.admin("/live").returncode == 0:
            break
        time.sleep(0.2)
    PHASE5.wire_tests(client)
    return client


def check(project, client, first, second, second_original):
    tools = client.rpc("tools/list")[0]["tools"]
    assert [tool["name"] for tool in tools[5:]] == NAMES, tools
    snapshots = json.loads(PHASE5.TOOL_SCHEMA.read_text())
    for tool, snapshot in zip(tools, snapshots, strict=True):
        assert {key: tool[key] for key in snapshot} == snapshot
        PHASE5.Draft202012Validator.check_schema(tool["inputSchema"])
        PHASE5.Draft202012Validator.check_schema(tool["outputSchema"])
        client.schemas[tool["name"]] = PHASE5.Draft202012Validator(tool["outputSchema"])

    def call(name, **args):
        return client.call(name, **args)[0]

    assert project.sql("SELECT count(*) FROM rfc.draft_metadata_members") == "3"
    assert project.sql("SELECT has_table_privilege('rfc_serve','rfc.draft_metadata_approvals','SELECT')") == "f"
    assert project.sql("SELECT has_table_privilege('rfc_serve','rfc.draft_public_revisions','SELECT')") == "f"
    assert project.sql("SELECT count(*) FROM rfc_public_read.draft_public_revisions", role="rfc_serve") == "3"
    page = call("draft_list", limit=1)
    assert page["items"][0]["id"] == first and page["next_cursor"]
    call("list", _error="corpus_not_ready")
    call("draft_history", series=first[:-3], cursor=page["next_cursor"], _error="cursor_invalid")
    assert call("draft_list", series=first[:-3], revision_scope="latest_known")["items"] == []
    assert [row["id"] for row in call("draft_list", active_only=True)["items"]] == [second]
    history = call("draft_history", series=first[:-3])
    assert [row["id"] for row in history["items"]] == [first]
    assert history["items"][0]["relationships"][0]["target_rfc"] == 9000
    assert call("draft_list", related_rfc=9000)["items"][0]["work_in_progress"]
    call("draft_get", id=EXTRA[0], _error="draft_not_found")
    call("draft_get", id=EXTRA[1], _error="source_unavailable")
    client.call("draft_search", query='status::"PROPOSED STANDARD"', _error="invalid_query_syntax")
    missing = call("draft_search", query='!in::fulltext:"not there"', series=EXTRA[1][:-3])
    assert not missing["items"] and missing["unknown"] == 1
    exact = call("draft_search", query='in::fulltext:"évidence"', include_snippets=True)
    assert [row["id"] for row in exact["items"]] == [second]
    assert exact["items"][0]["snippet"]["original"]["content"] == "évidence"
    token = call("draft_search", query="in::fulltext:'introduction évidence'", include_snippets=True)
    assert [row["id"] for row in token["items"]] == [second]
    assert token["items"][0]["snippet"]["original"]["content"] in ("Introduction", "évidence")
    typed = call("draft_search", query='in::title:"Verified" AND relation::published_as:rfc:9000')
    assert [row["id"] for row in typed["items"]] == [first]
    whole = call("draft_get", id=first)
    assert base64.b64decode(whole["delivery"]["original"]["content_base64"]) == phase12.BODY
    page = call("draft_get", id=second, max_bytes=24)
    cursor = page["next_cursor"]
    assert cursor and page["delivery"]["notices"][0]["start_byte"] == 0
    assembled = bytearray()
    while True:
        body = page["delivery"]["original"]
        assembled += body["content"].encode() if "content" in body else base64.b64decode(body["content_base64"])
        if not page["next_cursor"]:
            break
        page = call("draft_get", id=second, max_bytes=24, cursor=page["next_cursor"])
    assert assembled == second_original
    page = call("draft_get", id=second, range={"start_byte": 1, "end_byte": 20}, max_bytes=8)
    assert page["delivery"]["original"]["start_byte"] == 1
    assert page["next_cursor"]
    page = call("draft_get", id=second, range={"start_byte": 1, "end_byte": 20}, max_bytes=8,
                cursor=page["next_cursor"])
    assert page["delivery"]["original"]["start_byte"] == 9
    table = call("draft_table", id=second)
    assert table["sections"], table
    draft_get = next(tool for tool in tools if tool["name"] == "draft_get")
    assert not PHASE5.Draft202012Validator(draft_get["inputSchema"]).is_valid(
        {"id": second, "section_number": "1"})
    call("draft_get", id=second, section_number="1", _error="invalid_arguments")
    section = call("draft_get", id=second, section_id=table["sections"][0]["section_id"])
    assert "évidence" in section["delivery"]["original"]["content"]
    regex = call("draft_rg", pattern="draft-test", ids=[first])
    assert regex["matches"][0]["match_range"] == [3, 13]
    digest = project.sql("SELECT encode(a.digest,'hex') FROM rfc.draft_artifact_versions a "
                         "WHERE a.name='draft-test-a-pair' AND a.revision=0 AND a.format='txt'")
    assert len(digest) == 64 and all(ch in "0123456789abcdef" for ch in digest)
    original = f"/mirror/blobs/blake3/{digest[:2]}/{digest}"
    admin = ("run", "--rm", "--no-deps", "volume-admin")
    try:
        project.run(*admin, f"mv {original} {original}.saved; printf corrupt >{original}; chmod 0444 {original}")
        corrupt = call("draft_search", query='!in::fulltext:"anything"', series=first[:-3])
        assert not corrupt["items"] and corrupt["unknown"] == 1
        assert call("draft_rg", pattern="draft-test", ids=[first])["matches"] == []
    finally:
        project.run(*admin, f"test ! -e {original}.saved || mv -f {original}.saved {original}")

    client.draft_cursor = cursor
    client.second = second


def check_denial(client, revision):
    denied, _ = client.call("draft_search", query='!in::fulltext:"draft-test"', series=revision[:-3])
    assert not denied["items"] and denied["unknown"] == 1
    client.call("draft_get", id=client.second, max_bytes=24, cursor=client.draft_cursor, _error="cursor_expired")
    print("Phase 13 verified six Draft tools, scoped rights and pinned continuations", flush=True)


def check_metadata_denial(client, policy, revision):
    policy("restrict", "--draft", revision, "--deny", "metadata", "--reason", "rights_revoked",
           "--review-ref", "synthetic metadata denial", "--expect-epoch", "3")
    listing, _ = client.call("draft_list", related_rfc=9000)
    assert listing["items"] == []
    client.call("draft_get", id=revision, _error="draft_not_found")


if __name__ == "__main__":
    phase12.main(wire=sys.modules[__name__])
