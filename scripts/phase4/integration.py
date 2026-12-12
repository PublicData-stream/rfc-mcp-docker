#!/usr/bin/env python3
"""Verify generation-pinned search on the Phase 0 PostgreSQL image."""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import hmac
import importlib.util
import json
from pathlib import Path
import random
import re
import secrets
import select
import statistics
import subprocess
import sys
import tempfile
import time

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("phase3", HERE.parent / "phase3" / "integration.py")
phase3 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(phase3)
phase2, phase1, run = phase3.phase2, phase3.phase1, phase3.run
NOTICE = b"Original synthetic copyright and authorship notice.\r\n"
CONTENT = NOTICE + "Élan TLS DTLS TLS-alpha\r\nuncut %_\\ path\x0c\n".encode()


def search_driver(docker, prefix, target, skip_build, *, image=None):
    if image is None:
        image = f"{prefix}-search-fixture"
        phase1.phase0.prepare_fixture_image(docker, phase2.REPO, "phase4-fixture", image, skip_build=skip_build)
    container = phase1.capture([*docker, "create", *phase1.phase0.local_image_args(), image,
                                "/rfc-phase4-fixture"])
    try:
        run([*docker, "cp", f"{container}:/rfc-phase4-fixture", str(target)])
    finally:
        run([*docker, "rm", container], stdout=subprocess.DEVNULL)
    target.chmod(0o755)
    print("Phase 4 fixture image " + phase1.capture(
        [*docker, "image", "inspect", "--format", "{{.Id}}", image]), flush=True)


class Project(phase3.Project):
    def search_command(self, service, *args, driver=None):
        options = ("-T", "-v", f"{driver or self.search_driver}:/phase4/fixture-driver:ro",
                   "--entrypoint", "/phase4/fixture-driver")
        if service == "serve":
            options += ("-v", f"{self.key_file}:/phase4/cursor-key:ro")
        return self.app(service, *options, args=args)

    def reconcile_command(self, live, scope, settings=(), *, options=(), prelude=None):
        assert not live and scope == "full" and not prelude
        overrides = [item for value in settings for item in ("-e", value)]
        return self.app("sync", "-T", *options, *overrides,
                        "-v", f"{self.directory / 'search-policy.json'}:/phase5/fixture-policy.json:ro",
                        "--entrypoint", "/phase2/fixture-driver", args=(scope, "--review-fixture"))

    def policy_fixture(self):
        digest = subprocess.run(self.operation("sync", "digest"), env=self.env, input=CONTENT,
                                capture_output=True, check=True, timeout=20).stdout.decode().strip()
        registry = {"overrides": []}
        registry["version"] = "phase4-synthetic"
        registry["overrides"].append({
            "rfc": 102, "digest": digest, "policy": "excerpt_allowed",
            "review": "Private synthetic fixture only", "attribution": "Fixture Author",
            "license": {"family": "test", "version": "1", "section": "fixture",
                        "url": "https://example.invalid/fixture-license"},
            "notices": [{"category": "copyright", "start_byte": 0, "end_byte": len(NOTICE)}],
        })
        (self.directory / "search-policy.json").write_text(json.dumps(registry))


@contextmanager
def search_session(project, driver=None):
    with subprocess.Popen(project.search_command("serve", driver=driver), env=project.env, text=True,
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
        def request(argument):
            proc.stdin.write(json.dumps(argument) + "\n")
            proc.stdin.flush()
            assert select.select([proc.stdout], [], [], 24)[0], argument
            line = proc.stdout.readline()
            assert line, "search fixture exited before writing a response"
            return json.loads(line)

        try:
            yield request
        finally:
            proc.stdin.close()
            proc.stdin = None
            _, errors = proc.communicate(timeout=27)
            if proc.returncode:
                print(errors, file=sys.stderr)
            assert proc.returncode == 0


def page(request, query, **options):
    reply = request(dict(query=query, **options))
    assert "result" in reply, (query, reply)
    return reply["result"]


def hit_ids(result):
    return [hit["id"] for hit in result["hits"]]


def expect_error(request, query, code, **options):
    reply = request(dict(query=query, **options))
    assert reply.get("error") == code, (query, reply)
    return reply


def set_catalog_status(project, rfc, label):
    # Only the disposable source catalog is altered; publication uses normal Sync.
    catalog = project.source / "catalog.xml"
    def replace(match):
        entry = re.sub(r"<current-status>.*?</current-status>", "", match.group())
        status = "" if label is None else f"<current-status>{label}</current-status>"
        return entry.replace("</rfc-entry>", status + "</rfc-entry>")
    updated, count = re.subn(rf"<rfc-entry><doc-id>RFC{rfc}</doc-id>.*?</rfc-entry>",
                             replace, catalog.read_text(), flags=re.S)
    assert count == 1, rfc
    catalog.write_text(updated)


def add_source(project):
    for path in ("https", "rsync"):
        (project.source / path / "rfc102.txt").write_bytes(CONTENT)
        (project.source / path / "rfc105.txt").write_bytes(b"large fixture\n" + b"z" * 196608 + b"\n")
    catalog = project.source / "catalog.xml"
    entry = phase2.catalog_entry(102, "Élan DTLS Catalog",
                                 "<updates><doc-id>RFC100</doc-id></updates>"
                                 "<obsoletes><doc-id>RFC101</doc-id></obsoletes>")
    entry += phase2.catalog_entry(105, "Large fixture")
    catalog.write_text(catalog.read_text().replace("</rfc-index>", entry + "</rfc-index>"))
    for rfc, label in [
        (100, "PROPOSED STANDARD"), (102, "Proposed Standard"),
        (101, "HISTORIC"), (103, "PROPOSED STANDARD"),
        (2119, "FUTURE STATUS"), (8174, "INTERNET STANDARD"), (9110, None),
    ]:
        set_catalog_status(project, rfc, label)
    (project.source / "https/rfc102.xml").write_bytes(
        b'<rfc number="102"><back><references><name>Normative References</name>'
        b'<reference><seriesInfo name="RFC" value="8174"/></reference>'
        b'</references></back></rfc>')


def upgrade(project):
    migration = (phase2.REPO / "migrations" / "migrate.sql").read_text().split(
        "SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 4)")[0]
    for file in ("0001-storage.sql", "0002-ingestion.sql", "0003-publication.sql"):
        migration = migration.replace(r"\ir " + file, r"\i /migrations/" + file)
    run(project.psql(), env=project.env, input=migration + "COMMIT;\n", stdout=subprocess.DEVNULL)
    assert project.sql("SELECT version FROM rfc.schema_migrations ORDER BY version") == "1\n2\n3"
    legacy = project.sql("INSERT INTO rfc.generations (parser_version,index_version) "
                         "VALUES ('legacy','legacy') RETURNING id")
    project.sql("UPDATE rfc.generations SET state='ready',manifest_format=1,manifest_bytes=decode('0123','hex'),"
                f"manifest_digest=decode(repeat('ab',32),'hex') WHERE id={legacy}")
    row = f"SELECT to_jsonb(g) - 'serving_mode' FROM rfc.generations g WHERE id={legacy}"
    before = project.sql(row)
    project.check("serve", expected="unsupported storage schema version")
    project.migrate()
    project.migrate()
    project.assert_current_schema("serve")
    assert project.sql(row) == before
    project.denied_sql("DELETE FROM rfc.generation_documents", phase1.SERVE)


def seal_fixture_index(project):
    """Populate only the independent fixture's authorized digest set."""
    rows = project.sql("SELECT DISTINCT encode(txt_digest,'hex') FROM rfc.byte_index_eligible").splitlines()
    assert rows
    project.sql("UPDATE rfc.byte_index_control SET write_until='infinity',max_bytes=134217728")
    for digest in rows:
        body = project.canonical(digest).read_bytes()
        ordered = sorted({int.from_bytes(body[i:i + 3], "big") for i in range(len(body) - 2)})
        array = "ARRAY[" + ",".join(map(str, ordered)) + "]::integer[]"
        statements = "".join(
            "PERFORM rfc.byte_index_append(id,ARRAY[" + ",".join(map(str, ordered[i:i + 4096]))
            + "]::integer[]); "
            for i in range(0, len(ordered), 4096)
        )
        project.sql(f"""
            SET ROLE rfc_sync;
            DO $$ DECLARE id bigint; BEGIN
                id := rfc.byte_index_begin(decode('{digest}','hex'),{len(body)},{len(ordered)});
                IF id IS NOT NULL THEN
                    {statements}
                    IF NOT rfc.byte_index_seal(id,{array}) THEN RAISE EXCEPTION 'fixture did not seal'; END IF;
                END IF;
            END $$;
            RESET ROLE;
        """)
    assert project.sql("SELECT count(*) FROM rfc.byte_index_state WHERE checksum IS NOT NULL") == str(len(rows))
    assert project.sql("SELECT count(*) FROM rfc.byte_index_check(0,128) WHERE NOT valid") == "0"
    project.sql("UPDATE rfc.byte_index_control SET read_enabled=true,write_until='-infinity'")


def check_byte_index(project, request, generation):
    queries = [
        'in::fulltext:"TLS"', 'in::fulltext:"ls"', 'in::fulltext:"Élan TLS"',
        'in::fulltext:"TLS TLS"', 'in::fulltext:"%_\\\\ path"',
        'in::fulltext:"DTLS TLS-alpha\\r\\nuncut"',
        "NOT (in::fulltext:\"missing bytes\")",
        "relation::updates:100 OR (in::fulltext:\"TLS\" AND NOT (in::fulltext:\"missing bytes\"))",
    ]
    baseline = [request({"query": query, "include_snippets": True}) for query in queries]
    seal_fixture_index(project)
    for query, expected in zip(queries, baseline, strict=True):
        observed = request({"query": query, "include_snippets": True})
        assert "result" in expected and observed["result"] == expected["result"], (query, observed, expected)
        assert observed["original_bytes"] == expected["original_bytes"], (query, observed, expected)
    project.denied_sql("DELETE FROM rfc.byte_index_postings", phase1.SERVE)
    project.denied_sql("DELETE FROM rfc.byte_index_postings", phase1.SYNC)
    check_corrupt_original(project, request, generation)
    # An incomplete state is explicit fallback. It cannot suppress a true hit.
    project.sql("UPDATE rfc.byte_index_state SET gram_count=NULL,checksum=NULL")
    assert hit_ids(page(request, 'in::fulltext:"DTLS"')) == [102]
    assert project.sql("SELECT count(*) FROM rfc.byte_index_next()") == "0"
    project.sql("UPDATE rfc.byte_index_control SET write_until='infinity',max_bytes=0")
    assert project.sql("SELECT count(*) FROM rfc.byte_index_next()") == "0"
    project.sql("DELETE FROM rfc.byte_index_state")
    seal_fixture_index(project)
    print("Byte trigram seals, role boundaries, v1 strict parity and corrupt originals passed", flush=True)


def check_text_and_snippets(request):
    for query, expected in [
        ('in::title:"TLS"', [102]),
        ('in::title:"tls"', []),
        ("in::title:'tls'", []),
        ("in::title:'ÉLAN dtls'", [102]),
        ('in::fulltext:"%_"', [102]),
        ('in::fulltext:"\\\\"', [102]),
        ('in::fulltext:"DTLS TLS-alpha\\r\\nuncut"', [102]),
        ('in::fulltext:"boundarytoken lastterm"', [100]),
        ("in::fulltext:'lastterm firstterm'", [100]),
        ("in::fulltext:'lastterm firstterm FIRSTTERM'", [100]),
        ('in::fulltext:"firstterm lastterm"', []),
        ('in::fulltext:"Historical RFC bytes"', [101]),
        ('in::title:"%_\'; -- (SELECT)"', []),
    ]:
        assert hit_ids(page(request, query)) == expected, query
    report = page(request, 'in::title:"Legacy" AND !in::fulltext:\'absent\'')
    assert hit_ids(report) == [] and report["coverage"]["unknown"] == 1
    assert report["coverage"]["catalog_only"] == 1
    assert set(report["coverage"]["warnings"]) == {"incomplete_index", "incomplete_catalog"}
    masked = page(request, 'in::title:"never matches any fixture" AND in::fulltext:\'absent\'')
    assert masked["coverage"]["unknown"] == 0 and masked["coverage"]["unknown_text"] > 0
    expect_error(request, "in::title:'%_'", "invalid_query_syntax")
    expect_error(request, "in::title:'" + " ".join(f"word{n}" for n in range(65)) + "'", "query_too_complex")
    reply = expect_error(request, "in::title:'é\\q'", "invalid_query_syntax")
    assert reply["span"] == [13, 15]

    for query, fragments in [
        ('in::title:"Catalog" AND in::fulltext:"%_"', [b"%_"]),
        ('in::title:"Catalog" AND in::fulltext:\'élan tls\'', ["Élan".encode(), b"TLS", b"TLS"]),
    ]:
        result = page(request, query, include_snippets=True)
        assert hit_ids(result) == [102]
        excerpts = result["hits"][0]["excerpts"]
        for item in excerpts:
            start, end = item["start_byte"], item["end_byte"]
            assert item["content"].encode() == CONTENT[start:end]
            assert item["match_range"] == [start, end]
        assert [item["content"].encode() for item in excerpts] == fragments, excerpts
        groups = result["notice_groups"]
        assert len(groups) == 1 and groups[0]["id"] == excerpts[0]["notice_group_id"]
        assert groups[0]["notices"] == [{"start_byte": 0, "end_byte": len(NOTICE), "content": NOTICE.decode()}]
        assert groups[0]["source_url"].endswith("/rfc102.txt") and groups[0]["source_name"] == "RFC Editor"
    result = page(request, 'in::fulltext:"boundarytoken"', include_snippets=True)
    assert hit_ids(result) == [100] and result["notice_groups"] == []
    assert result["coverage"]["snippets_omitted"] == 1
    result = page(request, 'in::title:"Catalog" AND !in::fulltext:"absent"', include_snippets=True)
    assert hit_ids(result) == [102] and result["notice_groups"] == []


def status_sequence(request, query, limit=20, **options):
    hits, totals = [], dict.fromkeys(("evaluated", "unknown", "unknown_text",
                                    "unknown_relationships", "unknown_metadata"), 0)
    cursor = None
    pages = 0
    while True:
        result = page(request, query, limit=limit, cursor=cursor, **options)
        hits.extend(hit_ids(result))
        coverage = result["coverage"]
        assert ("incomplete_metadata" in coverage["warnings"]) == (coverage["unknown_metadata"] > 0)
        for name in totals:
            totals[name] += coverage[name]
        previous = cursor
        cursor = result["next_cursor"]
        if cursor:
            assert cursor != previous and coverage["evaluated"] > 0, query
        pages += 1
        if cursor is None:
            break
        assert pages < 1000, query
    assert hits == sorted(set(hits)), (query, hits)
    return hits, totals


def check_status(request):
    proposed = 'status::"PROPOSED STANDARD"'
    for query, expected, unknown in [
        (proposed, [100, 102], 1),
        ('status::" proposed standard "', [100, 102], 1),
        ('status::"PROPOSED  STANDARD"', [], 1),
        ('status::"FUTURE STATUS"', [2119], 1),
        ('status::"INTERNET STANDARD" OR status::"HISTORIC"', [101, 8174], 1),
        (f"NOT({proposed})", [101, 105, 2119, 8174], 1),
        (f"!{proposed}", [101, 105, 2119, 8174], 1),
        (f'{proposed} AND status::" proposed standard "', [100, 102], 1),
        (f'{proposed} AND status::"HISTORIC"', [], 1),
        ('status::"INFORMATIONAL"', [105], 1),
        ('status::"Literal %_ \' punctuation"', [], 1),
        (f'{proposed} AND in::title:"TLS"', [102], 0),
        (f"{proposed} AND in::title:'dtls'", [102], 0),
        (f"{proposed} AND is::obsoleted:true", [100], 0),
        (f'{proposed} AND relation::references:8174', [102], None),
        (f'{proposed} OR in::title:"Synthetic XML classification"', [100, 102, 9110], 0),
        ('status::"%_"', [], 1),
    ]:
        result = request({"query": query, "include_snippets": True})
        assert result["original_opens"] == result["original_bytes"] == 0, query
        report = result["result"]
        assert hit_ids(report) == expected, (query, report)
        assert report["coverage"]["unknown_metadata"] == 1
        assert report["coverage"]["catalog_only"] == 1
        if unknown is not None:
            assert report["coverage"]["unknown"] == unknown, (query, report)
        if "relation::" not in query and "is::" not in query:
            assert report["coverage"]["unknown_relationships"] == 0
            assert report["coverage"]["unknown_text"] == 0
            assert "incomplete_index" not in report["coverage"]["warnings"]
        assert not report["notice_groups"] and all("excerpts" not in hit for hit in report["hits"])
        assert status_sequence(request, query, limit=1) == status_sequence(request, query)
    native = f"{proposed} AND in::fulltext:'DTLS'"
    hybrid = f'{proposed} AND in::fulltext:"DTLS"'
    for query in (native, hybrid):
        result = page(request, query, include_snippets=True)
        assert hit_ids(result) == [102]
        excerpts = result["hits"][0]["excerpts"]
        assert excerpts
        for excerpt in excerpts:
            assert excerpt["content"].encode() == CONTENT[excerpt["start_byte"]:excerpt["end_byte"]]
        assert result["coverage"]["unknown_metadata"] == 1
    for query in (proposed, f"NOT({proposed})", f'{proposed} OR in::title:"Synthetic XML classification"'):
        # The added false branch forces hybrid without changing final truth.
        equivalent = f'({query}) OR (in::title:"no such title" AND in::fulltext:"absent")'
        hits, totals = status_sequence(request, query, limit=1)
        mixed_hits, mixed = status_sequence(request, equivalent, limit=1)
        assert hits == mixed_hits
        for key in ("evaluated", "unknown", "unknown_metadata", "unknown_relationships"):
            assert totals[key] == mixed[key], (query, totals, mixed)
    for query, code in [("status::'x'", "invalid_query_syntax"),
                        ('status::"   "', "invalid_query_syntax"),
                        ('status::"é"', "invalid_query_syntax"),
                        ('status::"' + "a" * 129 + '"', "query_too_complex")]:
        assert expect_error(request, query, code)["span"] == [8, len(query.encode())]
    terms = " ".join(f"word{n}" for n in range(64))
    prefix = proposed + " AND "
    assert not page(request, prefix + f"in::title:'{terms}'")["hits"]
    over = prefix + f"in::title:'{terms} extra'"
    assert expect_error(request, over, "query_too_complex")["span"] == [len(prefix), len(over)]
    assert "unknown_metadata" not in page(request, 'in::title:"TLS"')["coverage"]
    print("RFC categorical status, Boolean coverage, zero body opens and native/hybrid parity passed", flush=True)


def check_text_search_limits(project):
    result = project.sql("""
        SELECT count(*) FILTER (WHERE lexeme='tailword' AND positions=ARRAY[16383]::smallint[])
            || ':' || max(cardinality(positions)) FILTER (WHERE lexeme='word')
        FROM unnest(to_tsvector('pg_catalog.simple', repeat('word ',17000) || 'tailword'))
    """, phase1.SERVE)
    assert result == "1:255", result
    assert project.sql("SELECT length(to_tsvector('pg_catalog.simple', repeat('z',2048)))",
                       phase1.SERVE) == "0"


def check_corrupt_original(project, request, generation):
    digest = project.sql(f"SELECT encode(d.txt_digest,'hex') FROM rfc.generation_documents m "
                         "JOIN rfc.document_versions d ON d.identity=m.document_version "
                         f"WHERE m.generation_id={generation} AND m.rfc_id=102")
    path = f"/mirror/blobs/blake3/{digest[:2]}/{digest}"
    flip = ('chmod 0644 "$1"; printf "%s" "$2" | dd of="$1" bs=1 count=1 conv=notrunc 2>/dev/null; '
            'chmod 0444 "$1"')
    query = 'in::title:"Catalog" AND !in::fulltext:"never found"'
    project.run("run", "--rm", "--no-deps", "volume-admin", flip, "--", path, "X")
    try:
        result = page(request, query)
        assert result["hits"] == [] and result["coverage"]["unknown"] == 1
        native = request({"query": "in::fulltext:'TLS'"})
        assert 102 in hit_ids(native["result"]) and native["original_bytes"] == 0
    finally:
        project.run("run", "--rm", "--no-deps", "volume-admin", flip, "--", path, "O")
    assert hit_ids(page(request, query)) == [102]


def check_pagination(project, request, first):
    query = 'in::title:"" OR is::obsoleted:true'
    expect_error(request, query, "invalid_query_syntax")
    query = 'is::obsoleted:true OR !is::obsoleted:true'
    result = page(request, query, limit=1)
    assert hit_ids(result) == [100] and result["generation_id"] == str(first)
    cursor = result["next_cursor"]
    expect_error(request, query, "cursor_invalid", limit=2, cursor=cursor)
    expect_error(request, '!is::obsoleted:true', "cursor_invalid", limit=1, cursor=cursor)
    expect_error(request, query, "cursor_invalid", limit=1, cursor=("A" if cursor[0] != "A" else "B") + cursor[1:])
    decoded = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
    payload = json.loads(decoded[:-48])
    payload["expiry"] = 1
    raw = json.dumps(payload).encode()
    tag = hmac.digest(project.key_file.read_bytes(), raw, hashlib.sha384)
    expired = base64.urlsafe_b64encode(raw + tag).decode().rstrip("=")
    expect_error(request, query, "cursor_expired", limit=1, cursor=expired)

    status_query = 'status::"PROPOSED STANDARD"'
    status_first = page(request, status_query, limit=1)
    assert hit_ids(status_first) == [100] and status_first["next_cursor"]
    status_cursor = status_first["next_cursor"]
    hybrid_query = status_query + ' OR (in::title:"no such title" AND in::fulltext:"absent")'
    hybrid_first = page(request, hybrid_query, limit=1)
    assert hit_ids(hybrid_first) == [100] and hybrid_first["next_cursor"]
    hybrid_cursor = hybrid_first["next_cursor"]
    expect_error(request, hybrid_query.replace("PROPOSED STANDARD", "HISTORIC"),
                 "cursor_invalid", limit=1, cursor=hybrid_cursor)
    expect_error(request, 'status::"HISTORIC"', "cursor_invalid", limit=1, cursor=status_cursor)
    phase3.changed_catalog(project, "new generation title")
    set_catalog_status(project, 102, "INTERNET STANDARD")
    second = int(project.reconcile()["generation_id"])
    project.activate(second, 1)
    status_cont = page(request, 'status::" proposed standard "', limit=1, cursor=status_cursor)
    assert (hit_ids(status_cont), status_cont["generation_id"], status_cont["publication_sequence"]) == ([102], str(first), "1")
    assert hit_ids(page(request, status_query)) == [100]
    hybrid_cont = page(request, hybrid_query.replace("PROPOSED STANDARD", " proposed standard "),
                       limit=1, cursor=hybrid_cursor)
    assert (hit_ids(hybrid_cont), hybrid_cont["generation_id"], hybrid_cont["publication_sequence"]) == ([102], str(first), "1")
    assert status_sequence(request, hybrid_query, limit=1)[0] == [100]
    continuation = page(request, query, limit=1, cursor=cursor)
    assert (continuation["generation_id"], continuation["publication_sequence"], hit_ids(continuation)) == (str(first), "1", [101])
    all_ids = [100, 101]
    while continuation["next_cursor"]:
        continuation = page(request, query, limit=1, cursor=continuation["next_cursor"])
        assert continuation["publication_sequence"] == "1"
        all_ids.extend(hit_ids(continuation))
    assert all_ids == [100, 101, 102, 105, 2119, 8174, 9110]
    assert hit_ids(page(request, 'in::title:"new generation title"')) == [101]
    project.activate(first, 2, "rollback")
    assert page(request, query, limit=1)["publication_sequence"] == "3"
    assert hit_ids(page(request, status_query)) == [100, 102]
    assert status_sequence(request, hybrid_query, limit=1)[0] == [100, 102]
    assert page(request, hybrid_query, limit=1, cursor=hybrid_cursor)["publication_sequence"] == "1"
    assert page(request, query, limit=1, cursor=cursor)["publication_sequence"] == "1"
    project.activate(second, 3, "rollback")
    # Fast-forward only this private fixture through the lifecycle to its tombstone.
    project.sql("BEGIN; SET LOCAL ROLE rfc_owner; "
                f"UPDATE rfc.generations SET state='deleting' WHERE id={first}; "
                f"UPDATE rfc.generations SET state='deleted' WHERE id={first}; COMMIT")
    expect_error(request, query, "generation_unavailable", limit=1, cursor=cursor)
    expect_error(request, status_query, "generation_unavailable", limit=1, cursor=status_cursor)
    expect_error(request, hybrid_query, "generation_unavailable", limit=1, cursor=hybrid_cursor)
    return second


def check_timeout(project, request):
    with subprocess.Popen(project.psql(), env=project.env, text=True,
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as lock:
        lock.stdin.write("BEGIN; LOCK rfc.rfc_relations IN ACCESS EXCLUSIVE MODE;\n\\echo locked\n")
        lock.stdin.flush()
        try:
            assert select.select([lock.stdout], [], [], 5)[0] and lock.stdout.readline().strip() == "locked"
            with ThreadPoolExecutor(max_workers=1) as work:
                reply = work.submit(expect_error, request, "relation::updates:100", "deadline_exceeded")
                pids = phase3.wait_for_readers(project.sql, "wait_event_type='Lock'")
                assert len(pids) == 1, pids
                result = reply.result()
                assert result["elapsed_us"] < 15_000_000, result
        finally:
            lock.communicate("ROLLBACK;\n", timeout=10)
    phase3.assert_readers_idle(project.sql, gone=pids)
    assert 102 in hit_ids(page(request, "relation::updates:100"))


KINDS = ("normative_reference", "informative_reference", "unclassified_reference", "updates", "obsoletes")
FAMILIES = ("all_references", "classified_references", "updates", "obsoletes")
GRAPH_IDS = tuple(range(10000, 10012))
OPERATORS = {
    "references": ("all_references", KINDS[:3]),
    "normative_reference": ("classified_references", KINDS[:1]),
    "informative_reference": ("classified_references", KINDS[1:2]),
    "updates": ("updates", ("updates",)),
    "obsoletes": ("obsoletes", ("obsoletes",)),
}
INVERSES = ("referenced_by", "normative_referenced_by", "informative_referenced_by", "updated_by", "obsoleted_by")


def graph_rights(project, base, template, start, end):
    sample = json.loads(project.sql(f"""
        SELECT evidence FROM rfc.source_rights WHERE generation_id={base} AND rfc_id={template}
    """))
    policies = [dict(sample, rfc=rfc,
                     metadata=hashlib.sha256(f"phase4-metadata-{rfc}".encode()).hexdigest(),
                     attribution=f"rfc{rfc}.txt, synthetic fixture",
                     search=True, whole=None, pages=False, quotes=[], notices=[], diagnostics=[])
                for rfc in range(start, end + 1)]
    payload = [json.dumps(policy, ensure_ascii=True, separators=(",", ":")) for policy in policies]
    digests = subprocess.run(project.operation("sync", "source-rights-digests"), env=project.env,
                             text=True, input="\n".join(payload) + "\n", capture_output=True,
                             check=True, timeout=90).stdout.splitlines()
    return "\n".join(f"{policy['rfc']}\t{digest}\t{data}"
                     for policy, digest, data in zip(policies, digests, payload, strict=True))


def seed(project, base, sequence, start, end, edges, coverage, bulk=False):
    generation = int(project.sql("INSERT INTO rfc.generations (parser_version,index_version) "
                                 f"SELECT parser_version,index_version FROM rfc.generations WHERE id={base} RETURNING id"))
    copy_fields = ("rfc_id,document_version,metadata_identity,catalog_observation,txt_observation,"
                   "title,stream,publication_date,current_status,publication_month,rfcxml_observation")
    template = 105 if bulk else 102
    # Explicit synthetic values not emitted by the normal catalog parser.
    statuses = """CASE mod(n,8) WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN '   '
        WHEN 3 THEN ' Proposed Standard ' WHEN 4 THEN 'INTERNET STANDARD'
        WHEN 5 THEN 'FUTURE %_ LABEL' WHEN 6 THEN 'HISTORIC' ELSE 'INFORMATIONAL' END"""
    rights = graph_rights(project, base, template, start, end)
    seed_edges = (
        f"SELECT {generation}, n, 'obsoletes', 10000+mod(n,12) FROM generate_series({start},{end}) n "
        f"UNION ALL SELECT {generation}, {start}, 'obsoletes', 102"
        if bulk else "VALUES " + ",".join(f"({generation},{a},'{kind}',{b})" for a, kind, b in edges)
    )
    assignments = ("" if bulk else "VALUES " + ",".join(
        f"({rfc},'{kind}','{state}')" for (rfc, kind), state in coverage.items()))
    covered = ("CASE WHEN family='obsoletes' THEN 'complete' ELSE 'unavailable' END" if bulk
               else "coalesce(s.state, 'unavailable')")
    coverage_join = ("" if bulk else f"LEFT JOIN ({assignments}) s(rfc_id, kind, state) ON (s.rfc_id,s.kind)=(n,family)")
    titles = ("CASE WHEN n BETWEEN 19001 AND 19003 THEN 'Oversized node '||n "
              "ELSE 'Graph node '||n END" if bulk else "'Graph node '||n")
    streams = ("CASE WHEN n BETWEEN 19001 AND 19003 THEN repeat('~',92000) ELSE stream END"
               if bulk else "stream")
    script = f"""
        BEGIN;
        SELECT pg_advisory_xact_lock(-1::bigint);
        CREATE TEMP TABLE graph_rights (rfc_id integer PRIMARY KEY, identity text, evidence jsonb);
        COPY graph_rights FROM STDIN;
{rights}
\\.
        INSERT INTO rfc.rfc_identities SELECT n FROM generate_series({start},{end}) n;
        INSERT INTO rfc.source_observations (identity,kind,source_url,observed_at,fetched_at,raw_digest,https_verification,capture_only)
          SELECT sha256(convert_to('phase4-txt-'||n,'UTF8')), 'txt',
                 'https://www.rfc-editor.org/rfc/rfc'||n||'.txt', now(), now(), d.txt_digest, 'verified', true
          FROM generate_series({start},{end}) n CROSS JOIN rfc.generation_documents m
          JOIN rfc.document_versions d ON d.identity=m.document_version
          WHERE m.generation_id={base} AND m.rfc_id={template};
        INSERT INTO rfc.document_versions (identity,rfc_id,txt_digest,byte_length,parser_version,index_version,encoding,
                 indexing_state,notice_state,notice_policy,index_identity,section_state,line_starts)
          SELECT sha256(convert_to('phase4-doc-'||n,'UTF8')), n, d.txt_digest, d.byte_length, d.parser_version,
                 d.index_version, d.encoding, d.indexing_state, 'unavailable', 'metadata_only', d.index_identity,
                 d.section_state, d.line_starts
          FROM generate_series({start},{end}) n CROSS JOIN rfc.generation_documents m
          JOIN rfc.document_versions d ON d.identity=m.document_version
          WHERE m.generation_id={base} AND m.rfc_id={template};
        INSERT INTO rfc.document_lexemes
          SELECT sha256(convert_to('phase4-doc-'||n,'UTF8')), l.lexeme
          FROM generate_series({start},{end}) n CROSS JOIN rfc.generation_documents m
          JOIN rfc.document_lexemes l ON l.document_version=m.document_version
          WHERE m.generation_id={base} AND m.rfc_id={template};
        {f"INSERT INTO rfc.document_lexemes VALUES (sha256(convert_to('phase4-doc-{end}','UTF8')), 'tailfixture');" if bulk else ""}
        UPDATE rfc.document_versions SET sealed=true WHERE rfc_id BETWEEN {start} AND {end};
        INSERT INTO rfc.generation_ingestion
          SELECT {generation},scope,catalog_before,catalog_after,policy_registry,catalog_only
          FROM rfc.generation_ingestion WHERE generation_id={base};
        INSERT INTO rfc.generation_audit
          SELECT {generation},sha256(convert_to('phase4-selection-{generation}','UTF8')),inventory,policy,
                 array(SELECT rfc FROM (SELECT rfc_id::integer rfc FROM rfc.generation_documents
                     WHERE generation_id={base} UNION ALL SELECT generate_series({start},{end})) ids ORDER BY rfc),
                 {sequence}, (extract(epoch FROM now())*1000000)::bigint,
                 (extract(epoch FROM now())*1000000)::bigint+3600000000,true
          FROM rfc.generation_audit WHERE generation_id={base};
        -- This search-only fixture clones canonical bytes and synthesizes graph/proof rows.
        INSERT INTO rfc.generation_source_evidence (generation_id,selection,rfc_id,txt_observation,
            document_version,txt_digest,byte_length,method,receipt,rsync_url,started_us,observed_us,
            checksum_choice,rfcxml_outcome,rfcxml_observation)
          SELECT a.generation_id,a.selection,e.rfc_id,e.txt_observation,e.document_version,e.txt_digest,
                 e.byte_length,'rsync_checksum_match',a.selection,e.rsync_url,a.started_us,a.started_us,
                 'auto',e.rfcxml_outcome,e.rfcxml_observation
          FROM rfc.generation_source_evidence e CROSS JOIN rfc.generation_audit a
          WHERE e.generation_id={base} AND a.generation_id={generation}
          UNION ALL
          SELECT a.generation_id,a.selection,d.rfc_id,sha256(convert_to('phase4-txt-'||d.rfc_id,'UTF8')),
                 d.identity,d.txt_digest,d.byte_length,'rsync_checksum_match',a.selection,
                 'rsync://rsync.rfc-editor.org/rfcs-text-only/rfc'||d.rfc_id||'.txt',a.started_us,a.started_us,
                 'auto','not_found',NULL
          FROM rfc.document_versions d CROSS JOIN rfc.generation_audit a
          WHERE d.rfc_id BETWEEN {start} AND {end} AND a.generation_id={generation};
        INSERT INTO rfc.generation_documents (generation_id,{copy_fields})
          SELECT {generation},{copy_fields} FROM rfc.generation_documents WHERE generation_id={base};
        INSERT INTO rfc.generation_documents (generation_id,{copy_fields})
          SELECT {generation},n,sha256(convert_to('phase4-doc-'||n,'UTF8')),
                 sha256(convert_to('phase4-metadata-'||n,'UTF8')),catalog_observation,
                 sha256(convert_to('phase4-txt-'||n,'UTF8')),{titles},{streams},
                 publication_date,{statuses},publication_month,NULL
          FROM generate_series({start},{end}) n CROSS JOIN rfc.generation_documents
          WHERE generation_id={base} AND rfc_id={template};
        INSERT INTO rfc.source_rights
          SELECT {generation},rfc_id,identity,evidence FROM rfc.source_rights WHERE generation_id={base}
          UNION ALL
          SELECT {generation},rfc_id,decode(identity,'hex'),evidence FROM graph_rights;
        INSERT INTO rfc.rfc_relations
          SELECT {generation},source_rfc,kind,target_rfc FROM rfc.rfc_relations WHERE generation_id={base};
        INSERT INTO rfc.rfc_relations {seed_edges};
        INSERT INTO rfc.edge_evidence
          SELECT {generation},source_rfc,kind,target_rfc,evidence FROM rfc.edge_evidence WHERE generation_id={base};
        INSERT INTO rfc.edge_evidence
          SELECT e.generation_id,e.source_rfc,e.kind,e.target_rfc,p.evidence
          FROM rfc.rfc_relations e CROSS JOIN (
              SELECT DISTINCT evidence FROM rfc.edge_evidence WHERE generation_id={base} ORDER BY evidence LIMIT 2
          ) p WHERE e.generation_id={generation} AND e.source_rfc BETWEEN {start} AND {end};
        INSERT INTO rfc.relation_coverage
          SELECT {generation}, scope, rfc_id, family,
                 CASE WHEN scope='catalog' AND family='obsoletes' THEN 'partial' ELSE state END
          FROM rfc.relation_coverage WHERE generation_id={base};
        INSERT INTO rfc.relation_coverage
          SELECT {generation}, 'document', n, family, ({covered})::rfc.coverage_state
          FROM generate_series({start},{end}) n CROSS JOIN unnest(ARRAY{list(FAMILIES)}) family
          {coverage_join};
        COMMIT;
    """
    run(project.psql(), env=project.env, input=script, stdout=subprocess.DEVNULL)
    run(project.search_command("sync", str(generation)), env=project.env, timeout=35)
    project.activate(generation, sequence)
    return generation


def oracle(graph, predicate, rfc):
    edges, coverage = graph
    name, *arguments = predicate
    if name == "status":
        label = (None, None, None, "PROPOSED STANDARD", "INTERNET STANDARD",
                 "FUTURE %_ LABEL", "HISTORIC", "INFORMATIONAL")[rfc % 8]
        return None if label is None else label == arguments[0].strip(" ").upper()
    if name == "NOT":
        value = oracle(graph, arguments[0], rfc)
        return None if value is None else not value
    if name in ("AND", "OR"):
        values = [oracle(graph, child, rfc) for child in arguments]
        decisive = name == "OR"
        return decisive if decisive in values else None if None in values else not decisive
    if name == "is":
        known = any(kind == "obsoletes" and target == rfc for _, kind, target in edges)
        return arguments[0] if known else None
    remote = arguments[0]
    if name in INVERSES:
        name = tuple(OPERATORS)[INVERSES.index(name)]
        source, target = remote, rfc
    else:
        source, target = rfc, remote
    family, kinds = OPERATORS[name]
    if any((source, kind, target) in edges for kind in kinds):
        return True
    if family == "classified_references" and (source, "unclassified_reference", target) in edges:
        return None
    return False if coverage.get((source, family)) == "complete" else None


def render(predicate):
    name, *arguments = predicate
    if name == "NOT":
        return f"NOT({render(arguments[0])})"
    if name in ("AND", "OR"):
        return "(" + f" {name} ".join(map(render, arguments)) + ")"
    if name == "status":
        return "status::" + json.dumps(arguments[0])
    if name == "is":
        return f"is::obsoleted:{str(arguments[0]).lower()}"
    return f"relation::{name}:{arguments[0]}"


def seeded_graph_and_benchmark(project, request, base):
    rng = random.Random(918)
    edges = {(rfc, kind, rng.choice(GRAPH_IDS)) for rfc in GRAPH_IDS for kind in KINDS if rng.randrange(3) == 0}
    coverage = {(number, family): rng.choice(("complete", "partial", "unavailable"))
                for number in GRAPH_IDS for family in FAMILIES if rng.randrange(6) != 0}
    assert {kind for _, kind, _ in edges} == set(KINDS)
    graph = seed(project, base, 4, GRAPH_IDS[0], GRAPH_IDS[-1], sorted(edges), coverage)
    assert int(project.sql(f"SELECT count(*) FROM rfc.edge_evidence WHERE generation_id={graph} AND source_rfc>=10000")) == 2 * len(edges)
    candidates = [(operator, remote) for operator in (*OPERATORS, *INVERSES) for remote in GRAPH_IDS]
    observed = set()
    for operator in (*OPERATORS, *INVERSES):
        targeted = [entry for entry in candidates if entry[0] == operator
                    and any(oracle((edges, coverage), entry, rfc) is True for rfc in GRAPH_IDS)]
        assert targeted, operator
        observed.add(targeted[0])
    observed.update([("is", True), ("is", False), ("normative_referenced_by", 99999)])

    def ast(depth):
        if not depth or rng.randrange(3) == 0:
            return rng.choice(candidates)
        if rng.randrange(3) == 0:
            return ("NOT", ast(depth - 1))
        return (rng.choice(("AND", "OR")), ast(depth - 1), ast(depth - 1))

    expressions = sorted(observed) + [("NOT", leaf) for leaf in sorted(observed)] + [ast(4) for _ in range(80)]
    combinations = {}
    for leaf in candidates:
        combinations[leaf] = tuple(oracle((edges, coverage), leaf, rfc) for rfc in GRAPH_IDS)
    for op in ("AND", "OR"):
        for first in (True, False, None):
            for second in (True, False, None):
                left = next(leaf for leaf, truth in combinations.items() if truth[0] is first)
                right = next(leaf for leaf, truth in combinations.items() if truth[0] is second)
                expressions.append((op, left, right))
    for expression in expressions:
        expected = [(rfc, oracle((edges, coverage), expression, rfc)) for rfc in GRAPH_IDS]
        query = 'in::title:"Graph node " AND (' + render(expression) + ")"
        result = page(request, query)
        assert hit_ids(result) == [rfc for rfc, truth in expected if truth is True], (query, result)
        assert result["coverage"]["unknown"] == sum(truth is None for _, truth in expected), (query, result)
    assert hit_ids(page(request, 'in::title:"Graph node " AND depend::id:10000')) == hit_ids(
        page(request, 'in::title:"Graph node " AND relation::references:10000'))
    print(f"Compared {len(expressions)} generated/known ASTs with the independent graph evaluator", flush=True)

    blank_query = 'in::title:"Graph node " AND status::"PROPOSED STANDARD"'
    blank_hits, blank_totals = status_sequence(request, blank_query, limit=1)
    assert blank_hits == [rfc for rfc in GRAPH_IDS if rfc % 8 == 3]
    assert blank_totals["unknown_metadata"] == 1 + sum(rfc % 8 in (0, 1, 2) for rfc in GRAPH_IDS)
    assert blank_totals["unknown"] == sum(rfc % 8 in (0, 1, 2) for rfc in GRAPH_IDS)
    mixed_hits, mixed_totals = status_sequence(
        request, f'({blank_query}) OR (in::title:"no such title" AND in::fulltext:"absent")', limit=1)
    assert mixed_hits == blank_hits
    for key in ("evaluated", "unknown", "unknown_metadata", "unknown_relationships"):
        assert mixed_totals[key] == blank_totals[key]
    assert hit_ids(page(request, 'status::"future %_ label"')) == [rfc for rfc in GRAPH_IDS if rfc % 8 == 5]

    # Combine nullable status and independently generated relation evidence.
    status_leaves = [("status", label) for label in
                     (" proposed standard ", "INTERNET STANDARD", "FUTURE %_ LABEL", "HISTORIC", "INFORMATIONAL")]
    status_expressions = [("AND", left, right) for left, right in zip(status_leaves, reversed(status_leaves))]
    status_expressions += [("OR", leaf, ("NOT", leaf)) for leaf in status_leaves]
    mixed_expressions = status_expressions + [("OR", leaf, ("NOT", relation))
                                              for leaf, relation in zip(status_leaves, sorted(observed))]
    text_unknown = page(request, 'in::fulltext:"absent"')["coverage"]["unknown_text"]
    for expression in mixed_expressions:
        query = 'in::title:"Graph node " AND (' + render(expression) + ")"
        truths = [(rfc, oracle((edges, coverage), expression, rfc)) for rfc in GRAPH_IDS]
        expected_hits = [rfc for rfc, truth in truths if truth is True]
        hits, totals = status_sequence(request, query, limit=1)
        assert hits == expected_hits
        assert totals["evaluated"] == 19
        assert totals["unknown"] == sum(truth is None for _, truth in truths)
        assert totals["unknown_metadata"] == blank_totals["unknown_metadata"]
        assert totals["unknown_text"] == 0
        hybrid = f'({query}) OR (in::title:"no such title" AND in::fulltext:"absent")'
        hybrid_hits, hybrid_totals = status_sequence(request, hybrid, limit=1)
        assert hybrid_hits == hits
        assert hybrid_totals["unknown_text"] == text_unknown
        if expression in status_expressions:
            assert totals["unknown_relationships"] == 0
        for key in ("evaluated", "unknown", "unknown_metadata", "unknown_relationships"):
            assert hybrid_totals[key] == totals[key], (query, totals, hybrid_totals)

    if project.baseline_driver:
        with search_session(project, project.baseline_driver) as baseline:
            for query in ('in::title:"Graph node "', 'in::fulltext:"DTLS"'):
                for issuer, receiver in ((baseline, request), (request, baseline)):
                    first = page(issuer, query, limit=5)
                    assert first["next_cursor"]
                    expected = search_chain(issuer, query, first, limit=5)
                    resumed = search_chain(receiver, query, first, limit=5)
                    assert expected == resumed, query
        print("Complete bidirectional legacy chains passed on the small graph", flush=True)

    # 7 original fixture members and 12 graph members are carried forward.
    large = seed(project, graph, 5, 10012, 19992, (), {}, bulk=True)
    assert int(project.sql(f"SELECT count(*) FROM rfc.generation_documents WHERE generation_id={large}")) == 10_000
    project.sql("ANALYZE rfc.generation_documents; ANALYZE rfc.rfc_relations; ANALYZE rfc.document_lexemes")
    absent = "relation::references:1"
    tail = "in::fulltext:'tailfixture'"
    byte_bound = 'in::fulltext:"never found in the fixture"'
    first = page(request, absent)
    assert not first["scan_truncated"] and first["hits"] == [] and first["coverage"]["evaluated"] == 10_000
    assert first["next_cursor"] is None
    late = page(request, tail, limit=1)
    assert hit_ids(late) == [19992] and late["next_cursor"] is None and not late["scan_truncated"]
    assert late["coverage"]["evaluated"] == 10_000
    native_page = page(request, "in::fulltext:'tailfixture' OR in::title:\"Graph node 18000\"", limit=1)
    assert hit_ids(native_page) == [18000] and native_page["next_cursor"]
    next_page = page(request, "in::fulltext:'tailfixture' OR in::title:\"Graph node 18000\"",
                     limit=1, cursor=native_page["next_cursor"])
    assert hit_ids(next_page) == [19992] and next_page["next_cursor"] is None
    assert native_page["coverage"]["evaluated"] + next_page["coverage"]["evaluated"] == 10_000
    oversized = 'in::title:"Oversized node "'
    first = page(request, oversized)
    assert first["response_truncated"] and hit_ids(first) == [19001, 19002]
    second = page(request, oversized, cursor=first["next_cursor"])
    assert hit_ids(second) == [19003] and second["next_cursor"] is None
    assert first["coverage"]["evaluated"] + second["coverage"]["evaluated"] == 10_000
    status_oversized = 'in::title:"Oversized node " AND (status::"PROPOSED STANDARD" OR in::title:"Oversized node ")'
    result = page(request, status_oversized)
    assert result["response_truncated"] and hit_ids(result) == [19001, 19002]
    assert status_sequence(request, status_oversized, limit=1) == status_sequence(request, status_oversized)
    mixed_status = 'status::"PROPOSED STANDARD" AND ' + byte_bound
    partial = page(request, mixed_status)
    assert partial["scan_truncated"] and partial["coverage"]["unknown_metadata"] > 0
    # A definite false title masks every final UNKNOWN but not metadata coverage.
    masked = mixed_status + ' AND in::title:"no such title"'
    hits, counts = status_sequence(request, masked, limit=100)
    assert hits == [] and counts["evaluated"] == 10_000
    assert counts["unknown"] == counts["unknown_relationships"] == 0
    assert counts["unknown_metadata"] == 1 + sum(n % 8 in (0, 1, 2) for n in range(10000, 19993))
    first = page(request, byte_bound)
    assert first["scan_truncated"] and first["hits"] == [] and 0 < first["coverage"]["evaluated"] < 512
    assert partial["coverage"]["evaluated"] == first["coverage"]["evaluated"]
    expensive = " OR ".join(f'in::fulltext:"missing {number}"' for number in range(64))
    indexed = page(request, expensive)
    project.sql("UPDATE rfc.byte_index_control SET read_enabled=false")
    comparison = page(request, expensive)
    assert comparison["scan_truncated"] and comparison["coverage"]["evaluated"] < first["coverage"]["evaluated"]
    assert indexed["hits"] == comparison["hits"] == []
    assert indexed["coverage"]["evaluated"] > comparison["coverage"]["evaluated"]
    print("Exact comparison budget evaluated "
          f"{comparison['coverage']['evaluated']} RFCs with fallback and "
          f"{indexed['coverage']['evaluated']} with sealed postings", flush=True)

    for label, query in [
        ("status_only", 'status::"PROPOSED STANDARD"'),
        ("status_title", 'status::"PROPOSED STANDARD" AND in::title:"Graph node "'),
        ("status_relation", 'status::"PROPOSED STANDARD" AND relation::references:1'),
        ("title_token", "in::title:'graph node'"),
        ("inbound_obsolescence", "is::obsoleted:true"),
        ("row_budget", absent),
        ("late_token", tail),
        ("common_token", "in::fulltext:'large'"),
        ("maximum_terms", "in::fulltext:'" + " ".join(f"word{n}" for n in range(64)) + "'"),
        ("original_byte_budget", byte_bound),
        ("comparison_budget", expensive),
    ]:
        timings = []
        for _ in range(7):
            result = request({"query": query})
            assert "result" in result, (label, result)
            timings.append(result["elapsed_us"] / 1000)
        timings = sorted(timings[1:])
        print(f"{label}: median={statistics.median(timings):.2f} ms max={timings[-1]:.2f} ms "
              f"evaluated={result['result']['coverage']['evaluated']}", flush=True)
        if label in ("status_only", "status_title", "status_relation", "title_token", "inbound_obsolescence", "row_budget", "late_token", "common_token"):
            plan = request({"explain": query})
            assert "result" in plan, plan
            sample = "\n".join(plan["result"])
            assert "generation_documents" in sample and "source_observations" not in sample, sample
            assert "generation_source_evidence" not in sample, sample
            if label == "late_token":
                assert "document_lexemes" in sample, sample
                lookup = """SELECT document_version FROM rfc_public_read.document_lexemes
                            WHERE lexeme COLLATE pg_catalog."C" = 'tailfixture'"""
                assert len(project.sql(lookup, role=phase1.SERVE).splitlines()) == 1
                index_plan = project.sql("EXPLAIN (ANALYZE, BUFFERS) " + lookup, role=phase1.SERVE)
                assert "document_lexemes_lookup" in index_plan, index_plan
            print(label + " EXPLAIN (ANALYZE, BUFFERS)\n" + sample, flush=True)
    if project.baseline_driver:
        with search_session(project, project.baseline_driver) as baseline:
            for query in ('in::title:"Graph node "', 'in::fulltext:"large fixture"'):
                for issuer, receiver in ((baseline, request), (request, baseline)):
                    first = page(issuer, query, limit=1)
                    assert first["next_cursor"]
                    expected = page(issuer, query, limit=1, cursor=first["next_cursor"])
                    resumed = page(receiver, query, limit=1, cursor=first["next_cursor"])
                    assert resumed == expected, (query, expected, resumed)
            print("Legacy native and hybrid cursors resumed in both directions", flush=True)
            for query in (absent, tail, "in::title:'graph node 18000'"):
                durations = [[], []]
                for iteration in range(7):
                    for idx, engine in enumerate((baseline, request)):
                        reply = engine({"query": query})
                        assert "result" in reply
                        if iteration:
                            durations[idx].append(reply["elapsed_us"] / 1000)
                print(json.dumps({"query": query, "baseline_median_ms": statistics.median(durations[0]),
                                  "current_median_ms": statistics.median(durations[1]),
                                  "baseline_max_ms": max(durations[0]),
                                  "current_max_ms": max(durations[1])}), flush=True)
            for query in (absent, tail, "in::title:'graph node 18000'", "relation::obsoletes:10000",
                          "!(relation::normative_reference:10001 OR in::fulltext:'TLS')"):
                report = [complete_sequence(engine, query) for engine in (baseline, request)]
                assert report[0]["semantic"] == report[1]["semantic"], (query, report)
                print(json.dumps({"query": query, "baseline": report[0]["metrics"],
                                  "native": report[1]["metrics"]}), flush=True)
    project.sql("ALTER ROLE rfc_serve IN DATABASE rfc SET temp_file_limit='0'")
    try:
        with search_session(project) as constrained:
            result = constrained({"query": absent, "force_spill": True})
            assert result.get("error") == "resource_limit_exceeded", result
            phase3.assert_readers_idle(project.sql)
    finally:
        project.sql("ALTER ROLE rfc_serve IN DATABASE rfc SET temp_file_limit='32MB'")
    # The projected relationship plan can use temporary space at normal work_mem.
    with search_session(project) as recovered:
        assert page(recovered, absent)["coverage"]["evaluated"] == 10_000


def search_chain(request, query, first, *, limit):
    result, pages, ids = first, [], []
    while True:
        ids.extend(hit_ids(result))
        pages.append({key: value for key, value in result.items() if key != "next_cursor"})
        token = result["next_cursor"]
        if token is None:
            break
        assert len(pages) < 100
        result = page(request, query, limit=limit, cursor=token)
    assert ids == sorted(set(ids))
    return pages


def complete_sequence(request, query):
    matches, warnings = [], set()
    totals = dict.fromkeys(("evaluated", "unknown", "unknown_text", "unknown_relationships"), 0)
    times = []
    first_nonempty = None
    cursor = None
    while True:
        reply = request({"query": query, "limit": 100, "cursor": cursor})
        assert "result" in reply, (query, reply)
        times.append(reply["elapsed_us"])
        result = reply["result"]
        matches.extend(result["hits"])
        if matches and first_nonempty is None:
            first_nonempty = sum(times)
        warnings.update(result["coverage"]["warnings"])
        for name in totals:
            totals[name] += result["coverage"][name]
        cursor = result["next_cursor"]
        if not cursor:
            break
        assert len(times) <= 200, query
    return {"semantic": (matches, totals, warnings, result["coverage"]["catalog_only"]),
            "metrics": {"calls": len(times), "first_nonempty_us": first_nonempty,
                        "total_us": sum(times), "max_us": max(times)}}


def check_numbered_lookup(project, generation):
    # Independent, unsealed synthetic index rows. Do not alter a published version.
    versions = ["a1" * 32, "a2" * 32]
    try:
        project.sql(f"""
            INSERT INTO rfc.rfc_identities VALUES (999990), (999991);
            INSERT INTO rfc.document_versions
                (identity,rfc_id,txt_digest,byte_length,parser_version,index_version,encoding,
                 indexing_state,notice_state,notice_policy,index_identity,section_state,line_starts)
            SELECT decode(v.hex,'hex'),v.id,d.txt_digest,d.byte_length,d.parser_version,d.index_version,
                   d.encoding,d.indexing_state,d.notice_state,d.notice_policy,d.index_identity,
                   d.section_state,d.line_starts
            FROM (VALUES ('{versions[0]}',999990),('{versions[1]}',999991)) v(hex,id)
            CROSS JOIN rfc.generation_documents m
            JOIN rfc.document_versions d ON d.identity=m.document_version
            WHERE m.generation_id={generation} AND m.rfc_id=102;
            INSERT INTO rfc.sections
                (document_version,blob_length,section_id,ordinal,depth,display_number,heading_text,
                 start_byte,end_byte,heading_start_byte,heading_end_byte,parse_state)
            SELECT d.identity,d.byte_length,'s-'||n,n,0,
                   CASE WHEN n=12 THEN '01' ELSE '1' END,'synthetic',n,n+1,n,n+1,'partial'
            FROM rfc.document_versions d CROSS JOIN generate_series(0,12) n
            WHERE d.identity=decode('{versions[0]}','hex') ORDER BY n DESC;
            INSERT INTO rfc.sections
                (document_version,blob_length,section_id,ordinal,depth,display_number,heading_text,
                 start_byte,end_byte,heading_start_byte,heading_end_byte,parse_state)
            SELECT identity,byte_length,'other',0,0,'1','synthetic',20,21,20,21,'partial'
            FROM rfc.document_versions WHERE identity=decode('{versions[1]}','hex');
        """)
        def check_lookup(version, number, expected, role="sync"):
            reply = json.loads(subprocess.check_output(
                project.search_command(role, "section-number", role, version, number),
                env=project.env, text=True, timeout=30))
            assert reply == expected, (role, version, number, reply)

        missing = {"error": "section_not_found"}
        check_lookup(versions[0], "1", {"error": "ambiguous_section",
                                        "candidate_section_ids": [f"s-{n}" for n in range(10)]})
        check_lookup(versions[0], "01", {"bounds": [12, 13]})
        check_lookup(versions[1], "1", {"bounds": [20, 21]})
        check_lookup(versions[1], "01", missing)
        check_lookup(versions[0], "1.1", missing)
        for version in versions:
            check_lookup(version, "1", missing, role="serve")
    finally:
        project.sql("DELETE FROM rfc.sections WHERE document_version IN ("
                    + ",".join(f"decode('{v}','hex')" for v in versions)
                    + "); DELETE FROM rfc.document_versions WHERE rfc_id IN (999990,999991);"
                    " DELETE FROM rfc.rfc_identities WHERE rfc_id IN (999990,999991)")
    print("Numbered lookup passed bounded ambiguity, exact spelling, version isolation and Serve visibility", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--context", default="rootless")
    parser.add_argument("--image-prefix", default="rfc-phase4-final")
    parser.add_argument("--skip-fixture-build", action="store_true")
    parser.add_argument("--baseline-search-image", help="pinned legacy Phase 4 image for cursor-chain comparison")
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("Phase 4 requires assertions")
    docker = ["docker", "--context", args.context]
    with tempfile.TemporaryDirectory(prefix="rfc-phase4-", dir="/tmp") as directory:
        work = Path(directory)
        publication_driver, driver = work / "publication-driver", work / "search-driver"
        phase3.fixture_driver(docker, args.image_prefix, publication_driver)
        search_driver(docker, args.image_prefix, driver, args.skip_fixture_build)
        project = Project(work / work.name, publication_driver, args.image_prefix, docker)
        project.search_driver = driver
        project.baseline_driver = None
        if args.baseline_search_image:
            project.baseline_driver = work / "baseline-search-driver"
            search_driver(docker, args.image_prefix, project.baseline_driver, True,
                          image=args.baseline_search_image)
        project.key_file = work / "cursor-key"
        project.key_file.write_bytes(secrets.token_bytes(48))
        project.key_file.chmod(0o444)
        try:
            phase2.prepare(project)
            add_source(project)
            project.start()
            upgrade(project)
            check_text_search_limits(project)
            project.policy_fixture()
            project.run("up", "-d", "--wait", "--wait-timeout", "30", "fixtures")
            with search_session(project) as request:
                expect_error(request, "is::obsoleted:true", "corpus_not_ready")
                report = project.reconcile()
                first = int(report["generation_id"])
                project.activate(first, 0)
                assert project.read()["manifest"] == report["manifest_digest"]
                check_numbered_lookup(project, first)
                check_text_and_snippets(request)
                check_status(request)
                check_byte_index(project, request, first)
                second = check_pagination(project, request, first)
                check_timeout(project, request)
                seeded_graph_and_benchmark(project, request, second)
        finally:
            project.close()


if __name__ == "__main__":
    main()
