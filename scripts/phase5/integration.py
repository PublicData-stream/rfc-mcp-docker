#!/usr/bin/env python3
"""Verify the production server binary over MCP in disposable private Compose."""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import hmac
import itertools
import http.client
import importlib.util
import json
from pathlib import Path
import secrets
import select
import ssl
import subprocess
import sys
import tempfile
import time

from jsonschema import Draft202012Validator, ValidationError

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("phase3", HERE.parent / "phase3" / "integration.py")
phase3 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(phase3)
phase2, phase1, run = phase3.phase2, phase3.phase1, phase3.run
VERSION = "2026-07-28"
PREFIX = "io.modelcontextprotocol/"
LIMIT = 256 * 1024
TOOL_SCHEMA = phase2.REPO / "apps" / "schemas" / "tools.json"
NOTICE = b"Original synthetic copyright and authorship notice.\r\n"
EXCERPT = (
    b"Request for Comments: 102\r\nFixture Author\r\n\r\n"
    b"Copyright (c) 2026 IETF Trust.\r\n\r\n"
    b"Legal Provisions Relating to IETF Documents.\r\n\r\n"
    b"1. Duplicate\r\n\r\n"
    + "Élan TLS, exact bytes\r\n\r\n".encode()
    + b"1.1. Child\r\n\r\nDescendant text.\r\n\r\n2. Duplicate\r\n\r\nAnother section.\r\n"
)
TEXT = NOTICE + ("🌐\r\n".encode() + b"\x01" * 1024 + b"\x0c\r\n") * 90
BINARY_NOTICE = b"Synthetic notice \xff.\r\n"
BINARY = BINARY_NOTICE + b"Original RFC bytes \xff\r\n\x0c"
LARGE_NOTICE = b"\x01" * 25_000
RG_ORIGINAL = (b"\xef\xbb\xbf\r\n\r\n" + EXCERPT.replace(b"Comments: 102", b"Comments: 108")
               .replace(b"TLS, exact bytes", b"TLS TLS, exact bytes") + "ÿ tls --version\r\n".encode())
RG_DENSE = EXCERPT.replace(b"Comments: 102", b"Comments: 109") + b"z" * 65536 + b"\r\n"
RG_SCOPED = (
    b"Request for Comments: 110\n\nCopyright Notice\n\n"
    b"   Copyright (c) 2026 IETF Trust.\n\n"
    b"   Legal Provisions Relating to IETF Documents (https://trustee.ietf.org/license-info).\n\n"
    b"1. Sources\n\nPublic marker\n"
    b"<BEGIN THIRD-PARTY MATERIAL>\nPrivate marker\n<END THIRD-PARTY MATERIAL>\n"
)



class Project(phase3.Project):
    def command(self, *args):
        command = super().command(*args)
        insertion = len(self.docker) + 5
        return [*command[:insertion], "-f", str(HERE / "compose.yml"), *command[insertion:]]

    def digest(self, payload):
        command = self.operation("sync", "digest")
        return subprocess.run(command, env=self.env, input=payload, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, timeout=20, check=True).stdout.decode().strip()

    def prepare_reviews(self, *, numbered=False):
        sources = phase2.prepare(self)
        additions = {
            102: (EXCERPT, "TLS excerpt fixture"),
            105: (TEXT, "Reviewed UTF-8 pages"),
            106: (LARGE_NOTICE + b"Body", "Oversized notice budget"),
            107: (b"1. Root\n\n3.2. Orphaned heading\n\nBody\n", "Partial section hierarchy"),
            108: (RG_ORIGINAL, "Raw ripgrep fixture"),
            109: (RG_DENSE, "Dense ripgrep output fixture"),
            110: (RG_SCOPED, "Scoped ripgrep fixture"),
        }
        numbered_sources = {
            111: (NOTICE + b"4. Parent\r\n\r\n" + "Élan\r\n\x0c\r\n".encode()
                  + b"4.1. Child\r\n\r\nDescendant bytes.\r\n\r\n"
                  + b"01. Padded\r\n\r\nPadded label.\r\n\r\n"
                  + b"Appendix A. Appendix title\r\n\r\nA.1. Detail\r\n\r\nDetail text.\r\n"
                  + b"\r\nReferences\r\n\r\nReference text.\r\n"),
            112: NOTICE + b"1. Root\r\n\r\n1.1. Child\r\n\r\nBody\r\n\r\n"
                          b"1.1. Duplicate label\r\n\r\nMore\r\n",
            113: NOTICE + b"1. Unindexed\r\n\r\nBinary \xff\r\n",
            114: NOTICE + b"1. Large numbered section\r\n\r\n"
                   + (("🌐\r\n".encode() + b"\x01" * 1024 + b"\x0c\r\n") * 90),
        } if numbered else {}
        additions.update({rfc: (body, f"Numbered-section synthetic fixture {rfc}")
                          for rfc, body in numbered_sources.items()})
        catalog = self.source / "catalog.xml"
        entries = "".join(
            phase2.catalog_entry(rfc, title).replace("<stream>IRTF", "<stream>IETF")
            if rfc == 110 else phase2.catalog_entry(rfc, title)
            for rfc, (_, title) in additions.items()
        )
        catalog.write_text(catalog.read_text().replace("</rfc-index>", entries + "</rfc-index>"))
        for rfc, payload in [(101, BINARY), *((rfc, pair[0]) for rfc, pair in additions.items())]:
            sources[rfc] = payload
            for transport in ("https", "rsync"):
                (self.source / transport / f"rfc{rfc}.txt").write_bytes(payload)
        registry = {"overrides": []}
        registry["version"] = "phase5-synthetic"
        self.digests = {rfc: self.digest(sources[rfc]) for rfc in (101, 102, 105, 106, 108, 109)}
        for rfc, notice in [(101, BINARY_NOTICE), (102, None), (105, NOTICE),
                            (106, LARGE_NOTICE), (108, None), (109, None)]:
            override = dict(rfc=rfc, digest=self.digests[rfc], review="Private synthetic fixture only",
                            policy="whole_paginated" if rfc in {101, 105, 106} else "excerpt_allowed")
            if notice:
                override["notices"] = [dict(category="copyright", start_byte=0, end_byte=len(notice))]
            else:
                original = sources[rfc]
                start = original.index(b"Copyright (c)")
                end = original.index(b"\r\n\r\n1. Duplicate")
                override["notices"] = [dict(category="copyright", start_byte=start, end_byte=end)]
                override["attribution"] = "Fixture Author"
                override["license"] = dict(family="test", version="1", section="fixture",
                                           url="https://example.invalid/fixture-license")
            registry["overrides"].append(override)
        for rfc, body in numbered_sources.items():
            self.digests[rfc] = self.digest(body)
            registry["overrides"].append(dict(
                rfc=rfc, digest=self.digests[rfc], policy="excerpt_allowed",
                review="Private synthetic fixture only", attribution="Fixture Author",
                notices=[dict(category="copyright", start_byte=0, end_byte=len(NOTICE))]))
        (Path(self.env["PHASE5_DIR"]) / "fixture-policy.json").write_text(json.dumps(registry))
        return sources

    def reconcile_command(self, live, scope):
        assert not live and scope == "full"
        return self.operation("sync", "full", "--review-fixture")

    def start_mcp(self):
        self.run("up", "-d", "--no-deps", "proxy")
        container = self.capture("ps", "-q", "proxy")
        template = '{{range $network, $value := .NetworkSettings.Networks}}{{$network}} {{$value.IPAddress}}{{println}}{{end}}'
        addresses = phase1.capture([*self.docker, "inspect", "--format", template, container])
        self.env["PHASE5_PROXY_IP"] = dict(line.split() for line in addresses.splitlines())[
            f"{self.name}_phase5_ingress"]
        self.run("up", "-d", "--no-deps", "serve")
        port = int(self.capture("port", "proxy", "8443").rsplit(":", 1)[1])
        assert self.capture("port", "proxy", "8443") == f"127.0.0.1:{port}"
        return Client(port, self.directory / "certs" / "ca.crt")

    def admin(self, path):
        return subprocess.run(self.command("exec", "-T", "serve", "wget", "-S", "-O", "-",
                                           f"http://127.0.0.1:8781{path}"),
                              env=self.env, text=True, capture_output=True, timeout=8)


def envelope(method, params=None, request_id=1):
    meta = {PREFIX + "protocolVersion": VERSION,
            PREFIX + "clientInfo": {"name": "phase5-conforming-client", "version": "1"},
            PREFIX + "clientCapabilities": {}}
    body = {"jsonrpc": "2.0", "id": request_id, "method": method,
            "params": {**(params or {}), "_meta": meta}}
    headers = {"Host": "rfc.test", "Content-Type": "application/json",
               "Accept": "application/json, text/event-stream",
               "MCP-Protocol-Version": VERSION, "Mcp-Method": method}
    if method == "tools/call":
        headers["Mcp-Name"] = body["params"]["name"]
    return body, headers


class Client:
    def __init__(self, port, ca_file):
        self.context = ssl.create_default_context(cafile=str(ca_file))
        self.port = port
        self.last = 0
        self.schemas = {}

    def exchange(self, body, headers, method="POST", path="/mcp"):
        # Ordinary application calls stay under the configured per-source rate.
        time.sleep(max(0, self.last + 0.205 - time.monotonic()))
        self.last = time.monotonic()
        conn = http.client.HTTPSConnection("localhost", self.port, context=self.context, timeout=18)
        try:
            conn.request(method, path, json.dumps(body) if isinstance(body, dict) else body, headers)
            response = conn.getresponse()
            raw = response.read()
            assert len(raw) <= LIMIT and response.getheader("Mcp-Session-Id") is None
            data = json.loads(raw) if response.getheader("Content-Type", "").startswith("application/json") else raw
            return response.status, data, len(raw)
        finally:
            conn.close()

    def rpc(self, method, **params):
        body, headers = envelope(method, params)
        status, result, size = self.exchange(body, headers)
        assert status == 200 and result["id"] == body["id"], (status, result)
        assert result["result"]["resultType"] == "complete", result
        return result["result"], size

    def call(self, name, _error=None, **arguments):
        result, size = self.rpc("tools/call", name=name, arguments=arguments)
        structured = result["structuredContent"]
        self.schemas[name].validate(structured)
        assert len(result["content"]) == 1 and result["content"][0]["type"] == "text"
        assert json.loads(result["content"][0]["text"]) == structured
        assert result["isError"] is bool(_error), (name, structured)
        if _error:
            assert structured["code"] == _error, (name, structured)
        return structured, size


def wire_tests(client):
    body, headers = envelope("tools/call", {"name": "list", "arguments": {}})
    result = client.exchange(body, headers)
    assert result[0] == 200 and result[1]["result"]["structuredContent"]["code"] == "corpus_not_ready", result
    discovery, _ = client.rpc("server/discover")
    assert discovery["supportedVersions"] == [VERSION]
    assert set(discovery["capabilities"]) == {"tools"}
    tools = client.rpc("tools/list")[0]["tools"]
    snapshots = [tool for tool in json.loads(TOOL_SCHEMA.read_text()) if not tool["name"].startswith("draft_")]
    assert [tool["name"] for tool in tools] == ["rg", "list", "search", "get", "table"]
    examples = [{"pattern": "TLS"}, {}, {"query": 'in::title:"TLS"'}, {"id": 2119}, {"id": 102}]
    for tool, snapshot, example in zip(tools, snapshots, examples, strict=True):
        assert {key: tool[key] for key in snapshot} == snapshot
        assert tool["annotations"] == {"readOnlyHint": True, "destructiveHint": False,
                                       "idempotentHint": True, "openWorldHint": False}
        Draft202012Validator.check_schema(tool["inputSchema"])
        Draft202012Validator.check_schema(tool["outputSchema"])
        inputs = Draft202012Validator(tool["inputSchema"])
        inputs.validate(example)
        try:
            inputs.validate({**example, "unknown": 1})
        except ValidationError:
            pass
        else:
            raise AssertionError("schema accepted unexpected input")
        client.schemas[tool["name"]] = Draft202012Validator(tool["outputSchema"])
        client.call(tool["name"], _error="invalid_arguments", **example, unknown=1)

    client.call("rg", _error="corpus_not_ready", pattern="TLS")
    base, standard = envelope("tools/call", {"name": "list", "arguments": {}})
    issues = [
        ({key: value for key, value in standard.items() if key != "MCP-Protocol-Version"}, 400, -32020),
        ({**standard, "Mcp-Name": "table"}, 400, -32020),
        ({**standard, "Mcp-Method": "tools/list"}, 400, -32020),
        ({**standard, "MCP-Protocol-Version": "2025-11-25"}, 400, -32020),
        ({**standard, "Mcp-Name": "=?base64?{}?="}, 400, -32020),
        ({**standard, "Host": "wrong.test"}, 403, None),
        ({**standard, "Host": "rfc.test:invalid"}, 400, None),
        ({**standard, "Origin": "https://rfc.test:8443"}, 403, None),
        ({**standard, "Origin": "null"}, 403, None),
        ({**standard, "Content-Encoding": "gzip"}, 415, None),
    ]
    for altered, expected, code in issues:
        status, result, _ = client.exchange(base, altered)
        assert status == expected, (altered, status, result)
        if code:
            assert result["error"]["code"] == code and result["id"] == 1
    allowed = {**standard, "Origin": "https://rfc.test", "Mcp-Session-Id": "irrelevant",
               "Last-Event-ID": "irrelevant"}
    assert client.exchange(base, allowed)[0] == 200
    omitted_meta = {**base, "params": {"name": "list", "arguments": {}}}
    assert client.exchange(omitted_meta, standard)[1]["error"]["code"] == -32602
    unsupported = json.loads(json.dumps(base))
    unsupported["params"]["_meta"][PREFIX + "protocolVersion"] = "2030-01-01"
    status, result, _ = client.exchange(unsupported, {**standard, "MCP-Protocol-Version": "2030-01-01"})
    assert status == 400 and result["error"]["code"] == -32022
    assert result["error"]["data"]["supported"] == [VERSION]
    unknown, unknown_headers = envelope("tools/call", {"name": "없는툴"})
    unknown_headers["Mcp-Name"] = "=?base64?" + base64.b64encode("없는툴".encode()).decode() + "?="
    assert client.exchange(unknown, unknown_headers)[1]["error"]["code"] == -32602
    missing_method, missing_headers = envelope("fixtures/unknown")
    status, result, _ = client.exchange(missing_method, missing_headers)
    assert status == 404 and result["error"]["code"] == -32601
    wrong_params = {**base, "params": {**base["params"], "arguments": []}}
    status, result, _ = client.exchange(wrong_params, standard)
    assert status == 200 and result["error"]["code"] == -32602, (status, result)
    assert client.exchange(b"{" + b" " * 65536, standard)[0] == 413
    for invalid, code in ((b"not json", -32700), ({**base, "jsonrpc": "1.0"}, -32600), ([base], -32600)):
        if isinstance(invalid, list):
            invalid = json.dumps(invalid).encode()
        status, result, _ = client.exchange(invalid, standard)
        assert status == 400 and result["id"] is None and result["error"]["code"] == code
    init, init_headers = envelope("initialize")
    assert client.exchange(init, init_headers)[1]["error"]["code"] == -32601
    for method in ("GET", "DELETE"):
        assert client.exchange(None, {"Host": "rfc.test", "Accept": "text/event-stream"}, method)[0] == 405
    for path in ("/ready", "/metrics", "/sync", "/feed"):
        assert client.exchange(None, {"Host": "rfc.test"}, "GET", path)[0] == 404
    print("Conforming discovery/client calls, schema snapshots, and raw wire rejection contracts passed", flush=True)


def bytes_from(value):
    return value["content"].encode() if "content" in value else base64.b64decode(
        value["content_base64"], validate=True)


def reassemble(client, project, rfc, **arguments):
    first, largest = client.call("get", id=rfc, **arguments)
    cursor, result, content = first["next_cursor"], first, bytearray()
    while True:
        original = result["original"]
        part = bytes_from(original)
        assert original["digest"] == project.digests[rfc]
        assert original["start_byte"] == len(content)
        content.extend(part)
        assert original["end_byte"] == len(content)
        notices = result["notice_groups"][0]["notices"]
        expected = BINARY_NOTICE if rfc == 101 else NOTICE
        assert len(notices) == 1 and bytes_from(notices[0]) == expected
        assert original["notice_group_id"] == result["notice_groups"][0]["id"]
        token = result["next_cursor"]
        if not token:
            break
        result, size = client.call("get", id=rfc, cursor=token)
        largest = max(largest, size)
        assert result["generation_id"] == first["generation_id"]
    assert cursor is not None and len(cursor) <= 512
    print(f"RFC {rfc} reassembled {len(content)} bytes; largest complete wire body {largest} bytes", flush=True)
    return bytes(content), cursor


def read_tests(client, project, sources):
    present = sorted(sources)
    members = client.call("list")[0]["items"]
    assert [item["id"] for item in members] == present
    assert all(item["status"] == "INFORMATIONAL" for item in members)
    for rfc in (2119, 8174):
        document = client.call("get", id=rfc)[0]
        assert bytes_from(document["original"]) == sources[rfc] and document["next_cursor"] is None
        original_digest = json.loads((phase2.REPO / "fixtures/rfc/provenance.json").read_text())
        assert document["original"]["digest"] == original_digest[f"rfc{rfc}.txt"]["blake3"]
        if rfc == 2119:
            client.call("get", id=rfc, range={"start_byte": 0, "end_byte": 10}, _error="source_policy_restricted")
        else:
            assert bytes_from(client.call("get", id=rfc, range={"start_byte": 0, "end_byte": 10})[0]["original"]) == sources[rfc][:10]
        assert client.call("get", id=rfc, max_bytes=100)[0]["next_cursor"]
    binary, _ = reassemble(client, project, 101, max_bytes=8)
    text, cursor = reassemble(client, project, 105)
    assert binary == BINARY and text == TEXT
    assert project.digest(binary) == project.digests[101]
    assert project.digest(text) == project.digests[105]
    client.call("get", id=101, format="text", _error="unsupported_source_encoding")
    client.call("get", id=105, range={"start_byte": 0, "end_byte": 1}, _error="source_policy_restricted")
    client.call("get", id=106, _error="resource_limit_exceeded")
    client.call("get", id=100, _error="source_policy_restricted")
    client.call("get", id=9999, _error="rfc_not_found")
    client.call("get", id=105, cursor=cursor, format="base64", _error="cursor_invalid")
    client.call("get", id=102, cursor=cursor, _error="cursor_invalid")
    client.call("get", id=105, cursor=("A" if cursor[0] != "A" else "B") + cursor[1:], _error="cursor_invalid")
    payload = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))[:-48])
    payload["expiry"] = 1
    encoded = json.dumps(payload, separators=(",", ":")).encode()
    expired = base64.urlsafe_b64encode(encoded + hmac.digest(project.key, encoded, hashlib.sha384)).decode().rstrip("=")
    client.call("get", id=105, cursor=expired, _error="cursor_expired")

    partial = client.call("table", id=107)[0]
    assert partial["coverage"] == {"section_state": "partial", "headings_included": False}, partial
    assert all("heading_text" not in item for item in partial["sections"])
    assert [item["number"] for item in partial["sections"]] == ["1", "3.2"]
    table = client.call("table", id=102, limit=1)[0]
    assert table["coverage"]["headings_included"] and table["next_cursor"]
    sections = table["sections"][:]
    while table["next_cursor"]:
        table = client.call("table", id=102, limit=1, cursor=table["next_cursor"])[0]
        sections += table["sections"]
    for section in sections:
        bounds = section["heading_range"]
        assert bytes_from(section["original_heading"]) == EXCERPT[bounds["start_byte"]:bounds["end_byte"]]
    assert all(section["depth"] == 0 for section in client.call("table", id=102, max_depth=0)[0]["sections"])
    duplicate = client.call("get", id=102, filter_section_text="Duplicate", _error="ambiguous_section")[0]
    duplicates = [section for section in sections if section["heading_text"] == "Duplicate"]
    assert [section["number"] for section in duplicates] == ["1", "2"]
    assert duplicate["candidate_section_ids"] == [section["section_id"] for section in duplicates]
    selected = client.call("get", id=102, section_id=duplicates[0]["section_id"])[0]
    assert b"Descendant text." in bytes_from(selected["original"])
    # Legacy section continuations accept omission or the same explicit selector.
    selection = {"section_id": duplicates[0]["section_id"]}
    first = client.call("get", id=102, max_bytes=16, **selection)[0]
    assert first["next_cursor"] and first["selection"] == selected["selection"]
    resumed = client.call("get", id=102, cursor=first["next_cursor"])[0]
    repeated = client.call("get", id=102, cursor=first["next_cursor"], max_bytes=16, **selection)[0]
    assert resumed == repeated
    assert resumed["selection"] == first["selection"]
    assert resumed["original"]["start_byte"] == first["original"]["end_byte"]
    assert bytes_from(resumed["original"]) == EXCERPT[resumed["original"]["start_byte"]:resumed["original"]["end_byte"]]
    client.call("get", id=102, cursor=first["next_cursor"], range=first["selection"], _error="cursor_invalid")
    client.call("get", id=102, filter_section_text="duplicate", _error="section_not_found")
    client.call("get", id=102, filter_section_text="Duplicate", section_id="s-1", _error="invalid_arguments")
    utf8 = EXCERPT.index("É".encode())
    client.call("get", id=102, range={"start_byte": utf8 + 1, "end_byte": utf8 + 2},
                _error="invalid_utf8_boundary")
    client.call("get", id=102, max_bytes=1, range={"start_byte": utf8, "end_byte": utf8 + 2},
                _error="resource_limit_exceeded")
    raw = client.call("get", id=102, format="base64", range={"start_byte": utf8 + 1, "end_byte": utf8 + 2})[0]
    assert bytes_from(raw["original"]) == EXCERPT[utf8 + 1:utf8 + 2]
    client.call("get", id=102, range={"start_byte": 1, "end_byte": len(EXCERPT) + 1}, _error="invalid_byte_range")
    search = client.call("search", query='in::fulltext:"TLS"', include_snippets=True)[0]
    snippet = next(hit for hit in search["hits"] if hit["id"] == 102)["excerpts"][0]
    assert bytes_from(snippet) == EXCERPT[snippet["start_byte"]:snippet["end_byte"]]
    status = client.call("search", query='status::" informational " AND in::title:"TLS excerpt fixture"',
                         include_snippets=True)[0]
    assert [hit["id"] for hit in status["hits"]] == [102]
    assert status["coverage"]["unknown_metadata"] == 0 and not status["notice_groups"]
    assert "excerpts" not in status["hits"][0]
    assert "unknown_metadata" not in search["coverage"]
    client.call("search", query="status::'INFORMATIONAL'", _error="invalid_query_syntax")
    syntax, _ = client.call("search", query="in::title:'unclosed", _error="invalid_query_syntax")
    assert len(syntax["span"]) == 2
    print("Original-byte identity, sections, policy gating, UTF-8 boundaries, and search snippets passed", flush=True)
    return cursor


def status_chain(client, query, first, *, limit=1):
    page, ids, totals = first, [], dict.fromkeys(
        ("evaluated", "unknown", "unknown_metadata", "unknown_text", "unknown_relationships"), 0)
    for _ in range(100):
        assert page["generation_id"] == first["generation_id"]
        assert page["publication_sequence"] == first["publication_sequence"]
        ids.extend(hit["id"] for hit in page["hits"])
        for key in totals:
            totals[key] += page["coverage"][key]
        token = page["next_cursor"]
        if not token:
            break
        assert page["coverage"]["evaluated"] > 0
        page = client.call("search", query=query, limit=limit, cursor=token)[0]
    else:
        raise AssertionError("status cursor did not terminate")
    assert ids == sorted(set(ids))
    return ids, totals


def section_chain(client, rfc, first, expected, **selector):
    """Verify all pages against independent original bytes and stable metadata."""
    result, pages, assembled = first, [], bytearray()
    start = first["selection"]["start_byte"]
    end = first["selection"]["end_byte"]
    while True:
        original = result["original"]
        for field in ("generation_id", "publication_sequence", "selection", "notice_groups", "coverage"):
            assert result[field] == first[field], field
        for field in ("rfc_id", "digest", "source_url", "source_verification", "encoding", "notice_group_id"):
            assert original[field] == first["original"][field], field
        assert original["start_byte"] == start + len(assembled)
        assembled.extend(bytes_from(original))
        assert original["end_byte"] == start + len(assembled)
        pages.append({key: value for key, value in result.items() if key != "next_cursor"})
        token = result["next_cursor"]
        if token is None:
            break
        assert len(pages) < 100
        result = client.call("get", id=rfc, cursor=token, **selector)[0]
    assert len(assembled) == end - start and bytes(assembled) == expected
    return pages


def numbered_tests(client, project, sources):
    schema = next(t["inputSchema"] for t in json.loads(TOOL_SCHEMA.read_text()) if t["name"] == "get")
    validator = Draft202012Validator(schema)
    invalid = ["", "a.1", "4.1.", "4..1", ".1", "4.A", "A.B", "AB", "4.1\n", " 4.1", "4.1 ",
               "４.１", "section-4.1", "#section-4.1", "Section 4.1", "https://example.invalid/#section-4.1",
               "1\0", "0" * 257, "1" + ".0" * 16, 4.1, 1, None, True, [], {}]
    selectors = [dict(section_id="s-1"), dict(filter_section_text="Child"),
                 dict(section_number="4.1"), dict(range={"start_byte": 0, "end_byte": 1})]
    invalid_args = [dict(section_number=number) for number in invalid]
    invalid_args += [a | b for a, b in itertools.combinations(selectors, 2)]
    for arguments in invalid_args:
        assert not validator.is_valid({"id": 111, **arguments}), arguments
        client.call("get", id=111, _error="invalid_arguments", **arguments)
    for label in ("1", "4.1", "A", "A.1", "01.002", "0" * 256, "A" + ".0" * 15):
        assert validator.is_valid({"id":111, "section_number":label})
    for rfc, labels, state in [(111, {"4", "4.1", "01", "A", "A.1"}, "complete"),
                               (112, {"1", "1.1"}, "partial"),
                               (102, {"1", "1.1", "2"}, "complete")]:
        table = client.call("table", id=rfc)[0]
        numbered = [row for row in table["sections"] if row["number"] is not None]
        assert {row["number"] for row in numbered} == labels, table
        assert table["coverage"]["section_state"] == state, table
        for row in numbered:
            for fmt in ("text", "base64"):
                result = client.call("get", id=rfc, section_number=row["number"], format=fmt)[0]
                legacy = client.call("get", id=rfc, section_id=row["section_id"], format=fmt)[0]
                assert result == legacy and result["selection"] == row["range"], result
                start, end = row["range"]["start_byte"], row["range"]["end_byte"]
                assert bytes_from(result["original"]) == sources[rfc][start:end]
        if rfc == 111:
            assert any(row["number"] is None for row in table["sections"])
    for label in ("1", "4.2", "A.2", "0" * 256, "A" + ".0" * 15):
        client.call("get", id=111, section_number=label, _error="section_not_found")
    table = client.call("table", id=113)[0]
    assert table["coverage"]["section_state"] == "unavailable" and not table["sections"]
    client.call("get", id=113, section_number="1", _error="section_not_found")
    assert bytes_from(client.call("get", id=113, range={"start_byte":0,"end_byte":len(sources[113])},
                                  format="base64")[0]["original"]) == sources[113]
    for rfc in (107, 110):
        row = next(row for row in client.call("table", id=rfc)[0]["sections"] if row["number"] == "1")
        client.call("get", id=rfc, section_number="1", _error="source_policy_restricted")
        client.call("get", id=rfc, section_id=row["section_id"], _error="source_policy_restricted")
    # Exercise response fitting independently of the requested page-byte cap.
    row = next(row for row in client.call("table", id=114)[0]["sections"] if row["number"] == "1")
    for fmt in ("text", "base64"):
        number = client.call("get", id=114, section_number="1", max_bytes=65536, format=fmt)[0]
        legacy = client.call("get", id=114, section_id=row["section_id"], max_bytes=65536, format=fmt)[0]
        assert number["next_cursor"] and legacy["next_cursor"]
        if fmt == "text":
            assert len(bytes_from(number["original"])) < 65536
        expected = sources[114][row["range"]["start_byte"]:row["range"]["end_byte"]]
        assert section_chain(client, 114, number, expected, section_number="1") == section_chain(
            client, 114, legacy, expected, section_id=row["section_id"])
    selected = client.call("get", id=111, section_number="4")[0]
    assert b"Descendant bytes." in bytes_from(selected["original"])
    first = client.call("get", id=111, section_number="4", max_bytes=9)[0]
    token = first["next_cursor"]
    assert token
    row = next(row for row in client.call("table", id=111)[0]["sections"] if row["number"] == "4")
    for args in (dict(section_number="4.1"), dict(section_id=row["section_id"]),
                 dict(filter_section_text="Parent"), dict(range=first["selection"]),
                 dict(max_bytes=10), dict(format="base64")):
        client.call("get", id=111, cursor=token, _error="cursor_invalid", **args)
    client.call("get", id=112, cursor=token, _error="cursor_invalid")
    client.call("get", id=111, cursor=("A" if token[0] != "A" else "B") + token[1:], _error="cursor_invalid")
    payload = json.loads(base64.urlsafe_b64decode(token + "=" * (-len(token) % 4))[:-48])
    payload["expiry"] = 1
    encoded = json.dumps(payload, separators=(",", ":")).encode()
    expired = base64.urlsafe_b64encode(encoded + hmac.digest(project.key, encoded, hashlib.sha384)).decode().rstrip("=")
    client.call("get", id=111, cursor=expired, _error="cursor_expired")
    result, assembled = first, bytearray()
    offset = first["selection"]["start_byte"]
    while True:
        original = result["original"]
        assert result["selection"] == first["selection"]
        assert result["notice_groups"] == first["notice_groups"]
        assert result["generation_id"] == first["generation_id"]
        assert original["start_byte"] == offset
        part = bytes_from(original)
        assembled += part
        offset += len(part)
        assert original["end_byte"] == offset
        if not result["next_cursor"]:
            break
        omitted = client.call("get", id=111, cursor=result["next_cursor"])[0]
        repeated = client.call("get", id=111, cursor=result["next_cursor"],
                               section_number="4", max_bytes=9, format="text")[0]
        assert {k:v for k,v in omitted.items() if k != "next_cursor"} == {
            k:v for k,v in repeated.items() if k != "next_cursor"}
        result = omitted
    assert bytes(assembled) == bytes_from(selected["original"])
    # Temporarily corrupt only the disposable original, then restore it.
    digest = project.digests[111]
    path = f"/mirror/blobs/blake3/{digest[:2]}/{digest}"
    admin = ("run", "--rm", "--no-deps", "volume-admin")
    try:
        project.run(*admin, f"mv {path} {path}.saved")
        client.call("get", id=111, section_number="4", _error="source_unavailable")
        project.run(*admin, f"cp {path}.saved {path}; chmod 0644 {path}; "
                    f"printf X | dd of={path} bs=1 count=1 conv=notrunc 2>/dev/null; chmod 0444 {path}")
        client.call("get", id=111, section_number="4", _error="source_unavailable")
    finally:
        project.run(*admin, f"test ! -e {path}.saved || mv -f {path}.saved {path}")
    print("Numbered sections: schema, exact bytes, policy, partial index and paging passed", flush=True)
    return first


def rg_tests(client, project):
    arguments = dict(pattern="tls", mode="literal", case_sensitive=False,
                     ids=[108, 108], context_lines=1, limit=1)
    first = client.call("rg", **arguments)[0]
    assert first["truncation_reason"] == "match_limit" and not first["scan_complete"], first
    cursor = first["next_cursor"]
    assert cursor
    hit = first["matches"][0]
    assert hit["match_range"] == [RG_ORIGINAL.index(b"TLS"), RG_ORIGINAL.index(b"TLS") + 3]
    notices = first["notice_groups"][0]["notices"]
    assert notices and any(b"Copyright" in bytes_from(notice) for notice in notices)
    for notice in notices:
        assert bytes_from(notice) == RG_ORIGINAL[notice["start_byte"]:notice["end_byte"]]
    arguments["ids"] = [108]
    client.call("rg", **{**arguments, "pattern": "tlsx"}, cursor=cursor, _error="cursor_invalid")
    page = first
    hits = hit["match_range"],
    while page["next_cursor"]:
        page = client.call("rg", **arguments, cursor=page["next_cursor"])[0]
        for hit in page["matches"]:
            start, end = hit["start_byte"], hit["end_byte"]
            assert bytes_from(hit) == RG_ORIGINAL[start:end]
            hits += (hit["match_range"],)
    assert page["scan_complete"] and len(hits) == 3
    assert [RG_ORIGINAL[start:end] for start, end in hits] == [b"TLS", b"TLS", b"tls"]
    assert hits == tuple(sorted(hits))
    option = client.call("rg", pattern="--version", mode="literal", ids=[108])[0]
    hit = option["matches"][0]
    assert bytes_from(hit) == "ÿ tls --version\r\n".encode() and hit["encoding"] == "utf8"
    start = RG_ORIGINAL.index(b"--version")
    assert hit["match_range"] == [start, start + 9]
    bom = client.call("rg", pattern="^\ufeff", ids=[108])[0]["matches"][0]
    assert bom["match_range"] == [0, 3]
    zero = client.call("rg", pattern="^", ids=[108], limit=100)[0]
    line_starts = [0] + [i + 1 for i, byte in enumerate(RG_ORIGINAL[:-1]) if byte == 10]
    assert [hit["match_range"] for hit in zero["matches"]] == [[start, start] for start in line_starts]
    client.call("rg", pattern="[", ids=[108], _error="invalid_regex")
    client.call("rg", pattern="(?=TLS)", ids=[108], _error="invalid_regex")
    client.call("rg", pattern="one\ntwo", mode="literal", _error="invalid_arguments")
    restricted = client.call("rg", pattern="Original RFC bytes", ids=[101])[0]
    assert restricted["scan_complete"] and not restricted["omitted"] and not restricted["next_cursor"]
    hit = restricted["matches"][0]
    assert hit["filename"] == "rfc101.txt" and hit["line_number"] == hit["end_line_number"] == 2
    assert hit["content_omitted_reason"] == "source_policy_restricted", hit
    assert not {"content", "content_base64", "encoding"} & hit.keys(), hit
    assert not restricted["notice_groups"][0]["notices"], restricted
    multi = client.call("rg", pattern=r"exact bytes\r\n\r\n", multiline=True, ids=[108])[0]
    hit = multi["matches"][0]
    start, end = hit["match_range"]
    assert RG_ORIGINAL[start:end] == b"exact bytes\r\n\r\n"
    assert hit["line_number"] < hit["end_line_number"]
    assert bytes_from(hit) == RG_ORIGINAL[hit["start_byte"]:hit["end_byte"]]
    for pattern, multiline in [(r"TLS", False), (r"exact bytes\r\n\r\n|Descendant", True),
                               (r"(?m)^", True)]:
        command = project.command("exec", "-T", "serve", "/usr/local/bin/rg", "--json", "--no-config",
                                  "--encoding", "none", "--text", "--engine", "default")
        if multiline:
            command.append("--multiline")
        output = subprocess.check_output([*command, "-e", pattern, "--", "-"],
                                         env=project.env, input=RG_ORIGINAL, timeout=20)
        events = [json.loads(line) for line in output.splitlines()]
        expected = []
        for event in events:
            if event["type"] != "match":
                continue
            data = event["data"]
            for match in data["submatches"]:
                start = data["absolute_offset"] + match["start"]
                end = data["absolute_offset"] + match["end"]
                expected.append(([start, end], 1 + RG_ORIGINAL[:start].count(b"\n"),
                                 1 + RG_ORIGINAL[:max(start, end - 1)].count(b"\n")))
        result = client.call("rg", pattern=pattern, multiline=multiline, ids=[108], limit=100)[0]
        actual = [(hit["match_range"], hit["line_number"], hit["end_line_number"]) for hit in result["matches"]]
        assert actual == expected and len(result["notice_groups"]) == 1, (pattern, actual, expected)
    scoped = client.call("rg", pattern="marker", ids=[110], context_lines=5)[0]
    public, private = scoped["matches"]
    assert scoped["scan_complete"] and not scoped["omitted"] and len(scoped["notice_groups"]) == 1
    assert b"Public marker" in bytes_from(public) and b"Private marker" not in bytes_from(public)
    assert private["content_omitted_reason"] == "source_policy_restricted"
    assert public["notice_group_id"] == private["notice_group_id"]
    empty = client.call("rg", pattern="absent", ids=[108])[0]
    assert empty["scan_complete"] and empty["matches"] == [] and empty["next_cursor"] is None
    dense = client.call("rg", pattern="z", mode="literal", ids=[109])[0]
    assert dense["omitted"][0]["code"] == "resource_limit_exceeded" and dense["next_cursor"]
    partial = client.call("rg", pattern="z", mode="literal", ids=[108, 109])[0]
    assert not partial["scan_complete"] and not partial["matches"]
    assert partial["truncation_reason"] == "worker_budget" and partial["next_cursor"]
    dense = client.call("rg", pattern="z", mode="literal", ids=[108, 109], cursor=partial["next_cursor"])[0]
    assert dense["omitted"][0]["id"] == 109 and not dense["scan_complete"], dense
    print("Ripgrep exact bytes, signed pagination, option-like patterns, and coverage passed", flush=True)
    return arguments, cursor


@contextmanager
def block_corpus(project):
    with subprocess.Popen(project.psql(), env=project.env, text=True, stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as lock:
        lock.stdin.write("BEGIN; LOCK rfc.generation_documents IN ACCESS EXCLUSIVE MODE;\n\\echo locked\n")
        lock.stdin.flush()
        try:
            assert select.select([lock.stdout], [], [], 5)[0] and lock.stdout.readline().strip() == "locked"
            yield
        finally:
            lock.communicate("ROLLBACK;\n", timeout=8)


def cancellation(project, client):
    blocked = "wait_event_type='Lock'"
    with block_corpus(project):
        for mode in ("cancel", "cancel-search"):
            with subprocess.Popen(
                project.command("exec", "-T", "proxy", "python3", "-B", "/phase5/direct.py", mode),
                env=project.env, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            ) as request:
                try:
                    assert select.select([request.stdout], [], [], 6)[0] and request.stdout.readline().strip() == "sent"
                    pids = phase3.wait_for_readers(project.sql, blocked)
                    assert len(pids) == 1, pids
                finally:
                    started = time.monotonic()
                    _, errors = request.communicate("disconnect\n", timeout=5)
                assert request.returncode == 0, errors
                phase3.assert_readers_idle(project.sql, gone=pids)
                print(f"{mode} database session was gone after {(time.monotonic() - started) * 1000:.0f} ms",
                      flush=True)
        with ThreadPoolExecutor(max_workers=1) as work:
            call = work.submit(client.call, "get", id=2119, _error="deadline_exceeded")
            pids = phase3.wait_for_readers(project.sql, blocked)
            assert len(pids) == 1, pids
            call.result()
        phase3.assert_readers_idle(project.sql, gone=pids)
    print("Client disconnect and a lock deadline both closed their database sessions", flush=True)


def database_restart(project, client):
    before = phase3.assert_readers_idle(project.sql)
    assert before
    project.run("stop", "postgres", timeout=40)
    assert project.admin("/live").returncode == 0
    assert "503" in project.admin("/ready").stderr
    assert client.rpc("tools/list")[0]["tools"]
    result, _ = client.rpc("tools/call", name="get", arguments={"id": 2119})
    assert result["isError"] and result["structuredContent"]["code"] in {
        "search_unavailable", "resource_limit_exceeded",
    }, result
    project.run("up", "-d", "--no-deps", "--force-recreate", "serve", timeout=30)
    for _ in range(25):
        if project.admin("/live").returncode == 0:
            break
        time.sleep(0.2)
    assert project.admin("/live").returncode == 0
    assert "503" in project.admin("/ready").stderr
    assert client.rpc("tools/list")[0]["tools"]
    project.start_postgres()
    for _ in range(30):
        if project.admin("/ready").returncode == 0:
            break
        time.sleep(0.2)
    assert project.admin("/ready").returncode == 0
    client.call("get", id=2119)
    assert phase3.assert_readers_idle(project.sql)
    print("Database restart, stale session rejection and recovery passed", flush=True)


def switch_serve(project, image=None):
    if image:
        project.env["PHASE5_SERVE_IMAGE"] = image
    else:
        project.env.pop("PHASE5_SERVE_IMAGE", None)
    project.run("up", "-d", "--no-deps", "--force-recreate", "serve")
    for _ in range(50):
        if project.admin("/ready").returncode == 0:
            return
        time.sleep(0.2)
    raise AssertionError("replacement Serve not ready")


def legacy_chains(client):
    row = next(row for row in client.call("table", id=102)[0]["sections"] if row["number"] == "1.1")
    selectors = [{}, {"section_id":row["section_id"]}, {"filter_section_text":"Child"}, {"range":row["range"]}]
    chains = [(selector, client.call("get", id=102, max_bytes=8, **selector)[0]) for selector in selectors]
    assert all(first["next_cursor"] for _, first in chains)
    return chains


def finish_legacy_chains(client, chains):
    output = []
    for selector, first in chains:
        pages, result = [], first
        assembled = bytearray()
        start, end = first["selection"]["start_byte"], first["selection"]["end_byte"]
        while True:
            original = result["original"]
            assert result["selection"] == first["selection"]
            assert original["start_byte"] == start + len(assembled)
            assembled.extend(bytes_from(original))
            assert original["end_byte"] == start + len(assembled)
            pages.append({k:v for k,v in result.items() if k != "next_cursor"})
            if not result["next_cursor"]:
                break
            result = client.call("get", id=102, max_bytes=8, cursor=result["next_cursor"], **selector)[0]
        assert bytes(assembled) == EXCERPT[start:end]
        output.append(pages)
    return output


def stage_numbered_candidate(project, sources, *, status_change=False):
    changed = sources[111].replace(b"4. Parent", b"Introductory bytes.\r\n\r\n4. Parent", 1)
    for transport in ("https", "rsync"):
        (project.source / transport / "rfc111.txt").write_bytes(changed)
    registry_file = Path(project.env["PHASE5_DIR"]) / "fixture-policy.json"
    registry = json.loads(registry_file.read_text())
    next(row for row in registry["overrides"] if row["rfc"] == 111)["digest"] = project.digest(changed)
    registry_file.write_text(json.dumps(registry))
    phase3.changed_catalog(project, "Changed generation document")
    if status_change:
        catalog = project.source / "catalog.xml"
        original = catalog.read_text()
        marker = "<doc-id>RFC111</doc-id>"
        start = original.index(marker)
        end = original.index("</rfc-entry>", start)
        entry = original[start:end]
        assert "<current-status>INFORMATIONAL</current-status>" in entry
        catalog.write_text(original[:start] + entry.replace(
            "<current-status>INFORMATIONAL</current-status>",
            "<current-status>PROPOSED STANDARD</current-status>") + original[end:])
    second = int(project.reconcile()["generation_id"])
    return second, changed


def publication(project, client, first, get_cursor, rg_page, numbered, sources, baseline_image):
    original = client.call("list", limit=1, sort="id_desc")[0]
    cursor = original["next_cursor"]
    assert original["items"][0]["id"] == 9110
    client.call("list", limit=1, sort="id_asc", cursor=cursor, _error="cursor_invalid")
    old_chains = None
    if baseline_image:
        switch_serve(project, baseline_image)
        baseline_get = next(t for t in client.rpc("tools/list")[0]["tools"] if t["name"] == "get")
        assert "section_number" not in baseline_get["inputSchema"]["properties"]
        client.call("get", id=111, section_number="4", _error="invalid_arguments")
        old_chains = legacy_chains(client)
        switch_serve(project)
        new_chains = legacy_chains(client)
    old_page = client.call("get", id=111, cursor=numbered["next_cursor"])[0]
    original_slice = sources[111][numbered["selection"]["start_byte"]:numbered["selection"]["end_byte"]]
    old_chain = section_chain(client, 111, numbered, original_slice)
    status_query = 'status::"INFORMATIONAL" AND in::title:"Numbered-section synthetic fixture "'
    old_status = client.call("search", query=status_query, limit=1)[0]
    assert [hit["id"] for hit in old_status["hits"]] == [111] and old_status["next_cursor"]
    expected_status_chain = status_chain(client, status_query, old_status)
    assert expected_status_chain[0] == [111, 112, 113, 114]
    second, changed = stage_numbered_candidate(project, sources, status_change=True)
    project.activate(second, 1)
    new_status = client.call("search", query='status::"PROPOSED STANDARD"')[0]
    assert [hit["id"] for hit in new_status["hits"]] == [111]
    status_tail = client.call("search", query=status_query, limit=1, cursor=old_status["next_cursor"])[0]
    assert [hit["id"] for hit in status_tail["hits"]] == [112]
    assert status_tail["generation_id"] == str(first) and status_tail["publication_sequence"] == "1"
    assert status_chain(client, status_query, old_status) == expected_status_chain
    assert [hit["id"] for hit in client.call("search", query=status_query)[0]["hits"]] == [112, 113, 114]
    fresh = client.call("list")[0]
    assert fresh["generation_id"] == str(second) and fresh["publication_sequence"] == "2"
    assert any(item["title"] == "Changed generation document" for item in fresh["items"])
    pinned = client.call("list", limit=1, sort="id_desc", cursor=cursor)[0]
    assert pinned["generation_id"] == str(first) and pinned["publication_sequence"] == "1"
    assert pinned["items"][0]["id"] == 8174
    rg_args, rg_cursor = rg_page
    rg_pinned = client.call("rg", **rg_args, cursor=rg_cursor)[0]
    assert (rg_pinned["generation_id"], rg_pinned["publication_sequence"]) == (str(first), "1")
    updated = client.call("get", id=111, section_number="4")[0]
    assert updated["selection"] != numbered["selection"]
    assert updated["original"]["digest"] != numbered["original"]["digest"]
    assert bytes_from(updated["original"]) == changed[updated["selection"]["start_byte"]:updated["selection"]["end_byte"]]
    def without_token(page):
        return {k:v for k,v in page.items() if k != "next_cursor"}
    assert without_token(client.call("get", id=111, cursor=numbered["next_cursor"])[0]) == without_token(old_page)
    assert section_chain(client, 111, numbered, original_slice, section_number="4") == old_chain
    if old_chains:
        old_to_new = finish_legacy_chains(client, old_chains)
        switch_serve(project, baseline_image)
        new_to_old = finish_legacy_chains(client, new_chains)
        assert old_to_new == new_to_old
        switch_serve(project)
        print("Cross-image legacy get chains passed in both directions on retained generation", flush=True)
    project.activate(first, 2, "rollback")
    assert client.call("list")[0]["publication_sequence"] == "3"
    assert client.call("get", id=105, cursor=get_cursor)[0]["publication_sequence"] == "1"
    assert without_token(client.call("get", id=111, cursor=numbered["next_cursor"])[0]) == without_token(old_page)
    assert section_chain(client, 111, numbered, original_slice) == old_chain
    project.activate(second, 3, "rollback")
    project.sql("BEGIN; SET LOCAL ROLE rfc_owner; "
                f"UPDATE rfc.generations SET state='deleting' WHERE id={first}; "
                f"UPDATE rfc.generations SET state='deleted' WHERE id={first}; COMMIT")
    client.call("get", id=111, cursor=numbered["next_cursor"], _error="generation_unavailable")
    client.call("get", id=105, cursor=get_cursor, _error="generation_unavailable")
    client.call("rg", **rg_args, cursor=rg_cursor, _error="generation_unavailable")
    print("Fresh reads and authenticated continuations passed publication, rollback and retirement", flush=True)
    return second


def policy_revocation(project, client, retained):
    audit = project.app("sync", "-T", args=("policy", "audit", "--format", "json"))
    report = json.loads(subprocess.check_output(audit, env=project.env, timeout=40))
    assert report["documents"] == len(report["rows"]), report
    evidence = next(row["rights"] for row in report["rows"] if row["rfc"] == 8174)
    assert evidence["search"] and evidence["quotes"], evidence
    assert project.sql("SELECT to_regclass('rfc.policy_approvals') IS NULL") == "t"
    explain = project.app("sync", "-T", args=("policy", "explain", "--rfc", "102"))
    evidence = json.loads(subprocess.check_output(explain, env=project.env, timeout=40))
    assert evidence["rows"][0]["rights"]["quotes"], evidence
    third = int(project.reconcile()["generation_id"])
    project.activate(third, 4)
    result = client.call("get", id=8174, range={"start_byte": 0, "end_byte": 32})[0]
    original = (phase2.REPO / "fixtures/rfc/rfc8174.txt").read_bytes()
    assert bytes_from(result["original"]) == original[:32]
    group = result["notice_groups"][0]
    assert group["policy"] == {"decision": "excerpt_allowed", "approval_method": "automatic", "rule_id": "rfc-redistribution-1"}
    assert group["attribution"].startswith("rfc8174.txt, IETF, ")
    assert group["license"]["section"] == "3.c(iii)"
    for notice in group["notices"]:
        assert bytes_from(notice) == original[notice["start_byte"]:notice["end_byte"]]
    first = client.call("get", id=105, max_bytes=16)[0]
    cursor = first["next_cursor"]
    assert cursor
    assert first["notice_groups"][0]["policy"]["decision"] == "whole_paginated"
    search_query = "in::fulltext:'TLS'"
    search_cursor = client.call("search", query=search_query, limit=1)[0]["next_cursor"]
    assert search_cursor
    status_query = 'status::"INFORMATIONAL"'
    status_cursor = client.call("search", query=status_query, limit=1)[0]["next_cursor"]
    assert status_cursor

    # Hold the writer fence until the HTTP response is waiting at its final
    # authorization check. The reader has already selected the original.
    with subprocess.Popen(project.psql(), env=project.env, text=True, bufsize=1,
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as sql:
        with ThreadPoolExecutor(max_workers=2) as executor:
            try:
                sql.stdin.write("BEGIN; SET LOCAL ROLE rfc_sync; SELECT pg_try_advisory_xact_lock(-4::bigint);\n")
                sql.stdin.flush()
                assert sql.stdout.readline().strip() == "t"
                pending = executor.submit(client.call, "get", id=105, max_bytes=16,
                                          _error="source_policy_restricted")
                second_client = Client(client.port, project.directory / "certs/ca.crt")
                second = executor.submit(second_client.rpc, "tools/call", name="search", arguments={
                    "query": search_query, "limit": 1, "cursor": search_cursor,
                })
                query = ("SELECT count(*) FROM pg_locks WHERE locktype='advisory' "
                         "AND objid=4294967292::oid AND mode='ShareLock' AND NOT granted")
                deadline = time.monotonic() + 8
                while project.sql(query) != "2":
                    assert not pending.done() and not second.done() and time.monotonic() < deadline
                    time.sleep(0.05)
                sql.stdin.write("SELECT rfc.restrict_policy(105,'metadata_only','rights_revoked',"
                                "'isolated synthetic qualification',0); COMMIT;\n")
                sql.stdin.flush()
                assert sql.stdout.readline().strip() == "1"
                pending.result(timeout=12)
                result, _ = second.result(timeout=12)
                assert result["isError"] and result["structuredContent"]["code"] == "cursor_expired", result
            finally:
                sql.stdin.close()
                sql.stdin = None
                _, errors = sql.communicate(timeout=12)
                assert sql.returncode == 0, errors
    client.call("search", query=status_query, limit=1, cursor=status_cursor, _error="cursor_expired")
    client.call("get", id=105, cursor=cursor, _error="cursor_expired")
    client.call("get", id=105, _error="source_policy_restricted")
    assert client.call("get", id=2119)[0]["original"]
    project.activate(retained, 5, "rollback")
    client.call("get", id=105, _error="source_policy_restricted")
    denied = client.call("table", id=105)[0]
    assert all("original_heading" not in section for section in denied["sections"])
    number_cursor = client.call("get", id=108, section_number="1", max_bytes=8)[0]["next_cursor"]
    assert number_cursor
    for operation, epoch in (("excerpt", 1), ("internal_search", 2)):
        command = project.app("sync", "-T", args=("policy", "restrict", "--rfc", "108", "--deny", operation,
                              "--reason", "rights_revoked", "--review-ref", "synthetic operation restriction",
                              "--expect-epoch", str(epoch)))
        assert f"rights epoch {epoch + 1}" in subprocess.check_output(command, env=project.env, text=True, timeout=30)
        result = client.call("rg", pattern="TLS", ids=[108])[0]
        native = client.call("search", query="in::fulltext:'TLS'", include_snippets=True)[0]
        status_only = client.call("search", query=status_query + ' AND in::title:"Raw ripgrep fixture"',
                                  include_snippets=True)[0]
        assert [hit["id"] for hit in status_only["hits"]] == [108]
        assert not status_only["notice_groups"]
        for literal in ("in::fulltext:'TLS'", 'in::fulltext:"TLS"'):
            mixed = client.call("search", query=status_query + ' AND in::title:"Raw ripgrep fixture" AND ' + literal,
                                include_snippets=True)[0]
            if operation == "excerpt":
                assert [hit["id"] for hit in mixed["hits"]] == [108] and not mixed["notice_groups"]
            else:
                assert not mixed["hits"] and mixed["coverage"]["unknown_text"] > 0

        if operation == "excerpt":
            client.call("get", id=108, cursor=number_cursor, _error="cursor_expired")
            client.call("get", id=108, section_number="1", _error="source_policy_restricted")
            assert result["scan_complete"] and result["matches"]
            assert all(hit["content_omitted_reason"] == "source_policy_restricted" for hit in result["matches"])
            assert any(hit["id"] == 108 and not hit.get("excerpts") for hit in native["hits"])
            assert bytes_from(client.call("get", id=108)[0]["original"]) == RG_ORIGINAL
        else:
            assert 108 not in [hit["id"] for hit in native["hits"]]
            assert not result["scan_complete"] and not result["matches"] and result["omitted"][0]["id"] == 108
    print("Policy diagnostics, exact bytes, buffered revocation and stale cursor checks passed", flush=True)


def upgrade(project):
    paths = ("0001-storage.sql", "0002-ingestion.sql", "0003-publication.sql", "0004-search.sql")
    script = (phase2.REPO / "migrations" / "migrate.sql").read_text().split(
        "SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 5)")[0]
    for name in paths:
        script = script.replace(f"\\ir {name}", f"\\i /migrations/{name}")
    run(project.psql(), env=project.env, input=script + "COMMIT;\n", stdout=subprocess.DEVNULL)
    assert project.sql("SELECT version FROM rfc.schema_migrations ORDER BY version") == "1\n2\n3\n4"
    project.sql("""
        INSERT INTO rfc.rfc_identities VALUES (98765);
        INSERT INTO rfc.blobs (digest, byte_length) VALUES (decode(repeat('7a', 32), 'hex'), 4);
        INSERT INTO rfc.document_versions
            (identity, rfc_id, txt_digest, byte_length, parser_version, index_version, encoding,
             indexing_state, notice_state, notice_policy, index_identity, sealed)
        VALUES (decode(repeat('7b', 32), 'hex'), 98765, decode(repeat('7a', 32), 'hex'), 4,
                'fixture-v4', 'fixture-v4', 'utf8', 'complete', 'complete', 'whole_only',
                decode(repeat('7c', 32), 'hex'), true)
    """)
    record = "SELECT to_jsonb(d) - 'policy_receipt' FROM rfc.document_versions d WHERE rfc_id=98765"
    before = project.sql(record)
    project.check("serve", expected="unsupported storage schema version")
    project.migrate()
    project.migrate()
    project.assert_current_schema("serve")
    assert project.sql(record) == before


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--context", default="rootless")
    parser.add_argument("--image-prefix", default="rfc-phase5-final")
    parser.add_argument("--baseline-image", help="immutable pre-change Serve image for cursor replay")
    parser.add_argument("--minikube-profile", help="run only the focused metadata and numbered-section smoke")
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("Phase 5 requires assertions")
    if args.minikube_profile:
        from metadata_selector_minikube import smoke
        smoke(args, sys.modules[__name__])
        return
    docker = ["docker", "--context", args.context]
    with tempfile.TemporaryDirectory(prefix="rfc-phase5-", dir="/tmp") as directory:
        work = Path(directory)
        phase3.fixture_driver(docker, args.image_prefix, work / "publication-driver")
        project = Project(work / work.name, work / "publication-driver", args.image_prefix, docker)
        project.env.update(PHASE5_DIR=str(work), PHASE5_SCRIPTS=str(HERE), PHASE5_PROXY_IP="")
        project.key = secrets.token_bytes(48)
        key_file = work / "cursor-key"
        key_file.write_bytes(project.key)
        key_file.chmod(0o444)
        (work / "fixture-policy.json").touch()
        (work / "tls").mkdir()
        phase1.phase0.make_leaf(project.directory / "certs", "localhost", work / "tls")
        try:
            project.start()
            upgrade(project)
            sources = project.prepare_reviews(numbered=True)
            project.run("up", "-d", "--wait", "--wait-timeout", "30", "fixtures")
            client = project.start_mcp()
            for _ in range(25):
                if project.admin("/live").returncode == 0:
                    break
                time.sleep(0.2)
            assert project.admin("/live").returncode == 0
            assert "503" in project.admin("/ready").stderr
            wire_tests(client)
            first = int(project.reconcile()["generation_id"])
            project.activate(first, 0)
            assert project.admin("/ready").returncode == 0
            assert "rfc_mcp_rg_available 1" in project.admin("/metrics").stdout
            cursor = read_tests(client, project, sources)
            numbered = numbered_tests(client, project, sources)
            rg_page = rg_tests(client, project)
            project.denied_sql("DELETE FROM rfc.document_versions", phase1.SERVE)
            phase1.exercise_isolation(project)
            for service in ("sync", "feed"):
                project.run("run", "--rm", "--no-deps", "--entrypoint", "sh", service,
                            "-ec", "test ! -e /run/secrets/rfc_cursor_key")
            project.run("run", "--rm", "--no-deps", "-T", "--entrypoint", "python3", "proxy",
                        "-B", "/phase5/direct.py", "untrusted")
            project.run("exec", "-T", "proxy", "python3", "-B", "/phase5/direct.py", "trusted")
            cancellation(project, client)
            database_restart(project, client)
            retained = publication(project, client, first, cursor, rg_page, numbered, sources, args.baseline_image)
            policy_revocation(project, client, retained)
            project.env.update(
                PHASE5_CLIENT_IP_HEADER="X-Forwarded-For",
                PHASE5_CLIENT_IP_HEADER_MODE="chain",
                PHASE5_PROXY_IP=project.env["PHASE5_PROXY_IP"] + ",203.0.113.3",
            )
            project.run("up", "-d", "--no-deps", "--force-recreate", "serve")
            for _ in range(25):
                if project.admin("/live").returncode == 0:
                    break
                time.sleep(0.2)
            assert project.admin("/live").returncode == 0
            project.run("exec", "-T", "proxy", "python3", "-B", "/phase5/direct.py", "chain")
            project.run("run", "--rm", "--no-deps", "-T", "--entrypoint", "python3", "proxy",
                        "-B", "/phase5/direct.py", "untrusted-chain")
        except Exception:
            subprocess.run(project.command("logs", "--tail", "30", "serve", "proxy"),
                           env=project.env, timeout=15, check=False)
            raise
        finally:
            project.run("stop", "proxy", "serve", timeout=30)
            project.close()


if __name__ == "__main__":
    main()
