#!/usr/bin/env python3
"""Private HTTPS load generator used inside separate test network namespaces."""

import http.client
import json
import os
from pathlib import Path
import socket
import ssl
import sys
import time

VERSION = "2026-07-28"
PREFIX = "io.modelcontextprotocol/"
MIX = (
    ("list", {"limit": 20}),
    ("search", {"query": 'in::fulltext:"missing capacity token"', "limit": 20}),
    ("get", {"id": 2119}),
    ("table", {"id": 102}),
    ("rg", {"pattern": "missing capacity token", "mode": "literal", "ids": [102, 108, 109]}),
)
SEARCH = (
    ("common_token", {"query": "in::fulltext:'synthetic'"}),
    ("rare_token", {"query": "in::fulltext:'tailfixture'"}),
    ("absent_token", {"query": "in::fulltext:'absentfixturelexeme'"}),
    ("maximum_terms", {"query": "in::fulltext:'" + " ".join(f"word{i}" for i in range(64)) + "'"}),
    ("title_token", {"query": "in::title:'graph node'"}),
    ("title_exact", {"query": 'in::title:"Graph node"'}),
    ("forward", {"query": "relation::obsoletes:10000"}),
    ("inverse", {"query": "relation::obsoleted_by:20001"}),
    ("compound", {"query": "(is::obsoleted:false AND !in::fulltext:'tailfixture') OR relation::updates:100"}),
    ("snippets", {"query": "in::fulltext:'tls'", "include_snippets": True}),
    ("hybrid", MIX[1][1]),
)

BYTE_SEARCH = (
    ("selective_tls", {"query": 'in::fulltext:"TLS"', "limit": 52}),
    ("rare_bytes", {"query": 'in::fulltext:"absent capacity literal"'}),
    ("short_bytes", {"query": 'in::fulltext:"TL"'}),
    ("common_grams", {"query": 'in::fulltext:"Synthetic fixture text"'}),
    ("mixed_bytes", {"query": 'in::fulltext:"TLS" OR (relation::updates:100 AND NOT (in::fulltext:"never"))'}),
    ("byte_snippets", {"query": 'in::fulltext:"TLS"', "include_snippets": True}),
    ("native_token", {"query": "in::fulltext:'synthetic'"}),
    ("native_relationship", {"query": "relation::obsoletes:10000"}),
)


class Connection(http.client.HTTPSConnection):
    def __init__(self, *args, tls_name="localhost", **kwargs):
        super().__init__(*args, **kwargs)
        self.tls_name = tls_name

    def connect(self):
        raw = socket.create_connection((self.host, self.port), self.timeout)
        try:
            self.sock = self._context.wrap_socket(raw, server_hostname=self.tls_name)
        except BaseException:
            raw.close()
            raise


def exchange(address, port, context, name, arguments, *, report_unavailable=False,
             authority="rfc.test", tls_name="localhost", token=None, report_edge_errors=False):
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
        "name": name, "arguments": arguments, "_meta": {
            PREFIX + "protocolVersion": VERSION,
            PREFIX + "clientInfo": {"name": "phase8-capacity", "version": "1"},
            PREFIX + "clientCapabilities": {},
        },
    }}
    headers = {"Host": authority, "Accept": "application/json, text/event-stream",
               "Content-Type": "application/json", "Mcp-Method": "tools/call",
               "Mcp-Name": name, "MCP-Protocol-Version": VERSION}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    started = time.monotonic()
    connection = Connection(address, port, context=context, timeout=18, tls_name=tls_name)
    try:
        connection.request("POST", "/mcp", json.dumps(body), headers)
        response = connection.getresponse()
        payload = response.read(256 * 1024 + 1)
        status = response.status
        assert len(payload) <= 256 * 1024
        if status == 429:
            assert response.getheader("Retry-After") == "1"
    finally:
        connection.close()
    elapsed = time.monotonic() - started
    if status == 429:
        return [name, "HTTP 429", elapsed, 0]
    if report_edge_errors and 500 <= status < 600:
        return [name, f"HTTP {status}", elapsed, 0]
    assert status == 200, (name, status, payload[:240])
    result = json.loads(payload)
    assert result["id"] == 1 and result["result"]["resultType"] == "complete", result
    result = result["result"]
    output = result["structuredContent"]
    outcome = output["code"] if result["isError"] else "ok"
    expected = {"ok", "resource_limit_exceeded", "deadline_exceeded"}
    if report_unavailable:
        expected.add("search_unavailable")
    assert outcome in expected, (name, outcome)
    return [name, outcome, elapsed, output.get("source_bytes_charged", 0)]


def main():
    index, duration = map(int, sys.argv[1:3])
    draft = sys.argv[3] if len(sys.argv) > 3 else None
    workload = (("draft_get", {"id": draft}), ("draft_list", {"series": draft[:-3]})) if draft else MIX
    if not draft and "RFC_CAPACITY_WORKLOAD" in os.environ:
        workload = json.loads(os.environ["RFC_CAPACITY_WORKLOAD"])
    address = os.environ.get("RFC_CAPACITY_EDGE", "test-proxy")
    authority = os.environ.get("RFC_CAPACITY_AUTHORITY", "rfc.test")
    tls_name = os.environ.get("RFC_CAPACITY_TLS_NAME", "localhost")
    token_path = os.environ.get("RFC_CAPACITY_TOKEN_FILE")
    token = Path(token_path).read_text().strip() if token_path else None
    report_edge_errors = os.environ.get("RFC_CAPACITY_REPORT_EDGE_ERRORS") == "1"
    context = ssl.create_default_context(cafile="/capacity-ca.crt")
    gate = Path("/capacity-gate/go")
    print("ready", flush=True)
    deadline = time.monotonic() + 240
    while not gate.exists():
        assert time.monotonic() < deadline, "load client start deadline"
        time.sleep(0.025)
    mode = gate.read_text().strip()
    assert mode in {"mixed", "admission", "comparison", "search", "byte-search", "draft-comparison"}
    if mode == "admission":
        records = [exchange(address, 8443, context, *MIX[1], authority=authority, tls_name=tls_name, token=token)]
    else:
        records = []
        started = time.monotonic()
        warmup = 0 if mode == "comparison" else 3
        while time.monotonic() < started + duration + warmup:
            tick = time.monotonic()
            if mode in {"search", "byte-search"}:
                workload = BYTE_SEARCH if mode == "byte-search" else SEARCH
                label, arguments = workload[index % len(workload)]
                record = exchange(address, 8443, context, "search", {"limit": 20, **arguments},
                                  report_unavailable=mode == "byte-search", authority=authority,
                                  tls_name=tls_name, token=token)
                record[0] = label
            else:
                record = exchange(address, 8443, context, *workload[index % len(workload)],
                                  report_unavailable=mode == "draft-comparison", authority=authority,
                                  tls_name=tls_name, token=token, report_edge_errors=report_edge_errors)
            if tick >= started + warmup:
                records.append(record)
            index += 1
            time.sleep(max(0, tick + 0.27 - time.monotonic()))
    print(json.dumps(records))


if __name__ == "__main__":
    main()
