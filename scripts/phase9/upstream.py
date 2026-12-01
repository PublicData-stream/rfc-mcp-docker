#!/usr/bin/env python3
"""Collect Phase 9 evidence from fixed public IETF sources, or run offline checks."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import re
import selectors
import signal
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlencode, urljoin, urlsplit


ARCHIVE = "https://www.ietf.org/archive/id/"
TRACKER = "https://datatracker.ietf.org"
RSYNC = ["rsync", "--no-motd", "--contimeout=8", "--timeout=12"]
MODULE = "rsync://rsync.ietf.org/id-archive/"
MIB = 1024 * 1024
LIST_LIMIT = 128 * MIB
FILE_LIMIT = 2 * MIB
JSON_LIMIT = MIB
HEADER_LIMIT = 16 * 1024
START_LIMIT = 48
PAGE_SIZE = 5
DRAFT_FILE = re.compile(rb"(draft-[a-z0-9]+(?:-[a-z0-9]+)*-[0-9]{2,})\.(txt|xml)\Z")
LIST_ROW = re.compile(rb"([dlsbcph-])\S*\s+([\d,]+)\s+\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} (.+)")
PUBLIC_SERIES = re.compile(r"(?:draft-[a-z0-9]+(?:-[a-z0-9]+)*|rfc[0-9]+)\Z")
DOCUMENTS = "/api/v1/doc/document/"
EVENTS = "/api/v1/doc/docevent/"
RELATIONS = "/api/v1/doc/relateddocument/"
STATES = "/api/v1/doc/state/"

# Recent public TLP-era samples for temporary comparison. Older or uncertain
# samples are inspected through public metadata only.
BODY_SAMPLES = (
    "draft-ietf-6lo-schc-15dot4-15",
    "draft-ietf-6lo-schc-15dot4-14",
    "draft-ietf-quic-transport-34",
    "draft-tsvwg-quic-protocol-02",
    "draft-fossati-tls-attestation-10",
)
METADATA_SAMPLES = (
    "draft-ietf-6lo-schc-15dot4",
    "draft-ietf-quic-transport",
    "draft-tsvwg-quic-protocol",
    "draft-fossati-tls-attestation",
    "draft-levine-iduse",
    "draft-ietf-poised95-std-proc-3",
    "rfc9000",
)


def run_bounded(command, limit, seconds):
    """Capture bounded stdout and always reap the child on timeout or overflow."""
    started = time.monotonic()
    output = bytearray()
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          stdin=subprocess.DEVNULL, start_new_session=True) as child, \
            selectors.DefaultSelector() as reader:
        reader.register(child.stdout, selectors.EVENT_READ)
        try:
            while True:
                remaining = started + seconds - time.monotonic()
                if remaining <= 0 or not reader.select(remaining):
                    return output, "timeout"
                chunk = os.read(child.stdout.fileno(), min(65536, limit + 1 - len(output)))
                if not chunk:
                    return output, child.wait(timeout=max(0, started + seconds - time.monotonic()))
                if len(output) + len(chunk) > limit:
                    output.extend(chunk[:limit - len(output)])
                    return output, "output_limit"
                output.extend(chunk)
        except subprocess.TimeoutExpired:
            return output, "timeout"
        finally:
            if child.returncode is None:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            child.wait()


def summarize_inventory(rows):
    revisions = defaultdict(dict)
    skipped = Counter()
    for line in rows:
        match = LIST_ROW.fullmatch(line.rstrip(b"\n"))
        if not match:
            skipped["invalid_row"] += 1
            continue
        kind, size, filename = match.groups()
        if kind == b"d" and filename == b".":
            continue
        if kind != b"-":
            skipped["subdirectory" if kind == b"d" else "nonregular"] += 1
            continue
        artifact = DRAFT_FILE.fullmatch(filename) if len(filename) <= 255 else None
        if not artifact:
            group = "unclassified_draft" if filename.startswith(b"draft-") and filename.endswith(
                (b".txt", b".xml")) else "other_regular"
            skipped[group] += 1
            continue
        revision, extension = artifact.groups()
        size = size.replace(b",", b"")
        if not size.isdigit() or len(size) > 20:
            skipped["invalid_row"] += 1
            continue
        if extension in revisions[revision]:
            skipped["duplicate_artifact"] += 1
            continue
        revisions[revision][extension] = int(size)

    formats = {}
    for extension in (b"txt", b"xml"):
        sizes = sorted(artifacts[extension] for artifacts in revisions.values() if extension in artifacts)
        formats[extension.decode()] = {
            "files": len(sizes), "bytes": sum(sizes),
            "median_bytes": sizes[(len(sizes) - 1) // 2] if sizes else None,
            "p95_bytes": sizes[(95 * len(sizes) - 1) // 100] if sizes else None,
            "largest_bytes": sizes[-1] if sizes else None,
        }
    return {
        "canonical_revisions": len(revisions),
        "txt_only": sum(files.keys() == {b"txt"} for files in revisions.values()),
        "xml_only": sum(files.keys() == {b"xml"} for files in revisions.values()),
        "txt_and_xml": sum(files.keys() == {b"txt", b"xml"} for files in revisions.values()),
        "formats": formats, "excluded_rows": dict(sorted(skipped.items())),
    }


def inventory():
    started = time.monotonic()
    rows, result = run_bounded([*RSYNC, "--list-only", MODULE], LIST_LIMIT, 180)
    if rows and not rows.endswith(b"\n"):
        del rows[rows.rfind(b"\n") + 1:]
        if result == 0:
            result = "truncated_row"
    summary = summarize_inventory(BytesIO(rows))
    uncertain = {"invalid_row", "subdirectory", "duplicate_artifact"}
    return summary | {
        "command_result": result,
        "complete": bool(result == 0 and summary["canonical_revisions"]
                         and not uncertain.intersection(summary["excluded_rows"])),
        "unclassified_draft_entries": summary["excluded_rows"].get("unclassified_draft", 0),
        "listing_bytes_parsed": len(rows), "seconds": round(time.monotonic() - started, 3),
    }


def sample_names():
    names = [f"{revision}.{extension}" for revision in BODY_SAMPLES for extension in ("txt", "xml")]
    if (len(BODY_SAMPLES) > 8 or len(set(names)) != len(names)
            or any(len(name) > 255 or not DRAFT_FILE.fullmatch(name.encode()) for name in names)):
        raise ValueError("invalid fixed artifact sample")
    return names


def rsync_sample(work, names):
    destination = work / "rsync"
    destination.mkdir()
    paths = work / "files"
    paths.write_text("".join(f"{name}\n" for name in names), encoding="ascii")
    started = time.monotonic()
    command = ["prlimit", f"--fsize={FILE_LIMIT}:{FILE_LIMIT}", "--", *RSYNC, "--ignore-missing-args",
               f"--max-size={FILE_LIMIT}", f"--files-from={paths}", MODULE, str(destination)]
    _, result = run_bounded(command, HEADER_LIMIT, 90)
    return destination, {"command_result": result, "seconds": round(time.monotonic() - started, 3)}


def parse_http(raw):
    headers, separator, body = raw.partition(b"\r\n\r\n")
    if not separator or len(headers) > HEADER_LIMIT:
        return None, {}, b""
    headers = bytes(headers)
    status = re.fullmatch(rb"HTTP/1\.[01] ([1-5][0-9]{2})(?: .*|)", headers.split(b"\r\n", 1)[0])
    if not status:
        return None, {}, b""
    fields = {}
    for line in headers.split(b"\r\n")[1:]:
        key, _, value = line.partition(b":")
        fields[key.lower()] = value.strip()
    return int(status[1]), fields, bytes(body)


class Https:
    def __init__(self):
        self.last_start = None
        self.stopped = False
        self.observations = []

    def get(self, url, limit, accept):
        if self.stopped or len(self.observations) >= START_LIMIT:
            return None
        if not (url.startswith(ARCHIVE) or url.startswith(TRACKER + "/api/v1/")):
            raise ValueError("noncanonical source URL")
        if self.last_start is not None:
            time.sleep(max(0, self.last_start + 1 - time.monotonic()))
        self.last_start = time.monotonic()
        raw, result = run_bounded(
            ["curl", "--disable", "--silent", "--include", "--suppress-connect-headers",
             "--http1.1", "--proto", "=https", "--connect-timeout", "8", "--max-time", "15",
             "--max-filesize", str(limit), "--user-agent", "rfc-mcp-docker-phase9/1",
             "-H", "Accept-Encoding: identity", "-H", f"Accept: {accept}", url],
            limit + HEADER_LIMIT, 17,
        )
        status, headers, body = parse_http(raw)
        self.stopped = status == 429 or b"retry-after" in headers
        valid = (result == 0 and status == 200 and len(body) <= limit
                 and headers.get(b"content-encoding", b"identity").lower() == b"identity")
        media_type = headers.get(b"content-type", b"").split(b";")[0].lower()
        entry = {"url": url, "status": status, "command_result": result, "bytes": len(body),
                 "seconds": round(time.monotonic() - self.last_start, 3), "stop": self.stopped}
        if valid and re.fullmatch(rb"[a-z0-9.+-]+/[a-z0-9.+-]+", media_type):
            entry["media_type"] = media_type.decode("ascii")
        self.observations.append(entry)
        return (entry, body if valid and not self.stopped else None)

    def json(self, path, **query):
        result = self.get(TRACKER + path + "?" + urlencode({"format": "json", **query}),
                          JSON_LIMIT, "application/json")
        if result is None:
            return None
        entry, body = result
        if body is not None and entry.get("media_type") == "application/json":
            try:
                data = json.loads(body)
            except (ValueError, RecursionError):
                data = None
            if isinstance(data, dict):
                return data
        entry["usable_json"] = False
        return None


def page(data, offset):
    if not isinstance(data, dict) or not isinstance(data.get("meta"), dict):
        return None
    meta, objects = data["meta"], data.get("objects")
    if (meta.get("offset") != offset or meta.get("limit") != PAGE_SIZE
            or type(meta.get("total_count")) is not int or meta["total_count"] < 0
            or not isinstance(objects, list) or len(objects) > PAGE_SIZE
            or not all(isinstance(obj, dict) for obj in objects)):
        return None
    return meta, objects


def next_matches(value, path, filters):
    if not isinstance(value, str):
        return False
    try:
        target = urlsplit(urljoin(TRACKER, value))
    except ValueError:
        return False
    expected = {"limit": [str(PAGE_SIZE)], "offset": [str(PAGE_SIZE)],
                **{key: [str(item)] for key, item in filters.items()}}
    arguments = parse_qs(target.query, keep_blank_values=True)
    # The content negotiation parameter may be implicit in a generated link.
    if arguments.pop("format", ["json"]) != ["json"]:
        return False
    return (target.scheme == "https" and target.netloc == urlsplit(TRACKER).netloc
            and target.path == path and not target.fragment and arguments == expected)


def document_identity(obj):
    name, revision = obj.get("name"), obj.get("rev")
    if (isinstance(name, str) and len(name) <= 255 and PUBLIC_SERIES.fullmatch(name)
            and isinstance(revision, str) and re.fullmatch(r"[0-9]{0,8}", revision)):
        return [name, revision]
    return None


def observed_time(value):
    if isinstance(value, str) and len(value) < 40:
        try:
            return datetime.fromisoformat(value).isoformat()
        except ValueError:
            pass
    return None


def resource_identity(value, path, pattern):
    if not isinstance(value, str) or len(value) > 320:
        return None
    prefix = TRACKER + path if value.startswith(TRACKER + "/") else path
    if value.startswith(prefix) and re.fullmatch(pattern, value[len(prefix):].removesuffix("/")):
        return value[len(prefix):].removesuffix("/")
    return None


def paginate(https):
    filters = {"type": "draft", "name__startswith": "draft-ietf-6lo-", "order_by": "id"}
    first = page(https.json(DOCUMENTS, limit=PAGE_SIZE, offset=0, **filters), 0)
    if first is None:
        return {"state": "first_page_unavailable"}
    meta, objects = first
    link_ok = next_matches(meta.get("next"), DOCUMENTS, filters)
    second = (page(https.json(DOCUMENTS, limit=PAGE_SIZE, offset=PAGE_SIZE, **filters), PAGE_SIZE)
              if link_ok else None)
    recheck = page(https.json(DOCUMENTS, limit=PAGE_SIZE, offset=0, **filters), 0)
    second_objects = second[1] if second else []
    document_ids = [document_identity(obj) for obj in objects + second_objects]
    order_keys = [obj["id"] for obj in objects + second_objects if type(obj.get("id")) is int]
    return {
        "state": "two_pages_checked" if second and recheck else "incomplete",
        "next_matches_filters": link_ok,
        "total_count": meta["total_count"], "second_total_count": second[0]["total_count"] if second else None,
        "first_ids": document_ids[:len(objects)], "second_ids": document_ids[len(objects):],
        "order_keys": order_keys,
        "ordering_and_filter_observed": (
            bool(order_keys) and len(order_keys) == len(document_ids)
            and order_keys == sorted(set(order_keys))
            and all(item and item[0].startswith(filters["name__startswith"]) for item in document_ids)
        ),
        "recheck_unchanged": (recheck == first if recheck else None),
    }


def summarize_rows(data, fields, *, label):
    parsed = page(data, 0)
    if parsed is None:
        return None
    meta, rows = parsed
    summary = {
        "total_count": meta["total_count"], "page_rows": len(rows),
        "has_next": bool(meta.get("next")),
        "field_coverage": {field: {
            "missing": sum(field not in row for row in rows),
            "null": sum(field in row and row[field] is None for row in rows),
            "present": sum(row.get(field) is not None for row in rows),
        } for field in fields},
    }
    if label in ("history", "historical_events", "recent_events"):
        summary["observed_events"] = [{
            "time": observed_time(row.get("time")),
            "rev": row.get("rev") if isinstance(row.get("rev"), str)
            and re.fullmatch(r"[0-9]{1,8}", row["rev"]) else None,
        } for row in rows]
    if label == "relationship":
        summary["observed_edges"] = [{
            "source": resource_identity(row.get("source"), DOCUMENTS, PUBLIC_SERIES),
            "target": resource_identity(row.get("target"), DOCUMENTS, PUBLIC_SERIES),
            "kind": resource_identity(row.get("relationship"), "/api/v1/name/docrelationshipname/",
                                      r"[a-z0-9_-]+"),
        } for row in rows]
    return summary


def has_edge(summary, source, kind, target):
    return summary is not None and {"source": source, "kind": kind, "target": target} in (
        summary["observed_edges"])


def tracker_observations(https, started):
    discovery = https.json("/api/v1/")
    resources = https.json("/api/v1/doc/")
    schemas = {path: https.json(path + "schema/") for path in (DOCUMENTS, STATES, EVENTS, RELATIONS)}
    summary = {
        "discovery_objects": [isinstance(discovery, dict), isinstance(resources, dict)],
        "registered_doc_resources": [name for name in ("document", "state", "docevent", "relateddocument")
                                     if isinstance(resources, dict) and name in resources],
        "schema_responses": {path: {
            "available": isinstance(schema, dict),
            "id_ordering": "id" in schema.get("ordering", []) if isinstance(schema, dict) else False,
        } for path, schema in schemas.items()},
        "pagination": paginate(https),
        "samples": {},
    }
    for name in METADATA_SAMPLES:
        data = https.json(f"{DOCUMENTS}{name}/")
        if data is not None:
            summary["samples"][name] = {
                "identity": document_identity(data),
                "document_modified": observed_time(data.get("time")),
                "expires": observed_time(data.get("expires")),
                "rfc_number": data.get("rfc_number") if type(data.get("rfc_number")) is int else None,
                "fields": {key: ("missing" if key not in data else "null" if data[key] is None else "present")
                           for key in ("time", "rev", "states", "stream", "expires", "rfc")},
            }
    for label, path, fields, filters in (
        ("state", STATES, ("slug", "type", "name"), {"type__slug__in": "draft"}),
        ("history", EVENTS, ("type", "time", "rev", "doc"),
         {"doc__name": "draft-ietf-quic-transport", "type": "new_revision", "order_by": "id"}),
        ("historical_events", EVENTS, ("type", "time", "rev", "doc"),
         {"doc__name": "draft-ietf-poised95-std-proc-3", "type": "new_revision", "order_by": "id"}),
        ("recent_events", EVENTS, ("type", "time", "rev", "doc"),
         {"type": "new_revision", "time__gte": (started - timedelta(days=7)).date().isoformat()}),
    ):
        summary[label] = summarize_rows(https.json(path, limit=PAGE_SIZE, offset=0, **filters),
                                        fields, label=label)
    for label, source, target in (
        ("replacement", "draft-hamilton-early-deployment-quic", "draft-tsvwg-quic-protocol"),
        ("publication", "draft-ietf-quic-transport", "rfc9000"),
    ):
        data = https.json(RELATIONS, limit=PAGE_SIZE, offset=0, order_by="id",
                          source__name=source, target__name=target)
        summary[label] = summarize_rows(data, ("source", "target", "relationship"), label="relationship")
    return summary


def compare_artifact(body, received, media_type, *, tombstoned=False):
    if tombstoned:
        return {"comparison": "tombstoned"}
    if body is None or received is None:
        return {"comparison": "unavailable"}
    if not body or media_type == "text/html" or body.lstrip()[:32].lower().startswith(
            (b"<!doctype html", b"<html")):
        return {"comparison": "unexpected_body"}
    return {"comparison": "equal" if body == received else "mismatch",
            "https_sha256": sha256(body).hexdigest(), "rsync_sha256": sha256(received).hexdigest(),
            "https_bytes": len(body), "rsync_bytes": len(received)}


def live(skip_rsync):
    started = datetime.now(timezone.utc)
    names = sample_names()
    listing = {"complete": False, "command_result": "skipped"} if skip_rsync else inventory()
    print(json.dumps({"inventory": listing}), file=sys.stderr, flush=True)
    https = Https()
    with tempfile.TemporaryDirectory(prefix="rfc-phase9-", dir="/tmp") as directory:
        destination = Path(directory)
        transfer = {"command_result": "skipped"}
        if not skip_rsync:
            destination, transfer = rsync_sample(destination, names)
        print(json.dumps({"rsync_sample": transfer}), file=sys.stderr, flush=True)
        artifacts = {}
        for name in names:
            result = https.get(ARCHIVE + name, FILE_LIMIT, "*/*")
            if result is None:
                break
            entry, body = result
            staged = destination / name
            received = None
            if transfer["command_result"] == 0 and staged.exists():
                info = staged.lstat()
                if stat.S_ISREG(info.st_mode) and info.st_size <= FILE_LIMIT:
                    received = staged.read_bytes()
            artifacts[name] = compare_artifact(body, received, entry.get("media_type")) | {
                "rsync_staged_bytes": len(received) if received is not None else None,
            }
    metadata = tracker_observations(https, started)
    print(json.dumps({"started_at": started.isoformat(), "inventory": listing, "rsync_sample": transfer,
                      "artifacts": artifacts, "tracker": metadata, "https": https.observations},
                     sort_keys=True, indent=2))
    pagination = metadata["pagination"]
    return int(not (
        listing["complete"]
        and len(artifacts) == len(names)
        and all(row["comparison"] == "equal" for row in artifacts.values())
        and pagination.get("state") == "two_pages_checked"
        and pagination.get("ordering_and_filter_observed")
        and pagination.get("recheck_unchanged")
        and metadata["history"] and metadata["history"]["page_rows"]
        and has_edge(metadata["replacement"], "draft-hamilton-early-deployment-quic",
                     "replaces", "draft-tsvwg-quic-protocol")
        and has_edge(metadata["publication"], "draft-ietf-quic-transport", "became_rfc", "rfc9000")
    ))


class OfflineChecks(unittest.TestCase):
    def test_inventory_counts_and_invalid_rows(self):
        summary = summarize_inventory([
            b"drwxr-xr-x            1 2026/01/02 00:00:00 .",
            b"-rw-r--r--        1,234 2026/01/02 00:00:00 draft-foo-00.txt",
            b"-rw-r--r--           90 2026/01/02 00:00:00 draft-foo-00.xml",
            b"-rw-r--r--           10 2026/01/02 00:00:00 draft-foo-100.txt",
            b"-rw-r--r--           10 2026/01/02 00:00:00 draft-foo-100.txt",
            b"-rw-r--r--            2 2026/01/02 00:00:00 draft-foo-1.txt",
            b"-rw-r--r--            2 2026/01/02 00:00:00 draft-foo/escape-00.txt",
            b"lrwxrwxrwx            1 2026/01/02 00:00:00 draft-link-00.txt -> other",
            b"malformed",
        ])
        self.assertEqual(summary["canonical_revisions"], 2)
        self.assertEqual(summary["formats"]["txt"]["bytes"], 1244)
        self.assertEqual(summary["txt_only"], 1)
        self.assertEqual(summary["excluded_rows"], {"duplicate_artifact": 1, "invalid_row": 1,
                                                    "nonregular": 1, "unclassified_draft": 2})

    def test_output_and_wall_caps(self):
        self.assertEqual(run_bounded(["printf", "%s", "123456"], 5, 2), (b"12345", "output_limit"))
        self.assertEqual(run_bounded(["sleep", "5"], 5, 0.02), (b"", "timeout"))
        self.assertLessEqual(len(sample_names()) * FILE_LIMIT, 32 * MIB)

    def test_http_status_and_stop(self):
        raw = b"HTTP/1.1 503 Service Unavailable\r\nRetry-After: 60\r\n\r\nwait"
        self.assertEqual(parse_http(bytearray(raw)), (503, {b"retry-after": b"60"}, b"wait"))
        with patch(f"{__name__}.run_bounded", return_value=(bytearray(raw), 0)) as command:
            client = Https()
            _, body = client.get(ARCHIVE, FILE_LIMIT, "*/*")
            self.assertIsNone(body)
            self.assertIsNone(client.get(ARCHIVE, FILE_LIMIT, "*/*"))
            self.assertEqual(command.call_count, 1)
        self.assertEqual(parse_http(b"corrupt"), (None, {}, b""))

    def test_throttle_and_request_cap(self):
        raw = b"HTTP/1.1 429 Too Many Requests\r\n\r\n"
        with patch(f"{__name__}.run_bounded", return_value=(raw, 0)):
            client = Https()
            client.get(ARCHIVE, FILE_LIMIT, "*/*")
            self.assertTrue(client.stopped)
        client = Https()
        client.observations = [{}] * START_LIMIT
        self.assertIsNone(client.get(ARCHIVE, FILE_LIMIT, "*/*"))

    def test_https_start_spacing_and_response_cap(self):
        raw = b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\n12345"
        with patch(f"{__name__}.run_bounded", return_value=(raw, 0)), \
                patch("time.monotonic", side_effect=[1, 1.1, 1.2, 2, 2.1]), patch("time.sleep") as sleep:
            client = Https()
            self.assertIsNone(client.get(ARCHIVE, 4, "*/*")[1])
            self.assertEqual(client.get(ARCHIVE, 5, "*/*")[1], b"12345")
            sleep.assert_called_once_with(0.8)

    def test_pagination_requires_expected_link_and_rechecks_for_changes(self):
        link = DOCUMENTS + "?limit=5&offset=5&type=draft&name__startswith=draft-ietf-6lo-&order_by=id"
        first = {"meta": {"limit": 5, "offset": 0, "total_count": 8, "next": link},
                 "objects": [{"name": "draft-ietf-6lo-a", "rev": "00", "id": 1}]}
        second = {"meta": {"limit": 5, "offset": 5, "total_count": 8},
                  "objects": [{"name": "draft-ietf-6lo-b", "rev": "01", "id": 2}]}
        client = Mock()
        client.json.side_effect = [first, second, first | {"objects": []}]
        result = paginate(client)
        self.assertEqual(result["state"], "two_pages_checked")
        self.assertTrue(result["ordering_and_filter_observed"])
        self.assertFalse(result["recheck_unchanged"])
        self.assertIsNone(page(second, 0))
        client.json.reset_mock()
        client.json.side_effect = [first | {"meta": first["meta"] | {"next": "https://example.com/"}}, first]
        self.assertEqual(paginate(client)["state"], "incomplete")
        self.assertEqual(client.json.call_count, 2)

    def test_byte_mismatch_and_removal(self):
        self.assertEqual(compare_artifact(b"abc\r\n", b"abc\n", "text/plain")["comparison"], "mismatch")
        self.assertEqual(compare_artifact(b"abc\r\n", b"abc\r\n", "text/plain")["comparison"], "equal")
        self.assertEqual(compare_artifact(b"<html>no", b"<html>no", None)["comparison"], "unexpected_body")
        restricted = compare_artifact(b"synthetic removal notice", b"synthetic removal notice",
                                      "text/plain", tombstoned=True)
        self.assertEqual(restricted, {"comparison": "tombstoned"})
        self.assertEqual(compare_artifact(None, b"old mirror", "text/plain")["comparison"], "unavailable")

    def test_relationship_kind_and_direction(self):
        data = {"meta": {"limit": 5, "offset": 0, "total_count": 1}, "objects": [{
            "source": DOCUMENTS + "draft-ietf-quic-transport/",
            "target": DOCUMENTS + "rfc9000/",
            "relationship": "/api/v1/name/docrelationshipname/became_rfc/",
        }]}
        summary = summarize_rows(data, ("source", "target", "relationship"), label="relationship")
        self.assertTrue(has_edge(summary, "draft-ietf-quic-transport", "became_rfc", "rfc9000"))
        self.assertFalse(has_edge(summary, "rfc9000", "became_rfc", "draft-ietf-quic-transport"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--live", action="store_true", help="contact the public IETF sources")
    mode.add_argument("--self-test", action="store_true", help="run the offline checks")
    parser.add_argument("--skip-rsync", action="store_true", help="collect HTTPS evidence only with --live")
    args = parser.parse_args()
    if args.skip_rsync and not args.live:
        parser.error("--skip-rsync requires --live")
    if args.self_test:
        return int(not unittest.TextTestRunner(verbosity=2).run(
            unittest.defaultTestLoader.loadTestsFromTestCase(OfflineChecks)).wasSuccessful())
    return live(args.skip_rsync)


if __name__ == "__main__":
    raise SystemExit(main())
