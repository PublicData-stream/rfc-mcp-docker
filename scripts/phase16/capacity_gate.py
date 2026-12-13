#!/usr/bin/env python3
"""Compare the maintained Public edge with and without Private backfill."""

import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import time

from compose_integration import NAME, PUBLIC_NAME, REVISION, ROOT, deployed, phase2, phase7, replacement, wait
from oxibelt_ingress import DEFAULT_IMAGE, request
from private_ingress import private_file

PHASE8 = ROOT / "scripts/phase8"
sys.path.insert(0, str(PHASE8))
try:
    spec = importlib.util.spec_from_file_location("phase16_benchmark", PHASE8 / "capacity.py")
    benchmark = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(benchmark)
    draft_spec = importlib.util.spec_from_file_location("phase16_backfill", PHASE8 / "draft_comparison.py")
    backfill = importlib.util.module_from_spec(draft_spec)
    draft_spec.loader.exec_module(backfill)
finally:
    sys.path.pop(0)

RFC_COUNT = 10_000
WINDOW = 60
WORKLOAD = (
    ("list", {"limit": 20}),
    ("search", {"query": 'in::fulltext:"missing capacity token"', "limit": 20}),
    ("get", {"id": 2119}),
    ("table", {"id": 8174}),
    ("rg", {"pattern": "missing capacity token", "mode": "literal", "ids": [2119, 8174]}),
)
RFC_FRESHNESS_SECONDS = 86_400


def add_rfc_corpus(source):
    catalog = source / "catalog.xml"
    entries = catalog.read_text()
    count = len(list((source / "https").glob("*.txt")))
    extra = []
    for number in range(20_001, 20_001 + RFC_COUNT - count):
        extra.append(phase2.catalog_entry(number, f"Synthetic capacity RFC {number}"))
        original = (f"Synthetic record {number}\r\n\r\n1. Introduction\r\n\r\n"
                    "The controlled workload measures the indexed RFC corpus.\r\n").encode()
        for transport in ("https", "rsync"):
            (source / transport / f"rfc{number}.txt").write_bytes(original)
    catalog.write_text(entries.replace("</rfc-index>", "".join(extra) + "</rfc-index>"))


def stock_configuration(stack, mixed):
    overlay = stack.files[-1]
    settings = json.loads(overlay.read_text())
    settings["services"][phase7.SYNC]["environment"]["RFC_HTTPS_FIXTURE_UNPACED"] = "1"
    if mixed:
        settings["services"][phase7.SYNC]["environment"]["RFC_PHASE6_PRIVATE_ARCHIVE_INTERVAL_SECS"] = "180"
    overlay.write_text(json.dumps(settings))
    if mixed:
        # Budget only the controlled archive, while retaining the runtime's disk reserve.
        content = stack.ingestion.read_text().replace("daily_https_starts = 480", "daily_https_starts = 4096")
        replacement(stack.ingestion, content)
    else:
        stack.files.remove(ROOT / "deploy/compose.private.yml")
        replacement(stack.ingestion, 'schema_version = 2\nserving_modes = ["public"]\n')


def disk_reserve(stack):
    services = {
        phase7.SYNC: ["/mirror", "/rfc-https-spool", "/rfc-rsync-audit"],
        "postgres": ["/var/lib/postgresql"],
    }
    free = {}
    for service, paths in services.items():
        for path in paths:
            row = stack.capture("exec", "-T", service, "df", "-P", path).splitlines()[-1].split()
            free[path] = int(row[3]) / int(row[1])
    return free


def snapshot(stack):
    return json.loads(stack.sql("-c", """
        SELECT jsonb_build_object(
          'rfc_count',(SELECT count(*) FROM rfc.generation_documents d JOIN rfc.active_generation a
                       ON a.generation_id=d.generation_id),
          'rfc_sequence',(SELECT publication_sequence FROM rfc.active_generation),
          'rfc_freshness_seconds',(SELECT extract(epoch FROM clock_timestamp() - max(finished_at))::integer
                                  FROM rfc.sync_jobs WHERE state='succeeded' AND serving_mode='public'),
          'private_draft_items',(SELECT count(*) FROM rfc.draft_archive_work w JOIN rfc.draft_generations g
                                  ON g.id=w.generation_id WHERE g.serving_mode='private'
                                  AND w.item LIKE 'draft-test-benchmark-series-%'
                                  AND w.outcome->'txt'->>'digest' IS NOT NULL),
          'wal_lsn',pg_current_wal_insert_lsn()::text,
          'database_bytes',pg_database_size(current_database()),
          'cas_bytes',(SELECT coalesce(sum(byte_length),0) FROM rfc.blobs),
          'private_draft_index_bytes',(SELECT coalesce(sum(pg_column_size(indexes)),0)
                                       FROM rfc.private_draft_approvals),
          'draft_archive_status', rfc.draft_archive_status())
    """))


def start_profile(stack, source, mixed):
    stock_configuration(stack, mixed)
    add_rfc_corpus(source)
    if mixed:
        stack.start_data(publication_timeout=1800)
        _, token = stack.switch_auth("bearer")
    else:
        stack.run("--profile", "tools", "run", "--rm", "--no-deps", "volume-admin", timeout=45)
        stack.run("up", "-d", "--wait", "postgres", timeout=180)
        stack.run("up", "-d", "--wait", "fixtures", phase7.SYNC, phase7.FEED, "oxibelt", timeout=120)
        token = None
    wait(lambda: snapshot(stack)["rfc_count"] == RFC_COUNT, "the successful 10,000-RFC publication", timeout=1800)
    stack.sql("-c", "ANALYZE")
    identity = stack.sql("-c", """
        SELECT encode(sha256(convert_to(string_agg(d.rfc_id || ':' || encode(v.txt_digest, 'hex'),
            E'\n' ORDER BY d.rfc_id), 'UTF8')), 'hex')
        FROM rfc.active_generation a JOIN rfc.generation_documents d ON d.generation_id=a.generation_id
        JOIN rfc.document_versions v ON v.identity=d.document_version
    """)
    return token, identity


def measure(stack, source, mixed, token, entries, write_report):
    benchmark.SECONDS = WINDOW
    if token is not None:
        token_file = private_file(stack.keys / "load-token", token)
        stack.key_ownership("chown 10004:10004 /keys/load-token")
        captured = snapshot(stack)["private_draft_items"]
        backfill.prepare_archive(source, REVISION, revision_count=768)
        # Keep local Draft service time measurable after rapidly preparing the synthetic RFC corpus.
        (source / "draft-artifact-delay").write_text("1")
        wait(lambda: snapshot(stack)["private_draft_items"] > captured, "Private Draft backfill progress", timeout=360)

    def edge(private):
        role = "oxibelt-private" if private else "oxibelt"
        authority = NAME if private else PUBLIC_NAME
        options = ["-e", f"RFC_CAPACITY_EDGE={role}", "-e", f"RFC_CAPACITY_AUTHORITY={authority}",
                   "-e", f"RFC_CAPACITY_TLS_NAME={authority}", "-e", f"RFC_CAPACITY_WORKLOAD={json.dumps(WORKLOAD)}",
                   "-e", "RFC_CAPACITY_REPORT_EDGE_ERRORS=1"]
        if private:
            options += ["-e", "RFC_CAPACITY_TOKEN_FILE=/capacity-token",
                        "-v", f"{token_file}:/capacity-token:ro"]
        network = f"{stack.name}_{'edge_frontend' if private else 'public_edge_frontend'}"
        return network, stack.edge_ca, options

    for count in benchmark.CONCURRENCY:
        before, started_cpu = snapshot(stack), benchmark.cpu_sample(stack)
        records, samples = benchmark.clients(stack, stack.work, count, "draft-comparison",
                                             draft_revision=REVISION if mixed else None, edge=edge)
        after, stopped_cpu = snapshot(stack), benchmark.cpu_sample(stack)
        assert before["rfc_count"] == after["rfc_count"] == RFC_COUNT
        assert request(stack.edge_port("oxibelt"), stack.edge_ca, hostname=PUBLIC_NAME, host=PUBLIC_NAME)[0] == 200
        idle = benchmark.sample(stack)
        assert idle["rg_workers"] == idle["in_flight"] == 0, idle
        benchmark.phase3.assert_readers_idle(lambda query: stack.sql("-c", query))
        entry = {
            "rfc": benchmark.statistics(records, WINDOW, WORKLOAD),
            "private_draft_successes": sum(tool.startswith("draft_") and result == "ok" for tool, result, *_ in records),
            "edge_errors": [record[:2] for record in records if record[1].startswith("HTTP 5")],
            "before": before, "after": after, "samples": samples, "idle": idle,
            "free_fraction": disk_reserve(stack),
            "cpu_usec": {service: stopped_cpu[service] - value for service, value in started_cpu.items()},
            "wal_bytes": int(stack.sql("-c", f"SELECT pg_wal_lsn_diff('{after['wal_lsn']}','{before['wal_lsn']}')")),
        }
        entries[count] = entry
        write_report()
        print(f"Capacity profile {'mixed' if mixed else 'RFC-only'} finished at {count} RFC clients", flush=True)


def error_rate(row):
    outcomes = row["outcomes"]
    total = sum(outcomes.values())
    return (total - outcomes.get("ok", 0)) / total if total else 1


def evaluate(profiles):
    baseline, mixed = profiles["rfc_only"], profiles["mixed"]
    tools = {}
    for clients in (1, 16):
        for tool, _ in WORKLOAD:
            old, new = (profile[clients]["rfc"][tool] for profile in (baseline, mixed))
            old_p95 = old["ok_latency_ms"].get("p95")
            new_p95 = new["ok_latency_ms"].get("p95")
            ratio = new_p95 / old_p95 if old_p95 and new_p95 else None
            increase = error_rate(new) - error_rate(old)
            tools[f"{clients}:{tool}"] = {"p95_ratio": ratio, "error_rate_increase": increase,
                                         "passed": ratio is not None and ratio <= 1.10 and increase <= 0}
    real_backfill = all(mixed[clients]["after"]["private_draft_items"] > mixed[clients]["before"]["private_draft_items"]
                        and mixed[clients]["private_draft_successes"] > 0 for clients in (1, 16))
    samples = [tier for profile in profiles.values() for tier in profile.values()]
    fresh = all(tier["after"]["rfc_freshness_seconds"] is not None and
                tier["after"]["rfc_freshness_seconds"] <= RFC_FRESHNESS_SECONDS for tier in samples)
    space = all(value >= 0.25 for tier in samples for value in tier["free_fraction"].values())
    edge_available = all(not tier["edge_errors"] for tier in samples)
    return {"tool_gates": tools, "active_backfill": real_backfill, "rfc_freshness": fresh, "disk_reserve": space,
            "edge_available": edge_available,
            "passed": real_backfill and fresh and space and edge_available and all(row["passed"] for row in tools.values())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", default="rootless")
    parser.add_argument("--image-prefix", required=True)
    parser.add_argument("--proxy-image", default=DEFAULT_IMAGE)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--baseline-evidence", type=Path,
                        help="reuse a complete RFC-only measurement from the same host and candidate images")
    args = parser.parse_args()
    docker = ["docker", "--context", args.context]
    postgres = next(line.split("image: ", 1)[1] for line in (ROOT / "compose.yml").read_text().splitlines()
                    if "image: docker.io/library/postgres:" in line)
    images = {role: f"{args.image_prefix}-{role}" for role in ("serve", "sync", "feed", "maintenance", "fixtures")}
    images.update(postgres=postgres, proxy=args.proxy_image)
    identities = {role: phase7.phase0.capture([*docker, "image", "inspect", "--format", "{{.Id}}", image])
                  for role, image in images.items()}
    profiles = {}
    corpus_identity = None
    workload = [[name, parameters] for name, parameters in WORKLOAD]
    proxy_config = hashlib.sha256((ROOT / "deploy/oxibelt.dual.toml.example").read_bytes()).hexdigest()
    report = {"rfc_count": RFC_COUNT, "window_seconds": WINDOW, "image_ids": identities,
              "public_edge_config_sha256": proxy_config, "workload": workload, "profiles": profiles}

    def write_report():
        args.evidence.write_text(json.dumps(report, indent=2) + "\n")

    if args.baseline_evidence is not None:
        baseline = json.loads(args.baseline_evidence.read_text())
        assert baseline["rfc_count"] == RFC_COUNT and baseline["window_seconds"] == WINDOW
        assert baseline["image_ids"] == identities and baseline["workload"] == workload
        assert baseline["public_edge_config_sha256"] == proxy_config
        assert set(baseline["profiles"]) == {"rfc_only"}
        tiers = {int(clients): measurements for clients, measurements in baseline["profiles"]["rfc_only"].items()}
        assert set(tiers) == set(benchmark.CONCURRENCY)
        profiles["rfc_only"] = tiers
        corpus_identity = baseline["rfc_originals_sha256"]
        report["rfc_originals_sha256"] = corpus_identity
    with tempfile.TemporaryDirectory(prefix="rfc-phase16-capacity-", dir="/tmp") as work:
        for profile in ("rfc_only", "mixed"):
            if profile in profiles:
                continue
            root = Path(work) / profile
            root.mkdir()
            with deployed(root, docker, args.image_prefix, "dual", args.proxy_image) as stack:
                mixed = profile == "mixed"
                source = root / "seed/source"
                print(f"Preparing the {profile} capacity corpus", flush=True)
                token, identity = start_profile(stack, source, mixed)
                assert len(identity) == 64 and (corpus_identity is None or corpus_identity == identity)
                corpus_identity = identity
                report["rfc_originals_sha256"] = identity
                profiles[profile] = {}
                measure(stack, source, mixed, token, profiles[profile], write_report)
    gates = evaluate(profiles)
    report["gates"] = gates
    write_report()
    if not gates["passed"]:
        raise SystemExit(f"Phase 16 capacity conditions unmet. Measured results are in {args.evidence}")


if __name__ == "__main__":
    main()
