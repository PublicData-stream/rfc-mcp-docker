"""Paired Phase 14 RFC capacity runs with a reviewed synthetic Draft."""

import importlib.util
import json
from pathlib import Path
import subprocess
import time

ROOT = Path(__file__).resolve().parents[2]


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def seed(project, work, prefix, *, backfill=False):
    phase11 = load("phase14_sources", "scripts/phase11/integration.py")
    revision = phase11.REVISIONS[0]
    driver = phase11.extract_driver(project.docker, prefix, work)
    # The fixture container reads the bound source on each request.
    project.run("stop", "fixtures")
    phase11.prepare_drafts(project.source)
    project.run("up", "-d", "--wait", "fixtures", timeout=65)

    def invoke(*args, fixture=False, staging=False, payload=None):
        options = ["-T"]
        if fixture:
            options.extend(("-v", f"{driver}:/draft-driver:ro", "--entrypoint", "/draft-driver"))
        if staging:
            options.extend(("-e", "RFC_DRAFT_FIXTURE_STAGE=1"))
        return subprocess.check_output(project.app("sync", *options, args=args), input=payload,
                                       text=True, env=project.env, timeout=115).strip()

    invoke("acquire-drafts", revision, fixture=True)
    evidence = json.loads(invoke("policy", "explain", "--draft", revision))
    artifact = evidence["observation"]["artifacts"]["txt"]
    approval = {
        "revision": revision, "format": "txt", "digest": artifact["https_digest"],
        "byte_length": artifact["bytes"], "evidence": evidence["observation"]["evidence"],
        "registry": evidence["registry"], "classifier": evidence["classifier"],
        "review_ref": "Phase 14 synthetic capacity fixture",
        "operations": ["full_reproduction", "pagination", "internal_search", "retention", "metadata"],
        "license": {"family": "fixture", "version": "1", "section": "synthetic",
                    "url": "https://example.invalid/fixture"},
        "attribution": "Phase 14 synthetic Draft",
        "notices": [{"category": "fixture", "start_byte": 0, "end_byte": 2}], "quotes": [],
    }
    invoke("policy", "approve", "--draft", revision, payload=json.dumps(approval))
    invoke("policy", "approve-metadata", "--draft", revision, "--evidence", evidence["metadata_evidence"],
           "--review-ref", "Phase 14 synthetic metadata")
    project.sql("UPDATE rfc.draft_acquisition_windows SET started_us=started_us-86400000001")
    invoke("acquire-drafts", revision, fixture=True, staging=True)
    status = json.loads(invoke("draft", "status", "--json"))
    invoke("draft", "publish", str(status["staging"]["id"]), "--expect-sequence", "0")
    assert project.sql("SELECT manifest_format FROM rfc.draft_generations WHERE state='published'") == "8"
    # The production benchmark overlay has no fixture upstream route. Use its
    # durable RFC retry window throughout both read profiles.
    if not backfill:
        project.sql("INSERT INTO rfc.sync_jobs(next_attempt_at) VALUES(clock_timestamp()+interval '30 minutes')")
    else:
        prepare_archive(project.source, revision)
    return revision, driver


def measure(stack, work, revision, driver, *, capacity, backfill=False):
    from phase10_matrix import ComposeBackend

    config = work / "draft-serve.toml"
    config.write_text("[draft]\nexpose = true\nallow_sample = true\n")
    config.chmod(0o444)
    overlay = ROOT / "deploy/compose.serve-config.yml"
    if backfill:
        return measure_backfill(stack, work, revision, capacity, config, overlay)
    profiles = {}
    sql = lambda query: stack.sql("-c", query)

    def snapshot():
        values = sql("SELECT pg_current_wal_insert_lsn()::text,pg_database_size(current_database()),"
                     "(SELECT coalesce(sum(byte_length),0) FROM rfc.blobs),"
                     "(SELECT coalesce(sum((state->>'https_starts')::bigint),0) "
                     " FROM rfc.draft_acquisition_windows)").split("|")
        return dict(zip(("wal_lsn", "db_bytes", "cas_bytes", "draft_https_starts"), values, strict=True))

    for mode in ("rfc_only", "mixed"):
        mixed = mode == "mixed"
        if mixed:
            stack.env["RFC_SERVE_CONFIG_HOST_FILE"] = str(config)
            subprocess.run(stack.command("up", "-d", "--force-recreate", "--no-deps", "--wait",
                                         capacity.SERVE, extra=overlay),
                           env=stack.env, check=True, timeout=85)
            tools = stack.client.rpc("tools/list")[0]["tools"]
            assert any(tool["name"] == "draft_get" for tool in tools)
        metrics = stack.admin("/metrics")
        assert f"rfc_mcp_draft_exposure_enabled {int(mixed)}" in metrics
        assert f"rfc_mcp_draft_public_ready {int(mixed)}" in metrics
        start = snapshot()
        before_cpu = capacity.cpu_sample(stack)
        result = {}
        with ComposeBackend(stack, driver) as backend:
            for count in capacity.CONCURRENCY:
                staged_seconds = []
                if mixed:
                    # Stage during the measured interval after client warmup.
                    def stage():
                        started = time.monotonic()
                        for offset in (4, 9, 14):
                            time.sleep(max(0, started + offset - time.monotonic()))
                            begin = time.monotonic()
                            staged = subprocess.run(backend.command("stage", 1, "old"),
                                                    env=stack.env, text=True, capture_output=True, timeout=10)
                            if staged.returncode == 0:
                                staged_seconds.append(round(time.monotonic() - begin, 3))
                            elif "another synchronization holds the corpus lock" in staged.stderr:
                                staged_seconds.append("coordinator_busy")
                            elif "another operation holds the rights fence" in staged.stderr:
                                staged_seconds.append("rights_fence_busy")
                            else:
                                raise RuntimeError(staged.stderr)
                else:
                    stage = None
                records, samples = capacity.clients(stack, work, count, "draft-comparison",
                                                    draft_revision=revision if mixed else None, on_start=stage)
                rfc = capacity.statistics(records, capacity.SECONDS)
                assert all(row["outcomes"].get("ok") for row in rfc.values()), rfc
                if count == 1:
                    assert all(set(row["outcomes"]) == {"ok"} for row in rfc.values()), rfc
                assert all(row["db_readers"] <= 8 and row["rg_workers"] <= 2 for row in samples)
                result[count] = {"rfc": rfc, "draft_successes": sum(
                    name.startswith("draft_") and outcome == "ok" for name, outcome, *_ in records
                ), "staging_seconds": staged_seconds, "samples": samples}
                if mixed and count <= 4:
                    assert any(isinstance(outcome, float) for outcome in staged_seconds), staged_seconds
                    assert result[count]["draft_successes"] > 0
                capacity.recovery(stack)
                print(json.dumps({"profile": mode, "rfc_clients": count, "rfc": rfc,
                                  "staging": staged_seconds, "draft_successes": result[count]["draft_successes"]}),
                      flush=True)
            if mixed:
                backend.fixture("stage", 1, "old")
        end = snapshot()
        profiles[mode] = {"tiers": result, "start": start, "end": end,
                          "wal_bytes": int(sql(f"SELECT pg_wal_lsn_diff('{end['wal_lsn']}','{start['wal_lsn']}')")),
                          "cpu_us": {role: value - before_cpu[role]
                                     for role, value in capacity.cpu_sample(stack).items()}}
    return profiles


def prepare_archive(source, retained, *, revision_count=48):
    tracker_path = source / "draft-tracker.json"
    tracker = json.loads(tracker_path.read_text())
    for directory in ("draft-https", "draft-rsync"):
        for path in (source / directory).iterdir():
            if not path.name.startswith(retained + "."):
                path.unlink()
    for index in range(2, 2 + revision_count):
        revision = f"draft-test-benchmark-series-{index:03d}-00"
        uri = f"/api/v1/doc/document/{100+index}/"
        tracker["document"].append({"id":100+index, "name":revision[:-3], "rev":"00", "resource_uri":uri})
        tracker["docevent"].append({"id":100+index, "doc":uri, "rev":"00",
                                    "type":"new_revision", "time":"2026-01-01T00:00:00Z"})
        for directory in ("draft-https", "draft-rsync"):
            (source / directory / f"{revision}.txt").write_text(f"{revision}\n")
    tracker_path.write_text(json.dumps(tracker))


def configure_offline_daemon(stack, seed, sync_service):
    """Use the pinned fixture daemon binary and an internal TLS/rsync source."""
    driver = stack.work / "phase15-fixture-sync"
    container = subprocess.check_output(
        [*stack.docker, "create", f"{stack.prefix}-control-fixture"], text=True, timeout=30,
    ).strip()
    try:
        subprocess.run([*stack.docker, "cp", f"{container}:/rfc-phase6-sync", str(driver)],
                       check=True, timeout=45)
    finally:
        subprocess.run([*stack.docker, "rm", container], check=True, stdout=subprocess.DEVNULL, timeout=25)
    driver.chmod(0o555)
    overlay = stack.work / "phase15-upstream.json"
    overlay.write_text(json.dumps({
        "services": {
            sync_service: {
                "entrypoint": ["/phase15-fixture-sync"],
                "environment": {"RFC_DISCOVERY_FIXTURES":"1", "RFC_PHASE6_DAILY_SECS":"45"},
                "volumes":[f"{stack.ca}:/phase2/ca.crt:ro", f"{driver}:/phase15-fixture-sync:ro"],
                "networks":{"archive_fixture":{}},
            },
            "fixtures":{
                "image":f"{stack.prefix}-fixtures", "entrypoint":["python3","-B","/endpoint.py"],
                "read_only":True, "cap_drop":["ALL"], "pids_limit":64,
                "tmpfs":["/tmp:size=16m,mode=1777,noexec,nosuid,nodev"],
                "networks":["archive_fixture"],
                "volumes":[f"{seed.source}:/fixture-source:ro", f"{ROOT}/scripts/phase2/endpoint.py:/endpoint.py:ro"],
            },
        },
        "networks":{"archive_fixture":{"internal":True}},
    }))
    original = stack.command

    def command(*args, extra=None):
        return original("-f", str(overlay), *args, extra=extra)

    stack.command = command


def measure_backfill(stack, work, revision, capacity, serve_config, serve_overlay):
    def sql(query):
        return stack.sql("-c", query)

    def snapshot():
        return json.loads(sql("""
            SELECT jsonb_build_object(
                'wal_lsn',pg_current_wal_insert_lsn()::text,
                'db_bytes',pg_database_size(current_database()),
                'cas_bytes',(SELECT coalesce(sum(byte_length),0) FROM rfc.blobs),
                'draft_index_bytes',(SELECT coalesce(sum(pg_column_size(indexes)),0) FROM rfc.draft_policy_members),
                'rfc_sequence',(SELECT publication_sequence FROM rfc.active_generation),
                'rfc_count',(SELECT count(*) FROM rfc.generation_documents d JOIN rfc.active_generation a
                    ON a.generation_id=d.generation_id),
                'rfc_jobs',(SELECT count(*) FROM rfc.sync_jobs WHERE finished_at IS NOT NULL),
                'rfc_last_success_ms',(SELECT (extract(epoch FROM max(finished_at))*1000)::bigint
                    FROM rfc.sync_jobs WHERE state='succeeded'),
                'draft',rfc.draft_archive_status())
        """))

    profiles = {}
    for mode in ("rfc_only", "mixed"):
        mixed = mode == "mixed"
        if mixed:
            settings = stack.ingestion.read_text().replace("enabled = false","enabled = true")
            settings += """
inspection_review_ref = "Phase 15 synthetic capacity fixture"
[ingestion.draft.archive]
budget_ref = "Phase 15 synthetic capacity fixture"
daily_https_starts = 1000
daily_rsync_listings = 12
daily_https_bytes = 1073741824
daily_rsync_bytes = 2147483648
daily_runtime_seconds = 9000
projected_storage_bytes = 1048576
"""
            replacement = stack.ingestion.with_suffix(".new")
            replacement.write_text(settings)
            replacement.chmod(0o444)
            replacement.replace(stack.ingestion)
            stack.env["RFC_SERVE_CONFIG_HOST_FILE"] = str(serve_config)
            subprocess.run(stack.command("up","-d","--force-recreate","--no-deps","--wait",
                                          capacity.SERVE,extra=serve_overlay),
                           env=stack.env,check=True,timeout=85)
            stack.run("up","-d","--no-deps","--force-recreate",capacity.phase7.SYNC)
        tiers = {}
        for count in capacity.CONCURRENCY:
            start, before_cpu = snapshot(), capacity.cpu_sample(stack)
            records, samples = capacity.clients(stack, work, count, "draft-comparison",
                                                draft_revision=revision if mixed else None)
            end, after_cpu = snapshot(), capacity.cpu_sample(stack)
            assert start["rfc_count"] == end["rfc_count"] == 10000, (mode, count, start, end)
            tiers[count] = {
                "rfc":capacity.statistics(records,capacity.SECONDS),
                "draft_successes":sum(row[0].startswith("draft_") and row[1]=="ok" for row in records),
                "samples":samples,"start":start,"end":end,
                "cpu_us":{key:after_cpu[key]-value for key,value in before_cpu.items()},
                "wal_bytes":int(sql(f"SELECT pg_wal_lsn_diff('{end['wal_lsn']}','{start['wal_lsn']}')")),
            }
            capacity.recovery(stack)
        profiles[mode] = tiers
    gates = {}
    for count in (1,16):
        gates[count] = {}
        for name,baseline in profiles["rfc_only"][count]["rfc"].items():
            mixed = profiles["mixed"][count]["rfc"][name]
            bp95 = baseline["ok_latency_ms"].get("p95")
            mp95 = mixed["ok_latency_ms"].get("p95")
            def error_rate(outcomes):
                return 1 - outcomes.get("ok",0)/max(1,sum(outcomes.values()))
            gates[count][name] = {
                "p95_ratio":mp95/bp95 if mp95 and bp95 else None,
                "error_rate_change":error_rate(mixed["outcomes"])-error_rate(baseline["outcomes"]),
            }
    archive_work = any(
        tier["end"]["draft"]["coverage"] != tier["start"]["draft"]["coverage"]
        and (tier["end"]["draft"]["coverage"] or {}).get("review_required", 0) > 0
        for tier in profiles["mixed"].values()
    )
    passed = archive_work and all(
        row["p95_ratio"] is not None and row["p95_ratio"] <= 1.1 and row["error_rate_change"] <= 0
        for tier in gates.values() for row in tier.values()
    )
    return {"profiles":profiles,"guardrails":gates,"archive_work_observed":archive_work,"passed":passed}
