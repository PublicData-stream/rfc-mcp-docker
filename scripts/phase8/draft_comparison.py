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


def seed(project, work, prefix):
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
    project.sql("INSERT INTO rfc.sync_jobs(next_attempt_at) VALUES(clock_timestamp()+interval '30 minutes')")
    return revision, driver


def measure(stack, work, revision, driver, *, capacity):
    from phase10_matrix import ComposeBackend

    config = work / "draft-serve.toml"
    config.write_text("[draft]\nexpose = true\n")
    config.chmod(0o444)
    overlay = ROOT / "deploy/compose.serve-config.yml"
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
