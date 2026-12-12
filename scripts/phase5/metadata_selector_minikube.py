"""Focused RFC metadata/section qualification using the existing Minikube harness."""
import json
import os
from pathlib import Path
import runpy
import sys
import tempfile
import time

SCRIPTS = Path(__file__).resolve().parents[1]


def smoke(args, phase5):
    for variable in ("MINIKUBE_HOME", "KUBECONFIG"):
        value = os.environ.get(variable)
        if not value or Path("/tmp") not in Path(value).resolve().parents:
            raise ValueError(f"set {variable} to a disposable path under /tmp")
    if args.baseline_image:
        raise ValueError("the focused Minikube mode uses only the candidate images")
    sys.path.insert(0, str(SCRIPTS / "phase10"))
    from minikube_matrix import Matrix, POSTGRES

    phase8 = runpy.run_path(str(SCRIPTS / "phase8/integration.py"))
    os.environ["RFC_E2E_PRELOADED"] = "1"
    docker = ["docker", "--context", args.context]
    with tempfile.TemporaryDirectory(prefix="rfc-metadata-kube-", dir="/tmp") as directory:
        work = Path(directory)
        driver = work / "publication-driver"
        phase5.phase3.fixture_driver(docker, args.image_prefix, driver)
        probe = Matrix(args.minikube_profile, args.context, args.image_prefix, work, "/tmp", "/tmp")
        probe.driver = driver
        try:
            probe.apply_resource({"apiVersion": "v1", "kind": "Namespace",
                                  "metadata": {"name": probe.namespace}})
            probe.node_command("mkdir", "-m", "0755", probe.node_work)
            probe.execute([*docker, "tag", POSTGRES, probe.pg_image])
            try:
                probe.load([probe.pg_image, *(f"{args.image_prefix}-{suffix}"
                                             for suffix in ("serve", "sync", "fixtures"))])
            finally:
                probe.execute([*docker, "image", "rm", probe.pg_image])
            archive = work / "corpus.dump"
            with phase8["project"](work / f"{work.name}-seed", args, driver, phase5.Project) as seed:
                seed.start()
                seed.migrate()
                sources = seed.prepare_reviews(numbered=True)
                seed.run("up", "-d", "--wait", "fixtures", timeout=90)
                first = int(seed.reconcile()["generation_id"])
                seed.activate(first, 0)
                second, changed = phase5.stage_numbered_candidate(seed, sources, status_change=True)
                expected = json.loads(seed.invoke("sync", "verify-restore"))
                phase8["dump"](seed.command(), seed.env, archive)
                seed.run("stop", "fixtures", "postgres", timeout=50)
                probe.prepare_inputs(seed, rfc_only=True)

            probe.service("postgres", [5432])
            probe.postgres("pgdata")
            probe.bootstrap()
            probe.restore(archive)
            probe.database("-f", "/migrations/restore-drafts.sql")
            database = {"RFC_DB_HOST": "postgres", "RFC_DB_CA_FILE": "/ca.crt",
                        "RFC_DB_PASSWORD_FILE": "/role-password"}

            def driver_pod(name, role, uid, writable, *arguments):
                probe.pod(name, f"{args.image_prefix}-{role}", uid,
                          ["/publication-driver", *map(str, arguments)], env=database, mounts=(
                              probe.host("ca", "/ca.crt", "ca.crt"),
                              probe.host("password", "/role-password", f"rfc_{role}"),
                              probe.host("mirror", "/mirror", "mirror", not writable),
                              probe.host("driver", "/publication-driver", "publication-driver"),
                          ))
                return probe.done(name)

            assert json.loads(driver_pod("verify-pair", "sync", 10002, False, "verify-restore")) == expected
            probe.pod("fixtures", f"{args.image_prefix}-fixtures", 10004, ["/bin/sleep", "1800"])
            probe.kubectl("wait", "--for=condition=Ready", "pod/fixtures", "--timeout=60s")
            probe.applications()
            tools = probe.rpc("tools/list")["tools"]
            assert {tool["name"] for tool in tools} == {"get", "table", "list", "search", "rg"}
            validators = {tool["name"]: phase5.Draft202012Validator(tool["outputSchema"]) for tool in tools}

            class Client:
                def call(self, name, **arguments):
                    time.sleep(0.21)
                    result = probe.rpc("tools/call", name=name, arguments=arguments)
                    assert not result["isError"], result
                    data = result["structuredContent"]
                    validators[name].validate(data)
                    return data, 0

            client = Client()
            native = 'status::"INFORMATIONAL" AND in::title:"Numbered-section synthetic fixture "'
            hybrid = native + ' AND in::fulltext:"Descendant bytes."'
            assert [h["id"] for h in client.call("search", query=hybrid)[0]["hits"]] == [111]
            search = client.call("search", query=native, limit=1)[0]
            assert [h["id"] for h in search["hits"]] == [111] and search["next_cursor"]
            old_search = phase5.status_chain(client, native, search)
            assert old_search[0] == [111, 112, 113, 114]
            row = next(r for r in client.call("table", id=111)[0]["sections"] if r["number"] == "4")
            number = client.call("get", id=111, section_number="4", max_bytes=9)[0]
            legacy = client.call("get", id=111, section_id=row["section_id"], max_bytes=9)[0]
            old_slice = sources[111][row["range"]["start_byte"]:row["range"]["end_byte"]]
            old_chain = phase5.section_chain(client, 111, number, old_slice)
            assert old_chain == phase5.section_chain(client, 111, legacy, old_slice)
            assert driver_pod("publish", "sync", 10002, True, "publish", second, 1) == "2"
            fresh = client.call("search", query='status::"PROPOSED STANDARD"')[0]
            assert fresh["generation_id"] == str(second) and [h["id"] for h in fresh["hits"]] == [111]
            assert not client.call("search", query=hybrid)[0]["hits"]
            retained = client.call("search", query=native, limit=1, cursor=search["next_cursor"])[0]
            assert retained["generation_id"] == str(first) and retained["publication_sequence"] == "1"
            assert [h["id"] for h in retained["hits"]] == [112]
            assert phase5.status_chain(client, native, search) == old_search
            new = client.call("get", id=111, section_number="4")[0]
            assert new["generation_id"] == str(second) and new["selection"] != number["selection"]
            bounds = new["selection"]
            assert phase5.bytes_from(new["original"]) == changed[bounds["start_byte"]:bounds["end_byte"]]
            assert phase5.section_chain(client, 111, number, old_slice, section_number="4") == old_chain
            print("Minikube verified paired fixture, native/hybrid status and pinned numbered-section reads", flush=True)
        finally:
            probe.close_matrix()
