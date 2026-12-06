#!/usr/bin/env python3
"""Offline schema-21 serving-mode foundation probe using disposable PostgreSQL."""

import argparse
from pathlib import Path
import subprocess
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]


def run(context):
    docker = ["docker"] + (["--context", context] if context else [])
    name = f"rfc-phase16-{uuid.uuid4().hex[:12]}"
    image = next(line.split("image: ", 1)[1] for line in (ROOT / "compose.yml").read_text().splitlines()
                 if "image: docker.io/library/postgres:" in line)

    def command(*args, **kwargs):
        return subprocess.run([*docker, *args], text=True, check=True, timeout=90, **kwargs)

    def sql(statement, *, fail=False):
        result = subprocess.run([*docker, "exec", "-i", "-w", "/migrations", name,
                                 "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "rfc"],
                                input=statement, text=True, capture_output=True, timeout=90)
        assert (result.returncode != 0) == fail, (statement, result.stdout, result.stderr)
        return result.stderr if fail else result.stdout.strip()

    command("run", "-d", "--rm", "--network", "none", "--name", name,
            "--tmpfs", "/tmp:rw,nosuid,nodev,size=512m", "-e", "PGDATA=/tmp/pgdata",
            "-e", "POSTGRES_DB=rfc", "-e", "POSTGRES_PASSWORD=" + uuid.uuid4().hex,
            "--mount", f"type=bind,source={ROOT / 'migrations'},target=/migrations,readonly", image,
            stdout=subprocess.DEVNULL)
    try:
        for _ in range(60):
            result = subprocess.run([*docker, "exec", name, "pg_isready", "-h", "127.0.0.1", "-U", "postgres",
                                     "-d", "rfc"], capture_output=True, timeout=5)
            if result.returncode == 0:
                break
            time.sleep(1)
        else:
            raise RuntimeError("PostgreSQL did not become ready")
        sql("\\i roles.sql\n\\i bootstrap.sql\n")
        migration = (ROOT / "migrations/migrate.sql").read_text()
        start = migration.index("SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 21)")
        end = migration.index("\\if :{?upgrade_from}", start)
        sql(migration[:start] + migration[end:])
        assert sql("SELECT max(version) FROM rfc.schema_migrations;") == "20"
        sql("""INSERT INTO rfc.generations(parser_version,index_version) VALUES ('fixture','fixture');
               INSERT INTO rfc.draft_generations(id,expected_sequence)
                   VALUES (nextval('rfc.generations_id_seq'),0);
               INSERT INTO rfc.policy_restrictions(epoch,rfc_id,denied,reason,review_ref)
                   VALUES (1,8174,4,'unresolved_rights','synthetic evidence');
               UPDATE rfc.policy_state SET rights_epoch=1;""")
        rfc_before = sql("SELECT to_jsonb(g) FROM rfc.generations g;")
        draft_before = sql("SELECT to_jsonb(g) FROM rfc.draft_generations g;")
        sql("\\set upgrade_from 20\n\\set upgrade_to 21\n\\set upgrade_pointer '|0'\n\\set upgrade_readable ''\n" + migration)
        assert sql("SELECT max(version) FROM rfc.schema_migrations;") == "21"
        assert sql("SELECT to_jsonb(g)-'serving_mode' FROM rfc.generations g;") == rfc_before
        assert sql("SELECT to_jsonb(g)-'serving_mode' FROM rfc.draft_generations g;") == draft_before
        assert sql("SELECT serving_mode FROM rfc.generations UNION ALL SELECT serving_mode FROM rfc.draft_generations;") == "public\npublic"
        assert sql("SET ROLE rfc_sync; SELECT safety_epoch FROM rfc.private_safety_state;") == "0"
        assert "permission denied" in sql("SET ROLE rfc_serve; SELECT * FROM rfc.restriction_domains;", fail=True)
        assert "permission denied" in sql("SET ROLE rfc_sync; UPDATE rfc.generations SET serving_mode='private';", fail=True)
        assert "check constraint" in sql("UPDATE rfc.draft_generations SET serving_mode='private';", fail=True)
        sql("""INSERT INTO rfc.draft_policy_restrictions(epoch,name,revision,denied,reason,review_ref)
                   VALUES (2,'draft-test-mode',0,4,'evidence_conflict','synthetic conflict');
               UPDATE rfc.policy_state SET rights_epoch=2;""")
        assert sql("SET ROLE rfc_sync; SELECT safety_epoch FROM rfc.private_safety_state;") == "2"
        sql("""INSERT INTO rfc.draft_policy_restrictions(epoch,name,revision,denied,reason,review_ref)
                   VALUES (3,'draft-test-mode',0,8,'rights_revoked','synthetic license-only denial');
               UPDATE rfc.policy_state SET rights_epoch=3;""")
        assert sql("SET ROLE rfc_sync; SELECT safety_epoch FROM rfc.private_safety_state;") == "2"
        assert sql("SET ROLE rfc_serve; SELECT rfc.draft_denied('draft-test-mode',0::smallint);") == "12"
        sql("""INSERT INTO rfc.draft_policy_restrictions(epoch,name,revision,denied,reason,review_ref)
                   VALUES (4,'draft-test-mode',0,16,'legal_takedown','synthetic takedown');
               INSERT INTO rfc.draft_restrictions(epoch,name,revision,reason,review_ref)
                   VALUES (5,'draft-test-mode',0,'archive_removed','synthetic removal');
               UPDATE rfc.policy_state SET rights_epoch=5;""")
        assert sql("SET ROLE rfc_sync; SELECT safety_epoch FROM rfc.private_safety_state;") == "5"
        assert sql("SET ROLE rfc_serve; SELECT rfc.draft_denied('draft-test-mode',0::smallint);") == "127"
        sql(migration)
        assert sql("SELECT max(version) FROM rfc.schema_migrations;") == "21"
        # Fresh initialization is checked in the same disposable container only.
        sql("DROP SCHEMA rfc CASCADE;")
        sql(migration)
        assert sql("SELECT max(version) FROM rfc.schema_migrations;") == "21"
        assert sql("SELECT safety_epoch FROM rfc.private_safety_state;") == "0"
        print("Phase 16 storage foundation: fresh and populated upgrade, public-only guard, restriction domains and repeated migration passed")
    finally:
        subprocess.run([*docker, "rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context")
    run(parser.parse_args().context)
