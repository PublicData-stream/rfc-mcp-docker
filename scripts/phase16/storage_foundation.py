#!/usr/bin/env python3
"""Offline schema-21 serving-mode foundation probe using disposable PostgreSQL."""

import argparse
from pathlib import Path
import subprocess
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]


def run(context, image=None):
    docker = ["docker"] + (["--context", context] if context else [])
    name = f"rfc-phase16-{uuid.uuid4().hex[:12]}"
    if image is None:
        image = next(line.split("image: ", 1)[1] for line in (ROOT / "compose.yml").read_text().splitlines()
                     if "image: docker.io/library/postgres:" in line)

    def command(*args, **kwargs):
        return subprocess.run([*docker, *args], text=True, check=True, timeout=90, **kwargs)

    def sql(statement, *, fail=False):
        result = subprocess.run([*docker, "exec", "-i", "-w", "/migrations", name,
                                 "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "rfc"],
                                input=statement, text=True, capture_output=True, timeout=90)
        assert (result.returncode != 0) == fail, (result.stdout, result.stderr)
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
        future = migration.index("SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 22)")
        upgrade = migration.index("\\if :{?upgrade_from}", future)
        current = migration
        migration = current[:future] + current[upgrade:]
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
        sql("\\set upgrade_from 21\n\\set upgrade_to 22\n\\set upgrade_pointer '|0'\n\\set upgrade_readable ''\n" + current)
        assert sql("SELECT max(version) FROM rfc.schema_migrations;") == "22"
        sql(current)
        assert sql("SELECT count(*) FROM rfc.private_publication_lanes WHERE NOT enabled AND publication_sequence=0;") == "2"
        assert "Private RFC lane is disabled" in sql("""SET SESSION AUTHORIZATION rfc_sync;
            SELECT pg_try_advisory_lock(-1::bigint);
            INSERT INTO rfc.generations(parser_version,index_version,serving_mode)
            VALUES ('fixture','fixture','private');""", fail=True)
        assert "Public publication" in sql("""BEGIN;
            WITH enabled AS (UPDATE rfc.private_publication_lanes SET enabled=true WHERE corpus='rfc')
                SELECT pg_try_advisory_lock(-1::bigint);
            INSERT INTO rfc.generations(parser_version,index_version,serving_mode)
                VALUES ('fixture','fixture','private');
            SET SESSION AUTHORIZATION rfc_sync;
            SELECT rfc.promote_generation(currval('rfc.generations_id_seq'),0,false);
            COMMIT;""", fail=True)
        assert sql("""BEGIN;
            SET SESSION AUTHORIZATION rfc_sync;
            SELECT pg_try_advisory_xact_lock(-4::bigint);
            SELECT rfc.clarify_restriction(2,evidence,'license','fixture-reviewer','fixture-review',5,0)
                FROM rfc.original_restriction_evidence WHERE epoch=2;
            COMMIT;""") == "t\n1"
        assert sql("""SELECT r.domain,e.domain,e.denied,c.operator,c.reviewer
            FROM rfc.restriction_domains r JOIN rfc.effective_restriction_domains e USING (epoch,corpus)
            JOIN rfc.restriction_clarifications c ON c.restriction_epoch=r.epoch WHERE r.epoch=2;""") == \
            "unclassified|license|4|rfc_sync|fixture-reviewer"
        assert sql("SELECT safety_epoch FROM rfc.private_safety_state;") == "6"
        assert sql("SELECT rights_epoch FROM rfc.policy_state;") == "5"
        assert sql("SET SESSION AUTHORIZATION rfc_serve; SELECT rfc.draft_denied('draft-test-mode',0::smallint);") == "0"
        assert "restriction evidence does not allow" in sql("""BEGIN;
            SET SESSION AUTHORIZATION rfc_sync;
            SELECT pg_try_advisory_xact_lock(-4::bigint);
            SELECT rfc.clarify_restriction(5,evidence,'license','fixture-reviewer','fixture-review',5,1)
                FROM rfc.original_restriction_evidence WHERE epoch=5;""", fail=True)
        assert sql("""BEGIN;
            SET SESSION AUTHORIZATION rfc_sync;
            SELECT pg_try_advisory_xact_lock(-4::bigint);
            SELECT rfc.deny_source_rights(8174,4,'legal_takedown','fixture-hold',5);
            COMMIT;""") == "t\n6"
        for role, scope, opposite in (("rfc_serve", "public", "private"),
                                      ("rfc_serve_private", "private", "public")):
            who = f"SET SESSION AUTHORIZATION {role};"
            assert sql(who + f"SELECT count(*) FROM rfc_{scope}_read.generations;") == "0"
            assert sql(who + f"SELECT rfc_{scope}_read.lock_generation(123456);" ) == "f"
            for table in ("rfc.document_versions", "rfc.private_publication_lanes",
                          f"rfc_{opposite}_read.generations"):
                assert "permission denied" in sql(who + f"SELECT * FROM {table};", fail=True)
            assert "permission denied" in sql(
                who + f"UPDATE rfc_{scope}_read.generations SET state='published';", fail=True)
            assert "permission denied" in sql(who + "SELECT * FROM rfc.restriction_clarifications;", fail=True)
            assert "permission denied" in sql(who + "SELECT pg_advisory_xact_lock_shared(123456);", fail=True)
        # Fresh initialization is checked in the same disposable container only.
        sql("DROP SCHEMA rfc_public_read,rfc_private_read,rfc CASCADE;")
        sql(current)
        assert sql("SELECT max(version) FROM rfc.schema_migrations;") == "22"
        assert sql("SELECT safety_epoch FROM rfc.private_safety_state;") == "0"
        print("Phase 16 storage: fresh installation, populated upgrade, role isolation and repeat migration passed")
    finally:
        subprocess.run([*docker, "rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context")
    parser.add_argument("--image")
    args = parser.parse_args()
    run(args.context, args.image)
