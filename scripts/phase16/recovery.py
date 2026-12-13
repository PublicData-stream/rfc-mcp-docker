#!/usr/bin/env python3
"""Rehearse a paired Schema 23 restore with the independent restriction journal."""

import argparse
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile

from compose_integration import (DRAFT, PRIVATE_SERVE, PUBLIC_NAME, REVISION, assert_original, deployed, phase7, tool)
from oxibelt_ingress import DEFAULT_IMAGE, request
from minikube import Deployment as MinikubeDeployment, SYNC_COMMAND

POLICY = "sync-rights-preflight"


def epoch(stack):
    return int(stack.sql("-c", "SELECT rights_epoch FROM rfc.policy_state"))


POINTERS = """SELECT 'public' AS mode, 'rfc' AS corpus, generation_id,publication_sequence
       FROM rfc.active_generation UNION ALL
    SELECT 'public','internet_draft',generation_id,publication_sequence FROM rfc.draft_active_generation
    UNION ALL SELECT 'private',corpus,generation_id,publication_sequence FROM rfc.private_publication_lanes
    ORDER BY mode, corpus"""


def pointers(stack):
    return stack.sql("-c", POINTERS)


def control(stack, *args, data=None, expect=None):
    command = stack.command("run", "--rm", "--no-deps", "-T", POLICY, *args)
    result = subprocess.run(command, env=stack.env, text=True, input=data,
                            capture_output=True, timeout=45)
    if expect is None:
        assert result.returncode == 0, (result.stdout, result.stderr)
    else:
        assert result.returncode != 0 and expect in result.stderr, (result.stdout, result.stderr)
    return result.stdout.strip()


def save_pair(stack, destination):
    report = stack.capture("run", "--rm", "--no-deps", "-T", "db-maintenance", "--backup-only", timeout=170)
    backup_name = verified_backup_name(report)
    with tempfile.TemporaryFile(dir=destination.parent) as archive:
        subprocess.run(stack.command("run", "--rm", "--no-deps", "-T", "--entrypoint", "tar", "db-maintenance",
                                     "-cf", "-", "-C", f"/backups/{backup_name}", "."),
                       env=stack.env, stdout=archive, check=True, timeout=75)
        unpack_pair(archive, destination)


def verified_backup_name(report):
    receipt = re.search(r"^Verified backup: (pg19-schema23-[0-9TZ]+-[0-9a-f]+)$", report, re.MULTILINE)
    assert receipt, report
    return receipt[1]


def unpack_pair(archive, destination):
    destination.mkdir(mode=0o700)
    archive.seek(0)
    with tarfile.open(fileobj=archive) as bundle:
        bundle.extractall(destination, filter="data")
    info = json.loads((destination / "receipt.json").read_text())
    assert info["history"] == list(range(1, 24)) and info["inventory_version"] == 8
    with (destination / "corpus.dump").open("rb") as stream:
        assert hashlib.file_digest(stream, "sha256").hexdigest() == info["archive_sha256"]
    return info


@contextmanager
def canonical_archive(pair, work):
    with tempfile.TemporaryFile(dir=work) as archive:
        with tarfile.open(fileobj=archive, mode="w") as mirror:
            # The independent backup can use different archive modes. The live
            # mirror must enforce immutable originals and lock inodes.
            def restore_mode(member):
                if member.isfile():
                    member.mode = 0o444
                return member

            for path in (pair / "mirror").iterdir():
                mirror.add(path, arcname=path.name, filter=restore_mode)
        archive.seek(0)
        yield archive


def journal_file(stack, name):
    command = stack.command("run", "--rm", "--no-deps", "-T", "--entrypoint", "cat", POLICY,
                            f"/rfc-policy-journal/{name}.json")
    return subprocess.check_output(command, env=stack.env, text=True, timeout=45)


def install_journal(stack, head, pending):
    for name, content in (("head", head), ("pending", pending)):
        if content is not None:
            # The journal directory remains owned by Sync and separate from the pair.
            subprocess.run(stack.command("run", "--rm", "--no-deps", "-T", "--entrypoint", "/bin/sh",
                                         POLICY, "-ec", f'umask 077; cat > /rfc-policy-journal/{name}.json'),
                           env=stack.env, input=content, text=True, check=True, timeout=45)


def start_pair_database(stack, pair):
    admin = ("--profile", "tools", "run", "--rm", "--no-deps", "-T", "volume-admin")
    stack.run(*admin, timeout=40)
    stack.run("up", "-d", "--wait", "postgres", timeout=135)
    with canonical_archive(pair, stack.work) as archive:
        subprocess.run(stack.command(*admin, "tar -xf - -C /mirror; chown -R 10002:10002 /mirror; sync"),
                       env=stack.env, stdin=archive, check=True, timeout=60)
    stack.restore(pair / "corpus.dump")
    stack.sql("-f", "/migrations/restore-drafts.sql")


def verify_journal(history, cli, state, install, *, head, pending):
    assert state() == (history["before_epoch"], history["pointers"])
    cli("policy", "refresh-startup", expect="trusted restriction journal is missing")
    install(head, pending)
    cli("policy", "refresh-startup", expect="trusted ledger" if pending else "trusted restriction journal")
    changed = json.loads(history["ledger"])
    changed["records"][-1]["reference"] = "untrusted replacement"
    cli("draft", "replay-ledger", str(history["after_epoch"]), data=json.dumps(changed),
        expect="trusted restriction journal")
    assert state() == (history["before_epoch"], history["pointers"])
    for _ in range(2):
        cli("draft", "replay-ledger", str(history["after_epoch"]), data=history["ledger"])
        cli("policy", "refresh-startup")
        assert json.loads(cli("draft", "export-ledger")) == json.loads(history["ledger"])
    assert state() == (history["after_epoch"], history["pointers"])


def verify_restore(stack, pair, history, *, head, pending):
    start_pair_database(stack, pair)
    verify_journal(history, lambda *args, **kwargs: control(stack, *args, **kwargs),
                   lambda: (epoch(stack), pointers(stack)),
                   lambda old, new: install_journal(stack, old, new), head=head, pending=pending)
    stack.run("up", "-d", "--wait", phase7.SERVE, PRIVATE_SERVE, "oxibelt", "oxibelt-private", timeout=120)
    _, denied = tool(stack, "oxibelt-private", "draft_get", {"id": REVISION, "format": "base64"}, client=stack.client)
    assert denied.get("isError"), denied
    _, result = tool(stack, "oxibelt-private", "get", {"id": 100, "format": "base64"}, client=stack.client)
    assert_original(result, history["original"])
    assert request(stack.edge_port("oxibelt-private"), stack.edge_ca, client=stack.unapproved)[0] == 401
    assert request(stack.edge_port("oxibelt"), stack.edge_ca, hostname=PUBLIC_NAME, host=PUBLIC_NAME)[0] == 200


def run(work, docker, prefix, proxy):
    pair = work / "paired-backup"
    source = work / "source"
    source.mkdir()
    with deployed(source, docker, prefix, "dual", proxy) as stack:
        stack.start_data()
        _, draft = tool(stack, "oxibelt-private", "draft_get", {"id": REVISION, "format": "base64"}, client=stack.client)
        assert_original(draft, DRAFT)
        history = {"before_epoch": epoch(stack), "pointers": pointers(stack), "original": stack.originals[100]}
        stack.run("stop", "oxibelt-private", "oxibelt", phase7.SERVE, PRIVATE_SERVE, phase7.FEED,
                  phase7.SYNC, "fixtures", "postgres", timeout=50)
        save_pair(stack, pair)
        stack.run("up", "-d", "--no-deps", "--wait", "postgres", timeout=60)
        old_head = journal_file(stack, "head")
        control(stack, "policy", "restrict", "--draft", REVISION, "--deny", "metadata", "--reason", "legal_takedown",
                "--review-ref", "synthetic post-backup Draft takedown", "--expect-epoch", str(history["before_epoch"]))
        pending = journal_file(stack, "pending")
        history["after_epoch"] = epoch(stack)
        assert history["after_epoch"] == history["before_epoch"] + 1
        history["ledger"] = control(stack, "draft", "export-ledger")
        latest_head = journal_file(stack, "head")
        assert json.loads(pending) == json.loads(latest_head) == json.loads(history["ledger"])
    assert not any((source / "seed/mirror").iterdir())

    for scenario, head, transition in (("pending", old_head, pending), ("head", latest_head, None)):
        destination = work / f"recover-{scenario}"
        destination.mkdir()
        with deployed(destination, docker, prefix, "dual", proxy) as stack:
            verify_restore(stack, pair, history, head=head, pending=transition)
        print(f"Phase 16 Compose recovered the paired Schema 23 backup using the trusted {scenario} journal")


class MinikubeRecovery(MinikubeDeployment):
    def state(self):
        return int(self.database("-c", "SELECT rights_epoch FROM rfc.policy_state")), self.database("-c", POINTERS)

    def stop(self, *resources):
        self.kubectl("delete", *resources, "--ignore-not-found=true", "--timeout=75s", timeout=90)

    def operators(self):
        self.node_command("install", "-d", "-m", "0700", "-o", "10002", "-g", "10002",
                          f"{self.node_work}/replay-input")
        self.pod("policy-operator", f"{self.prefix}-sync", 10002, ["/bin/sleep", "1800"],
                 env=self.writer_env(), mounts=(*self.writer_mounts(),
                     self.host("replay-input", "/replay-input", "replay-input")), scratch="512Mi")
        self.ready("pod/policy-operator")

    def install_node_input(self, relative, content):
        destination = f"{self.node_work}/{relative}"
        subprocess.run([*self.docker, "exec", "-i", "--user", "10002:10002", self.node, "sh", "-ec",
                        'umask 077; temporary=$(mktemp "${1}.XXXXXX"); '
                        'trap \'rm -f "$temporary"\' EXIT; cat > "$temporary"; '
                        'test -s "$temporary"; mv -- "$temporary" "$1"', "sh", destination],
                       input=content, text=True, check=True, timeout=30)
        assert self.node_command("cat", destination) == content

    def control(self, *args, data=None, expect=None):
        command = [SYNC_COMMAND, *args]
        if data is not None:
            # Stage exact bytes because short stdin streams can be lost in the
            # Minikube exec wrapper before remote command startup.
            self.install_node_input("replay-input/ledger.json", data)
            command = ["sh", "-ec", 'exec "$@" < /replay-input/ledger.json', "sh", *command]
        result = subprocess.run([*self.kube, "exec", "policy-operator", "--", *command],
                                text=True, capture_output=True, timeout=45)
        if expect is None:
            assert result.returncode == 0, (result.stdout, result.stderr)
        else:
            assert result.returncode != 0 and expect in result.stderr, (result.stdout, result.stderr)
        return result.stdout.strip()

    def capture_pair(self, destination):
        self.stop("deployment/rfc-private-edge", "deployment/rfc-private-serve",
                  "pod/public-edge", "pod/public-serve", "pod/feed", "pod/sync", "pod/fixtures", "pod/postgres")
        storage = f"{self.node_work}/backups"
        self.node_command("mount", "-t", "tmpfs", "-o", "size=256m,mode=0700,uid=70,gid=70", "tmpfs", storage)
        try:
            backup = verified_backup_name(self.maintenance("db-backup", "--backup-only"))
            with tempfile.TemporaryFile(dir=destination.parent) as archive:
                subprocess.run([*self.docker, "exec", "--user", "0", self.node, "tar",
                                "-cf", "-", "-C", f"{storage}/{backup}", "."], stdout=archive,
                               check=True, timeout=75)
                unpack_pair(archive, destination)
        finally:
            self.node_command("umount", storage)
        self.database_start(provision=False)
        self.operators()

    def copy_journal(self, head, pending):
        for filename, value in (("head", head), ("pending", pending)):
            if value is not None:
                self.install_node_input(f"journal/{filename}.json", value)

    def recover(self, pair, history, *, head, pending):
        self.provision_node()
        self.inputs()
        self.database_start()
        with (pair / "corpus.dump").open("rb") as archive:
            subprocess.run([*self.kube, "exec", "-i", "postgres", "--", "pg_restore", "--clean",
                            "--if-exists", "--exit-on-error", "-U", "postgres", "-d", "rfc"],
                           stdin=archive, check=True, timeout=75)
        self.database("-f", "/migrations/restore-drafts.sql")
        with canonical_archive(pair, self.work) as archive:
            subprocess.run([*self.docker, "exec", "-i", "--user", "0", self.node, "tar",
                            "-xf", "-", "-C", f"{self.node_work}/mirror"], stdin=archive, check=True, timeout=75)
        self.node_command("chown", "-R", "10002:10002", f"{self.node_work}/mirror")
        self.node_command("sync")
        self.operators()
        verify_journal(history, self.control, self.state, self.copy_journal, head=head, pending=pending)
        self.projections(initialize=False)
        self.edge_inputs()
        self.private_workloads()
        self.start_public()
        self.kubectl("rollout", "status", "deployment/rfc-private-serve", "--timeout=85s", timeout=100)
        self.kubectl("rollout", "status", "deployment/rfc-private-edge", "--timeout=85s", timeout=100)
        with self.edge() as port:
            status, _, body = request(port, self.edge_ca, client=self.client, method="tools/call",
                                      params={"name": "draft_get", "arguments": {"id": REVISION, "format": "base64"}})
            assert status == 200 and json.loads(body)["result"].get("isError"), (status, body[:512])
            status, _, body = request(port, self.edge_ca, client=self.client, method="tools/call",
                                      params={"name": "get", "arguments": {"id": 100, "format": "base64"}})
            assert status == 200
            assert_original(json.loads(body)["result"], history["original"])
        self.ready("pod/public-edge")
        with self.edge("public-edge", 8443) as port:
            assert request(port, self.edge_ca, hostname=PUBLIC_NAME, host=PUBLIC_NAME)[0] == 200


def run_minikube(work, args):
    pair = work / "paired-backup"
    original = work / "source"
    original.mkdir()
    source = MinikubeRecovery(args.minikube_profile, args.context, args.image_prefix, original, "dual")
    try:
        source.start_data()
        source.kubectl("rollout", "status", "deployment/rfc-private-serve", "--timeout=85s", timeout=100)
        source.kubectl("rollout", "status", "deployment/rfc-private-edge", "--timeout=85s", timeout=100)
        with source.edge() as port:
            source.originals(port, client=source.client)
        before, publication = source.state()
        source.capture_pair(pair)
        old = source.node_command("cat", f"{source.node_work}/journal/head.json")
        source.control("policy", "restrict", "--draft", REVISION, "--deny", "metadata", "--reason", "legal_takedown",
                       "--review-ref", "synthetic Minikube post-backup Draft takedown", "--expect-epoch", str(before))
        pending = source.node_command("cat", f"{source.node_work}/journal/pending.json")
        ledger = source.control("draft", "export-ledger")
        after, _ = source.state()
        assert after == before + 1 and json.loads(ledger) == json.loads(pending)
        history = {"before_epoch": before, "after_epoch": after, "pointers": publication,
                   "ledger": ledger, "original": source.rfc_originals[100]}
    finally:
        source.close()
    restored = work / "restore"
    restored.mkdir()
    target = MinikubeRecovery(args.minikube_profile, args.context, args.image_prefix, restored, "dual")
    try:
        target.recover(pair, history, head=old, pending=pending)
    finally:
        target.close()
    print("Phase 16 Minikube recovered a paired Schema 23 backup with the latest trusted pending restriction")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", default="rootless")
    parser.add_argument("--image-prefix", required=True)
    parser.add_argument("--minikube-profile")
    parser.add_argument("--proxy-image", default=DEFAULT_IMAGE)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rfc-phase16-restore-", dir="/tmp") as work:
        if args.minikube_profile:
            run_minikube(Path(work), args)
        else:
            run(Path(work), ["docker", "--context", args.context], args.image_prefix, args.proxy_image)


if __name__ == "__main__":
    main()
