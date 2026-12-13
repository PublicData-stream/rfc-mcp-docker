# Publication and recovery

The PostgreSQL `rfc.active_generation` row identifies the active generation and its publication sequence. Sync finalizes the immutable manifest and verifies the original TXT and provenance files on the mirror before moving the pointer. Promotion, demotion, the new sequence, and the pending outbox event commit together. Serve resolves visibility from PostgreSQL at the start of each guarded read. Sync delivers the outbox events as authenticated hints.

## Operator commands

Run these commands with Sync's database credentials, writable mirror, and private staging mounts. Stop Feed and Sync before independently preparing and promoting a candidate. A manual request that attaches to a daemon run receives that run's result.

Sync seals each full candidate with a
sealed selection, audited HTTPS TXT, and a classified RFCXML outcome for
every RFC. Reconciliation and promotion share the existing corpus lock.
[Acquisition and rollout](ingestion.md#run-acquisition)

| Command | Effect |
|---|---|
| `--phase2-reconcile --full` | Prepare a full candidate and report its generation ID, manifest digest, expected sequence, and promotion deadline. |
| `--phase2-reconcile --sample` | Prepare a sample for inspection. Promotion requires full scope. |
| `--phase3-publish GENERATION --expect-sequence SEQUENCE` | Verify and publish a ready full candidate. The first publication expects sequence `0`. |
| `--phase3-rollback GENERATION --expect-sequence SEQUENCE` | Verify and reactivate a retained generation with a new publication sequence. |
| `--phase3-recover` | Reconcile abandoned candidates, stages, interrupted retirement, and registered or orphaned files awaiting deletion. |
| `--phase3-gc` | Run recovery and retire eligible published generations. |
| `--phase3-discard GENERATION` | Retire an explicitly selected ready candidate and reclaim newly unreachable files. |

An expected-sequence conflict leaves the publication untouched. After a lost connection around commit, inspect `rfc.active_generation` and `rfc.notification_outbox` for the intended sequence and generation before retrying. A missing or corrupted file stops promotion. Restore the verified bytes to the original digest path before retrying. Retain the recorded incident for investigation.

An expired audit cycle or a changed incumbent sequence requires a new
reconciliation. The deadline starts when the audit cycle begins and uses
`ingestion.revalidation.interval_seconds`, one day by default. Use the
existing discard command to reclaim a superseded ready candidate. Retained
generations remain available for explicit rollback with their original proof.
Automatic publication completes its job and associated hints in the same
transaction as the pointer and outbox event.

Sync runs recovery before each reconciliation and sweeps abandoned spool and CAS stages. Use `--phase3-recover` for an explicit reclamation pass. It reports blocked and remaining deletion counts. An eligible restart checkpoint can pin a canonical file after the interrupted generation is retired. Expiry and eviction release that pin while generation references still protect published or retained bytes. A queued item with unexpected contents, type, or links remains in place for inspection. Preserve private quarantine. If retiring an eligible generation is busy, repeat GC after the reader has finished. [Interrupted reconciliation](ingestion.md#interrupted-reconciliation)

## Locks and retention

1. Sync takes an exclusive `flock` on the stable writable mirror root, then takes PostgreSQL's session advisory lock `-1` on a dedicated connection. Its filesystem work remains fenced if that connection is lost. The independent migration key is `-2`.
2. A reader resolves the active or pinned generation inside a `READ COMMITTED READ ONLY` transaction. It acquires the shared transaction advisory lock using the nonnegative generation ID and a shared lock on `generation-locks/ID` on the read-only mount. It then rechecks lifecycle state in a fresh statement. Keep all subsequent corpus queries scoped to the returned generation and any future caches keyed by generation and document version.
3. GC holds the sync coordinator and tries the exclusive database lock for the generation. For retained generations it must also take the exclusive mirror lock before making the generation unreadable and pruning its references. A worker supervisor retains a duplicate of the shared mirror lock until its child is reaped. Generation lock files are stable for the lifetime of the mirror and can be recreated when restoring into a fresh mirror before serve starts.

`RFC_RETAIN_GENERATIONS` defaults to three inactive generations. `RFC_RETAIN_HOURS` defaults to 24 hours after demotion. Both protections apply, and the values can be raised. Ready candidates remain protected until discarded or published. Tombstones and outbox metadata remain after reclamation. Bytes shared by any remaining candidate, publication, or retained provenance record stay on the mirror.

## Backup and restore

For schema 15 and later, stop Feed, Sync, one-shot writers, Serve, and PostgreSQL.
Run `compose run --rm --no-deps db-maintenance --backup-only` using the
same project, context, and environment as deployment. Maintenance restores
the database into an isolated cluster and verifies the paired canonical
files before publishing the receipt. Inventory version 2 includes both
pointers and sequences, readable generation fences, ready Draft fences
and seals, checkpoint pins, the Draft outbox, and the shared allocator
watermark.

Schema 22 backups include the serving projection definitions and grants in
the database archive. The mirror backup copies canonical originals and
generation fences. On restore, the Sync startup preflight reconstructs the
Public projection before Serve mounts it.

Schema 23 backup inventories also verify Private Draft operational approvals,
archive control and review records, and the Private publication outboxes.
The paired backup captures the canonical generation fences from both lanes.

The manual commands below describe the legacy RFC-only inventory used
through schema 14.

Stop feed and wait for running sync work to finish. Then stop sync and keep all one-shot sync commands, including GC, paused until the dump and copy have been verified. From the PostgreSQL peer socket, check that `SELECT pg_try_advisory_lock(-1)` returns true in a one-shot session. Serve can continue reading.

Set `BACKUP_DIR` to a private directory on separate storage. Use the stack's
`RFC_ENV_FILE`, `COMPOSE_PROJECT_NAME`, and any required context and overlays
for the backup commands.

```sh
umask 077
docker compose --env-file "$RFC_ENV_FILE" exec -T postgres \
    pg_dump -Fc --schema='rfc*' -U postgres -d rfc > "$BACKUP_DIR/corpus.dump"
docker compose --env-file "$RFC_ENV_FILE" exec -T postgres psql -XqAt -U postgres -d rfc \
    -c 'SELECT generation_id,publication_sequence FROM rfc.active_generation' > "$BACKUP_DIR/pointer"
docker compose --env-file "$RFC_ENV_FILE" exec -T postgres psql -XqAt -U postgres -d rfc \
    -c "SELECT encode(digest,'hex'),byte_length FROM rfc.blobs ORDER BY digest" > "$BACKUP_DIR/blobs"
docker compose --env-file "$RFC_ENV_FILE" exec -T postgres psql -XqAt -U postgres -d rfc \
    -c "SELECT id FROM rfc.generations WHERE state IN ('published','retained') ORDER BY id" \
    > "$BACKUP_DIR/readable"
```

Copy every file listed in `blobs` from the live mirror's
`blobs/blake3/<first-two-hex-digits>/<digest>` to the same relative
path under `$BACKUP_DIR/mirror`. The inventory includes originals,
ready candidates, provenance and checkpoint-pinned bytes. Use
`b3sum` and a byte count to check every file in the independent
copy before resuming Sync and Feed. Save the version and image
references used for the snapshot. Back up private quarantine
separately when it is needed for incident review.

[Automatic Compose upgrades](deployment.md#upgrade-existing-volumes) create
this archive and inventory layout in a new private directory on
`RFC_DB_BACKUP_HOST_DIR`. The maintenance job validates the mirror copies,
restores the archive in an isolated PostgreSQL cluster, and publishes a
receipt only after the restored data matches the source. The previous
supplied-backup command remains available for manual recovery on a
quiescent deployment. For schema 15 and later, use a verified
maintenance backup with the matching receipt and both corpora's inventory
files. The RFC-only manual backup commands above apply to older schemas.

Restore into fresh volumes with the proxy route closed and all three application processes stopped. Provision PostgreSQL and the scoped roles as in the [deployment guide](deployment.md). Provision fresh secrets for the restored instance, or securely supply the prior cursor key when outstanding cursors must survive.

1. Verify the backup inventory, then restore the schema and data over the peer socket using `pg_restore --clean --if-exists --exit-on-error -U postgres -d rfc` with `corpus.dump` on stdin.
2. For schema 15 and later, apply `psql -X -U postgres -d rfc -f /migrations/restore-drafts.sql` over the peer socket. This restores the owner-only lock grant and repairs an allocator watermark behind either corpus.
3. Install the verified canonical tree on the fresh mirror. Restore stable fences for the IDs in `readable` and, for schema 15 and later, `draft_readable` and `draft_ready`. Canonical files and fences belong to Sync UID/GID 10002 and use mode 0444. Flush the files and directories before starting Serve. [Storage layout](storage.md)
4. Compare pointers, sequences, manifests, original ranges, runtime privileges, and the read-only Serve mount. Upgrade a pre-schema-22 restore offline before replaying a schema 22 rights ledger. Verify the ledger, start Serve, and check readiness and the pinned MCP reads used before backup. Start Sync and Feed after those checks pass, then reopen the proxy route. [Restriction ledger recovery](source-policy.md#schema-22-restriction-clarification)

For a corrupt canonical original, close the proxy route, quiesce the stack, and retain the suspect file for investigation. Restore from a matching verified backup or roll back to a complete retained generation with an expected sequence. A rollback cannot recover shared bytes if the rollback target references the same corrupt digest. Recheck readiness, manifests, and original-byte reads before reopening traffic. [Phase 8 restore rehearsal](release-readiness.md#restore-and-client-results)

## Rights changes and rollback

Format-5 candidates bind HTTPS and rsync acquisition evidence. Serve applies
the current emergency restriction ledger to published and retained originals.
Rollback preserves those restrictions.

Keep the rights ledger independently of generation backups. Restore the
latest verified ledger and confirm its epoch before reopening ingress.
[Restriction procedure](source-policy.md#restrict-an-operation-or-recover-the-ledger)

Schema 16 paired backups also verify the shared rights epoch, RFC and Draft
restriction rows, and the private Draft acquisition journal. Follow the latest
[restriction ledger replay procedure](source-policy.md#draft-restrictions-and-ledger-replay)
before reopening ingress after an older restore.

Schema 19 backups track delivery attempts and acknowledgments separately
from immutable Draft publication events. A schema 18 upgrade queues the
entire historical Draft journal. An older verified pair can be restored
with its matching schema and images. Apply the latest restriction ledger
on the restored pair before opening ingress, then verify pinned RFC and
Draft reads at the restored sequences.
