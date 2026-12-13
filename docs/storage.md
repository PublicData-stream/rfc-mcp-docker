# Phase 1 storage and database

## Mirror layout and durability

The mirror is a Linux filesystem exposed through a Docker Compose named volume. Give Sync UID 10002 write access to its root. Public Serve UID 10001 mounts only the read-only Public subtree. Feed has no mirror mount. Provision the mirror root for Sync ownership with mode 0755. Sync creates the private `staging` and `quarantine` directories with mode 0700. Canonical files have mode 0444.

Schema 23 adds a disabled Private Draft publication lane, format-10 archive
manifests, and read-only Private Draft projections. Private archive membership
uses exact operational approvals linked to the verified originals and
metadata evidence. Active and retained Private Draft generations carry
independent publication sequences and use the same canonical reader fences
as their serving projection. The Public Draft manifests and outbox keep their
original formats. The runtime configuration guards still gate Private Mode.

Use the [mirror volume examples](deployment.md#mirror-volume) for Docker-managed or bind-backed storage. Sync keeps in-flight originals and the shared HTTPS lease in the private spool, and rsync audit receipts and quarantine in the separate audit filesystem. Keep matched PostgreSQL and canonical mirror backups when changing volume backing or qualifying older application versions. [Private staging setup](deployment.md#private-sync-staging) · [Backup and restore](publication.md#backup-and-restore)

The projection preflight prepares the mode marker and served originals for
protected generations in `serve/public`. Sync validates that each canonical
hard link occupies its exact projection path. A projected generation fence
uses the same locked inode as its canonical name. Backups copy canonical
originals once. Reconstruct the serving projection during startup after a
verified restore.

```text
/mirror/
  blobs/blake3/<first two hex>/<64 lowercase hex>
  staging/<unique install ID>/body
  quarantine/<unique install ID>/body
  quarantine/<unique install ID>/incident.txt
```

A blob is the original input, with no encoding or line-ending conversion. Its identity is all 32 bytes of unkeyed BLAKE3. Its database algorithm label is `blake3-256`. Lengths and offsets fit signed PostgreSQL `BIGINT`. Ranges are zero-based and half-open. Empty slices are valid when their endpoint is within the blob.

Sync streams up to the caller's byte limit into an exclusive staging file. After syncing and closing the file it performs a same-filesystem no-replace rename, then syncs both affected directories. It also syncs parent entries as directories are created. Only a successful durable install or successfully revalidated reuse returns a record that the writer repository can register. The volume must support directory sync, `openat2`, and `renameat2(RENAME_NOREPLACE)` under the deployed kernel and Docker seccomp profile.

An occupied path is reusable after length and digest verification. A suspect entry stays in place. Sync keeps the incoming file and bounded error record under quarantine and returns an error. An interrupted operation can leave a private staging entry or a complete unregistered canonical blob. A retry revalidates any canonical blob. Coordinate any repair or cleanup with the sync operator. Keep referenced blobs in place for readers.

## Provision PostgreSQL 19

Production Compose provisions and migrates the catalog during startup.
The peer-socket commands below apply to manual recovery and standalone
storage fixtures. [Compose deployment](deployment.md#initialize-or-upgrade)

1. Initialize the dedicated `rfc` database with the pinned PostgreSQL image and a separate persistent data volume. Use UTF-8, ICU `und`, and SCRAM password encryption. Use a PostgreSQL TLS certificate with a SAN matching the hostname shared on the private Compose database networks. The [Compose test stack](../scripts/phase1/compose.yml) shows the image digest, volume layout, socket permissions, and initialization arguments.
2. As the database administrator on a local connection, run the commands below from the repository or an equivalent read-only migration mount. Enter independent role passwords at the `psql` prompts and make them available to the matching service through secret files. The `rfc_owner` role is NOLOGIN. Migration objects and their default privileges belong to that role.

   ```sh
   psql -X -d rfc -f migrations/roles.sql
   psql -X -d rfc -c '\password rfc_serve'
   psql -X -d rfc -c '\password rfc_sync'
   psql -X -d rfc -f migrations/bootstrap.sql
   psql -X -d rfc -f migrations/migrate.sql
   ```

3. Set `pg_hba.conf` to admit the two runtime roles only to `rfc`, over TLS with `scram-sha-256`, from the private database networks. Reserve local administrative access for provisioning and upgrades. Keep the database port private. Give serve and sync their own `RFC_DB_PASSWORD_FILE` mount and configure `RFC_DB_HOST` and `RFC_DB_CA_FILE`. The database port defaults to 5432 and the mirror root to `/mirror`. Each runtime defaults to its designated login and validates both session and effective role.
4. Run sync's `--phase1-check-storage` first to verify its grants and prepare the mirror, then serve's equivalent check. The commands exit after checking runtime privileges and mount properties. Serve starts PostgreSQL transactions read-only by default and relies on database grants for authorization. The owner-run migration command applies and records the bundled versions transactionally and can be rerun. When upgrading from version 1, rerun `bootstrap.sql` as an administrator before migrating to grant the sync role its session advisory lock.

Schema 7 records source transport and supports rsync-only TXT observations without changing historical observation identities. A null fetch time on an rsync observation records a successful checksum check of an existing staged file. Existing HTTPS observations retain their fetch times and verification status. [TXT provenance and reuse](ingestion.md#txt-provenance-and-reuse)

Schema 8 links a new dual-source HTTPS TXT observation to its rsync evidence. Both refer to the same canonical blob. Schema 9 adds restart checkpoints that pin those observations and valid RFCXML captures until readiness, expiry or eviction. Among runtime roles, only Sync can read the checkpoint table, and writes require the corpus coordinator. [Interrupted reconciliation](ingestion.md#interrupted-reconciliation)

The active pointer starts empty at publication sequence zero. Sync can prepare and freeze a `ready` candidate. PostgreSQL serializes its freeze with insertions of membership, edges, evidence links, and coverage. Document versions are sealed before membership and relation evidence can reference them. The [Phase 3 publication commands](publication.md) update the pointer through a restricted database routine.

Per-generation advisory lock keys are the nonnegative PostgreSQL generation IDs. Readers acquire a shared transaction-scoped lock. Sync retires generations under the corresponding exclusive lock. Key `-1` is reserved for sync coordination and `-2` serializes migrations. [Lock ordering and the mirror fences](publication.md)

### Draft storage in schema 15

Draft series and exact revisions have their own typed keys and tables.
Draft generation IDs share the RFC identity allocator and file fences.
Draft publication uses a separate pointer, sequence, job and outbox.
Format 6 binds a Draft generation to its exact membership, observations,
artifact proofs, rights receipts, relationships and coverage. A correction
preserves both byte identities and the version pinned by retained readers.
The shared collector follows references from both corpora before removing
canonical bytes. Sync owns all Draft database access in this phase.
[Architecture and lock order](decisions/0013-internet-draft-corpus.md)

### Draft acquisition in schema 16

Sync keeps bounded acquisition windows, durable progress, and reviewed
digest corrections in private tables. The journal seal identifies the
observed inventory, Datatracker evidence, and per-format results without
requiring a canonical Draft body. Draft restrictions are keyed by exact
revision and share the RFC restriction epoch. Both ledgers and the
acquisition journal are included in paired backup verification.
[Acquisition and evidence](ingestion.md#private-internet-draft-acquisition) ·
[Restriction replay](source-policy.md#draft-restrictions-and-ledger-replay)

## Manifest format 1

Encode the following ordered tuple as compact UTF-8 JSON. Use arrays, JSON strings, decimal integers, and `null` for absent values. The serializer emits no extra whitespace or trailing newline. Strings sort lexicographically by UTF-8 bytes, integer keys numerically, and nullable RFC keys with null first. Preserve Unicode sequences.

```text
[1, parser_version, index_version, members, edges, coverage]
members  = [[rfc_number, txt_digest, document_version_identity, catalog_metadata_identity], ...]
edges    = [[source_rfc, kind, target_rfc, [evidence_identity, ...]], ...]
coverage = [[scope, rfc_number_or_null, family, state], ...]
```

Sort each collection lexicographically by the shown fields and sort the evidence identities within each edge. Digests are lowercase hex. The writer derives source observation, document index, document version, catalog metadata, and evidence identities by hashing `[record_format, ordered_fields]` with unkeyed BLAKE3. The record format strings and field order are defined in the [writer repository](../crates/sync/src/lib.rs). The manifest and its digest exclude the database generation ID and insertion time. Source observation times remain provenance and participate in source identity.

The [serializer golden test](../crates/storage/src/manifest.rs) fixes the exact bytes, including a non-ASCII string. Its BLAKE3 digest is `6b5a42ee1e42b0746f35e4278e36ac04816a7e27c9f283ece2b2fc58c686119c`.

## Manifest formats 2 and 3

Format 2 appends the ingestion scope, catalog observation identities, policy
registry version, and entries without TXT. Format 3 appends the HTTPS-first
selection, inventory, publication sequence, and audit window, followed by
the normalized TXT and RFCXML evidence in ascending RFC order. A checksum
receipt records an algorithm when negotiation identifies it. An exact-byte
repair records a separate rsync observation. The manifest retains the
original HTTPS observation in both cases. The serializer preserves formats
1 and 2 for historical generations.

## Repeat verification

From the repository on Linux, run the locked offline checks and build and test both Compose profiles.

```sh
cargo fetch --locked
scripts/phase0/check-rust.sh
python3 scripts/phase0/integration.py --project rfc-phase1-regression
python3 scripts/phase1/integration.py --image-prefix rfc-phase1-regression
```

The Phase 1 runner makes two disposable Compose projects and keeps fixture inputs, credentials, dumps, and named-volume backing data under `/tmp`. It captures a quiescent database dump and the reachable blobs, initializes provisioned roles and database grants in the fresh project, imports blobs by digest, then restores schema, ownership, grants, and rows. The read repository checks all fixture manifests and byte ranges in the restored project. The fixture-only binary is built as a separate Docker target.

## Source rights and manifest format 5

Schema 13 stores per-member rights information separately from the sealed
document and its source audit. Format 5 binds acquisition evidence and
fixture provenance. The original serializers and evidence for manifest
formats 1–4 remain available for historical verification. The rights ledger
survives generation deletion and applies to all readable generations.
[Source policy](source-policy.md)

## Byte-trigram index

Schema 14 stores derived version 1 postings by verified original TXT digest.
Each posting is a big-endian three-byte value. Byte-identical originals share
postings across versions and generations. Sync seals sorted, distinct
postings and their digest-bound checksum in one transaction. Serve can read
the seal and postings through a pinned, authorized generation search.
Publication and generation manifests are independent of the index.

Backfill tolerates pending and deferred digests. The index stores at most
131,072 distinct grams for one digest. Larger originals use exact fallback.
GC retires postings in bounded batches after the corresponding corpus
references disappear. A deployment seal audit can retire an inconsistent
derived record for rebuilding from the original. [Online deployment](deployment.md#upgrade-existing-volumes)

### Draft rights and indexes

Schema 17 preserves format-6 Draft manifests and introduces format 7
for rights-reviewed daily candidates. Format 7 seals the window selection,
the exact-artifact approval and derived index payload alongside source
proofs. A member with an original requires a matching retention approval.
Derived TXT indexes also require internal body search. The reader checks
current operation denials and validates the original digest before taking
an indexed predicate result. Index coverage can be unavailable or deferred
at the original-byte parsing and posting limits. A paired backup checks
the Draft seals, approvals, restriction records and window associations.
[Exact Draft approvals](source-policy.md#exact-draft-approvals)

## Draft archive seals

Schema 20 keeps the private archive inventory, pending window, daily
reservations, coverage reviews, and ordered batch receipts in PostgreSQL.
Building archive generations pin their admitted members in the shared
CAS. Sync verifies receipts and canonical bytes in bounded pages before
sealing. The format-9 manifest binds the archive generation, expected
publication sequence, inventory identity, classified coverage, closing
inventory time, rights epoch, and ordered batch receipts.

Paired backup inventory version 6 records the archive queue, reviews,
and verification progress. Maintenance checks batch receipts for
building, ready, published, and retained archives. Restore the database
and mirror together and replay the current rights ledger before
reopening Serve. [Backup and restore](publication.md#backup-and-restore)
