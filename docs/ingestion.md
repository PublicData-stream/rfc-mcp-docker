# RFC discovery and candidate ingestion

Sync runs the same HTTPS-first discovery and durable processing for
manual requests and daemon jobs. It installs original HTTPS TXT and RFCXML
in BLAKE3 CAS, seals TXT indexes in PostgreSQL, and joins both
outcomes in the Sync coordinator. Each required TXT receives a current rsync
audit or a fresh dual-source byte comparison. Manual reconciliation prepares
a ready candidate. The daemon promotes its own full candidates.
[HTTPS-first design](decisions/0010-https-first-rfc-synchronization.md)

## Sync configuration

Use the [schema v2 TOML example](../deploy/ingestion.toml.example). Compose
requires the host file named by `RFC_SYNC_CONFIG_HOST_FILE` and mounts it
read-only for Sync at `RFC_SYNC_CONFIG_FILE`. The file must be regular UTF-8
and at most 16 KiB. Standalone Sync uses safe defaults when the file path is
unset. A configured path must resolve to a readable file. Validation precedes
database connections, source requests, and queue changes. Feed retains its
own format and cadence. [Control and Feed](control.md)

| Active setting | Default | Range |
| --- | ---: | ---: |
| `ingestion.max_accepted_bytes` | 4294967296 | 1–4294967296 |
| `ingestion.discovery.inventory_timeout_seconds` | 120 | 5–120 |
| `ingestion.discovery.full_reconcile_interval_seconds` | 86400 | 3600–604800 |
| `ingestion.https.max_in_flight_requests` | 2 | 1–2 |
| `ingestion.https.min_request_start_interval_ms` | 1000 | 1000–60000 |
| `ingestion.https.request_timeout_seconds` | 30 | 5–30 |
| `ingestion.https.max_attempts` | 3 | 1–3 |

The accepted-byte limit covers original captures and reused inputs. Discovery
also applies it to canonical TXT rehashes. The ten-minute discovery deadline
applies independently of acquisition and audit. Sync schedules opening and closing
catalog captures, TXT, RFCXML, Feed polls, and retries under one request
budget. Valid `Retry-After` on 429 or 503 applies to all classes and survives a
process handoff. Acquisition makes up to three attempts per artifact. A
delay above 30 seconds ends immediate retries. The 900-second target is
informational.

The pipeline table controls descriptor queue depths, the active artifact
window, parser workers, and raw and parse budgets. The active window
requires a reservation of 16 MiB of raw capacity and 128 MiB of parse
capacity per slot. `ingestion.database.batch_size` caps each checkpoint
transaction at 32 available results by default (range 1–32). The active
window can make a batch smaller. Revalidation defaults to one rsync session,
a 512-file batch, a 120-second session timeout, and three attempts with
jittered backoffs of 5 and 30 seconds. The batch also has a 256 MiB cap.
Periodic full reconciliation uses the shorter of the discovery and
revalidation intervals, both one day by default.

Run `rfc-mcp-docker-sync --check-config` with the standard Compose profile
to report effective configuration, the publication gate, scratch and
cgroup capacity, and free bytes and inodes on the spool and audit mounts.
It performs local checks before connecting to PostgreSQL or upstream. Sync uses its startup
snapshot until restart. [Private staging setup](deployment.md#private-sync-staging)

### Translate v1 settings

Start with the v2 example. Preserve explicit values for `max_accepted_bytes`,
`max_in_flight_requests`, `min_request_start_interval_ms`,
`request_timeout_seconds`, and `parser_workers` within the v2 bounds.
Rename `rfcxml_max_attempts` to `max_attempts` and
`max_pending_documents` to `max_active_documents`. Set
`RFC_SYNC_HTTP_CONCURRENCY` and `RFC_SYNC_PARSE_CONCURRENCY` values in
their TOML equivalents and remove both old environment variables. Remove
`txt_provenance`, `[ingestion.rsync]`, and the legacy bulk overlay.
Choose inventory and audit timeouts from their individual v2 fields.
Keep the v1 file and its matched images for schema rollback.

## Run acquisition

Use a disposable project with a private upstream fixture for qualification.
Set `RFC_ENV_FILE` and `COMPOSE_PROJECT_NAME` for the intended stack.
The existing manual command takes `--full` or `--sample`. The sample
selects RFCs 2119, 8174, and 9110. In the Compose project, an invocation
while the daemon runs uses its private Sync-UID socket. A matching request
joins the active run. One different-scope request may wait for the next
run. With the daemon stopped, the CLI acquires the deployment lease and
runs directly. A ready report includes `generation_id`, `manifest_digest`,
`expected_publication_sequence`, and `promotion_deadline_us` in Unix epoch
microseconds. If a manual invocation attaches to a daemon-owned automatic run,
it receives that run's publication outcome. [Publication commands](publication.md#operator-commands)

~~~sh
docker compose --env-file "$RFC_ENV_FILE" \
  run --rm --no-deps rfc-mcp-docker-sync --phase2-reconcile --sample
docker compose --env-file "$RFC_ENV_FILE" \
  exec -T rfc-mcp-docker-sync /usr/local/bin/rfc-mcp-docker-sync --phase2-reconcile --full
~~~

The opening HTTPS catalog supplies the expected TXT set. A bounded rsync
inventory classifies mirror availability. New required TXT that has yet to
appear on the mirror defers the run. Loss of incumbent required TXT,
invalid inventory, local canonical corruption, and unequal opening and
ending catalog bytes fail the run.

Inventory discovery selects only canonical numeric RFC TXT regular files.
It ignores known ancillary entries, including the exact listed
`rfc-ref.txt -> rfc-ref.txt.new` symbolic link. The list-only command
reads metadata, and later rsync operations request canonical filenames.
A rejected listing adds `inventory_rejection` to the acquisition report
with the reason, one-based line number, and a bounded, escaped entry preview.
For a listing rejected after a successful rsync exit, the daemon waits five
minutes before the first automatic retry and fifteen minutes before the
second, then fails the job if the listing is still invalid. A waiting retry
takes priority over later automatic jobs. Manual reconciliation remains
available. Transport failures and source convergence use the existing
30- and 120-second delays.

On a cold run, the two queues request required TXT and RFCXML from HTTPS.
An existing TXT observation can be reused if it proves capture from the
official HTTPS URL, the canonical file rehashes correctly, and the mirror
inventory reports compatible size. The observation keeps its original
verification method. Newly captured TXT records `https_capture`. Both
cases produce audit-pending inputs. A successful TXT checkpoint pins
both the original and its sealed index, even while RFCXML is pending.
RFCXML is independently classified as captured, reused, 404, 410,
malformed, retries exhausted, or fetch failed.

<a id="interrupted-reconciliation"></a>

### Restart durable processing

Run the same reconciliation again after an interruption. Sync matches
checkpoints by scope, exact catalog selection, source, processing
versions, and publication sequence. It verifies canonical length and
BLAKE3 before reusing the original observation and indexes. A missing
checkpoint object is reacquired. A corrupt object stops the run for repair.
Restore verified bytes from a matched backup before retrying a canonical
corruption incident. A changed ending catalog invalidates that selection's
checkpoints.

The checkpoint cap is 40,000 records and 4 GiB of original bytes counted
per record. TXT checkpoints expire seven days after first recording.
Positive RFCXML checkpoints and malformed capture evidence expire
24 hours after capture. Reuse keeps the original observation and expiry.
Readiness clears checkpoints in the transaction that seals generation
membership. An interrupted run can reuse its unexpired audit receipts when
the catalog selection, inventory, and source identity still match.
New runs request XML again after 404, 410, malformed content, or fetch
failure. Expired and evicted artifacts become reclaimable through
`--phase3-recover` when the incumbent and retained generations have no
references to them.

<a id="reconciliation-progress"></a>

The terminal report distinguishes downloaded, reused, sealed and
TXT awaiting audit, classified RFCXML, and joined documents. It includes
the processing digest, queue and disk peaks, parser CPU time, CAS time,
and DB transaction counts. `txt_audited` includes checksum matches and repaired originals.
`membership_committed` counts the candidate's sealed membership. A daemon
report records `published` after the pointer commits. A standalone
candidate reports `ready`. The per-run
spool is cleaned after success and cooperative shutdown, or swept on the
next run after a crash. Deferred and failed manual runs return nonzero.
[Control behavior](control.md#reconciliation-and-publication)

## Audit and repair

Sync stages private copies of sealed HTTPS TXT bytes and runs an rsync checksum
dry run with `--checksum-choice=auto`. A complete session must account for
every selected file. Sync verifies the staged bytes again before committing the
receipt. The recorded method identifies the check that succeeded.

- `https_capture` records bytes from the TLS-authenticated official origin.
  TXT still needs a qualifying audit before publication.
- `rsync_checksum_match` records a successful comparison using rsync's
  negotiated pre-transfer checksum. The manifest records the algorithm
  when it can be determined reliably.
- `dual_source_byte_match` records exact equality of independently acquired
  HTTPS and rsync originals. The accepted bytes come from HTTPS.

RFCXML records its HTTPS source and a terminal fetch or parse outcome.
Rsync audit is inapplicable until an equivalent official XML artifact is
verified and qualified.

A required TXT mismatch triggers a fresh capture from each source through
the same HTTPS start gate and the single rsync session budget. Matching
originals are sealed and rejoined using the HTTPS bytes. Diverging pairs are
quarantined with their observation times, source URLs, and digests. The
private 1 GiB mount holds scope journals capped at 64 MiB total and quarantine
capped at 256 MiB, 128 pairs, and seven days. Sync reports required TXT as
unresolved on exhausted retries or full quarantine. Receipts from interrupted
runs are reusable only within the same fresh selection and source identity.
A completed run requires a fresh audit on the next reconciliation.

For a new RFC awaiting mirror convergence, allow the queued retries and
check the catalog and mirror status before invoking another full reconciliation.
For loss of a previously accepted required TXT, repeated checksum disagreement,
or exhausted quarantine capacity, keep the incumbent serving and retain the
private observations for investigation. Retry after the sources converge or
the local capacity or corruption problem has been resolved.

<a id="schema-9-release-pipeline"></a>
<a id="bootstrap-qualification"></a>
<a id="pipeline-and-recovery"></a>
<a id="txt-provenance-and-reuse"></a>

## Monitor Sync

`status` summarizes live progress, pending and retrying jobs, the most
recent terminal job, publication, and the oldest pending notification.
`watch` follows daemon-owned runs, including manual requests handled by
the daemon. It emits a snapshot on startup, when state changes, and every
30 seconds if idle. While its container remains available, it reconnects
after a transient socket failure. Use logs for a standalone reconciliation.

`diagnose` reads the same observations and checks local startup
prerequisites. Findings include a stable code, severity, evidence, and
suggested action. The daemon may be stopped while PostgreSQL supplies
durable records. Local checks inspect the configuration currently mounted
for the command. A running daemon uses the settings it loaded at startup.
The commands make no upstream or Serve requests and leave jobs, mounts,
and publication state untouched.

All three commands default to person-readable output. With `--json`,
`status` and `diagnose` write one JSON object, and `watch` writes one object
per line. Each includes `schema_version: 1`, the sample time in Unix epoch
milliseconds, and separate `live` and `database` states. An unavailable
source has null data. `watch` marks the database source as `not_requested`.
Treat the two sample times independently because live progress can advance
while PostgreSQL is being read.

| Command | Exit status |
|---|---|
| `status` | `0` when it can read either source, `1` when both sources are unavailable |
| `watch` | `0` on clean interruption or pipe closure, `1` on an access or protocol error |
| `diagnose` | `0` with informational findings or warnings, `1` when any finding is an error |

Invalid monitoring arguments exit `2`. A retry deadline is informational.
An older job may lack a stored reason. Look up the job ID in the Sync logs
in that case.

Structured logs record lifecycle transitions, progress, retries, audit,
publication, and notification delivery. Set `RFC_SYNC_LOG_LEVEL` to
`error`, `warn`, `info` (the default), or `debug`. Debug adds per-RFC
HTTPS and repair outcomes and timings, plus database and rsync audit batch
details. Use the run ID to correlate one attempt, the job ID to correlate
retries, and the publication sequence to follow delivery. The daemon's
terminal `acquisition` log includes the typed inventory reason and line
number on a rejection. The explicit reconciliation command continues to
return its operator report, which can include a bounded preview.
[Compose usage](deployment.md#operate-and-recover)

## Historical qualification

See the [pinned schema 9 ingestion guide](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/docs/ingestion.md)
for the retired acquisition profiles and their benchmark commands. The
[HTTPS-first timing decision](decisions/0010-https-first-rfc-synchronization.md#cold-start-timing)
describes the current production pacing constraint.

## Source rights

Sync derives operation and range rights from verified originals and RFC Index
metadata during candidate assembly. The evidence is bound to the TXT digest,
generation metadata identity, and the policy revision. Reclassification
reuses local verified bytes. Source verification and the HTTPS-first audit
govern publication. [Source policy](source-policy.md)

Schema 14 also derives byte-trigram postings from verified local TXT
originals in a bounded background worker. The worker prioritizes the
active generation and then retained generations. It uses the local
mirror and rechecks search authorization at seal time. Generation
publication can proceed while this work is pending.
[Byte-trigram storage](storage.md#byte-trigram-index)

## Private Internet-Draft acquisition

Schema 16 adds an opt-in Draft sample in the existing Sync daemon. Set
`[ingestion.draft].enabled = true` and populate `sample_revisions` with
one to eight distinct exact revision IDs, then restart Sync. The daemon
starts at most one window per 24 hours and uses spare RFC scheduling
capacity. Changes to the sample take effect at the next window. Read
`rfc-mcp-docker-sync draft status --json` to inspect private progress,
coverage, the comparison outcomes, and the selection seal.

The authoritative availability inventory is the IETF public archive rsync
module. The closing inventory rechecks selected file names, sizes and
modification times. Each accepted TXT or XML observation requires verified
HTTPS and exact rsync byte agreement. These transports share one source
authority. TXT is the coordinate representation. XML structural validation and availability are independent. Sync checks the
archived XML root and exact revision with bounded tokenization. Legacy DTDs
and entity references stay inert during acquisition. The archive and Datatracker provide
separately scoped evidence. Stable Datatracker pages record a bounded
sample observation, with explicit incomplete coverage when a query or
recheck fails or a revision date is unknown.

Each window allows 48 HTTPS starts, two metadata-only rsync listings, 8 MiB
per artifact, and 32 MiB of artifact data per transport. A listing is
bounded to 128 MiB and 180 seconds. Sync reserves attempts and bytes before
transfer and accounts for interrupted attempts conservatively. A window
interrupted during a listing may close with incomplete inventory coverage.
`Retry-After` persists across restart. Live captures are transient and
cleaned from the private spool. The durable journal contains evidence and
coverage for the previous 30 days. The live sample does not install
originals in canonical storage.

When two channels agree on corrected bytes, use
`draft approve-correction REVISION FORMAT OLD-DIGEST NEW-DIGEST REVIEW-REF`
in Sync. The next window must corroborate the exact approved digest pair.
Use `draft confirm-removal REVISION OFFICIAL-REF EXPECTED-EPOCH` after
verifying exceptional removal against official evidence. The current
release applies synthetic tombstones automatically in fixtures. Live
marker recognition requires a corroborated official marker template.
Suspected markers and source disagreement remain held for review.
[Paired backup and rights replay](publication.md#backup-and-restore)

### Daily private Draft staging

Set `[ingestion.draft].stage_approved = true` to stage from successful
daily windows, and record the sample’s transient-inspection basis in
`inspection_review_ref`. Without staging, the sampler records only
observations. Sync carries forward durable request and byte budgets.
It verifies the named inventory, Datatracker submission evidence, and
fresh HTTPS and rsync agreement before staging exact approved originals.
A covered revision with no current exact retention approval can remain
in the candidate with metadata and no original. Stale approvals and
corrected bytes require fresh review.

Use `draft status --json` for the current window and the candidate
generation. Use `draft publish GENERATION --expect-sequence SEQUENCE`
to promote a ready private Draft generation and
`draft rollback GENERATION --expect-sequence SEQUENCE` to select a
retained one. Both give effect to current denials and advance the Draft
sequence. A successful later window replaces an unpromoted daily
candidate through guarded discard. [Rights review](source-policy.md#exact-draft-approvals)

### RFC serving lanes

Schema 23 keeps one pending and one running RFC job per serving mode. The
Sync worker can advance a due job while the other mode waits for retry. In
dual mode, jobs that run together can seal separate candidates from one
verified catalog and audit window. Each candidate keeps its own readiness
record, expected sequence, and publication result. The Sync monitor reports
the Private RFC pointer and its jobs separately when that lane is enabled.
The Private configuration remains guarded pending Phase 16 qualification.

### Draft operational status

The private Sync monitor reports Draft worker state alongside RFC jobs.
`status` shows the Draft pointer, sequence, latest window and staged job,
and the pending notification count. `watch` follows the live worker and
`diagnose` warns when the latest refresh is incomplete or when an enabled
sampler has gone 24 hours without a verified refresh. Publication time
is tracked separately. Events recorded before schema 19 may have unknown
publication times.

RFC jobs can preempt Draft transport and staging. Interrupted transfers
keep their reserved request and byte charges. A window whose listing
was interrupted can report incomplete coverage. Draft work defers when
the next write would consume RFC spool or mirror reserves, including when
the two directories share an underlying filesystem. The check reserves
an additional peer capture and, when staging is enabled, one bounded
window in each writable store.

Run `draft status --json` for per-revision evidence and use `status --json`
for the compact operational view. [Enable or withdraw Draft tools](deployment.md#internet-draft-exposure)

### Private archive backfill

Set the projected storage budget from the approved workload before enabling
the archive. The mirror and HTTPS spool must each retain at least 25% free
space after charging that budget. The example's 64 GiB projection requires
a spool sized for that charge and reserve. The 5 GiB RFC-only spool example
does not meet that archive budget.

Schema 20 adds archive mode to the existing Sync daemon. Set
`[ingestion.draft].enabled = true`, leave `sample_revisions` empty, and
keep `stage_approved = false`. Set an `inspection_review_ref` that applies
to the proposed archive scope and configure `[ingestion.draft.archive]`
with the approved request, transfer, runtime, and storage budget. Treat
the sample settings as a separate mode.

Sync keeps one building candidate for the current scope. It records the
official archive listing and queues the exact TXT and XML names. Each
batch reserves up to 48 HTTPS starts, the 32 MiB artifact allowance per
transport, an additional 12 MiB for HTTPS metadata responses, and five
minutes of runtime. Each metadata-only listing reserves 128 MiB of rsync
output and three minutes. The charges are conservative and persist across
restart. The shared request gate paces official HTTPS and prioritizes RFC
jobs. Draft work checks the RFC disk reserve and a 25% free-space floor
after projected use on the spool and mirror. Include PostgreSQL, WAL,
and backup filesystems in the deployment capacity review.

Use `draft status --json` to inspect the private archive backlog,
reservations, classifications, and review queue. Use `draft archive
pause` and `draft archive resume` to control admission independently of
Serve. A paused worker yields at the next operation boundary. Inspect
each revision through `policy explain --draft REVISION`. Record exact
artifact and metadata approvals with the existing `policy` commands.
Then use `draft archive retry REVISION` to re-evaluate that batch during
an idle or paused window. Record an exclusion with `draft archive
review-gap ITEM EVIDENCE REVIEW-REF`, using the exact digest from status.
An exclusion grants no source, retention, or publication rights. A
listed file can be held even when another format of the same revision
has verified bytes.

Coverage describes the observed official TXT/XML inventory and the
Datatracker queries for its series. Sync queues exact revisions identified
by those queries and retains known revisions when their archive entries
disappear. Review absent formats, unsupported
names, missing metadata, and restrictions explicitly. A listing recheck
establishes observed filename, size, and timestamp agreement across the
window. Exact byte agreement is dated separately. A refresh can reuse
the earlier byte receipt for an unchanged filename tuple after checking
the canonical digest and current exact retention rights. Changed entries
enter reconciliation and require new observations.

When all items are classified, Sync captures the closing inventory and
verifies the batches and canonical originals. The archive manifest binds
the inventory and classified coverage to the reviewed generation. An
operator still uses `draft publish GENERATION --expect-sequence SEQUENCE`.
The closing listing must be less than 24 hours old and rights must still
match the sealed epoch. Sync schedules the next private refresh at least
24 hours after the previous start and waits while a fresh candidate is
ready for review.

The Phase 16 Private worker uses its own `[ingestion.private_draft]` settings,
archive budget, staging directory, and publication sequence. It requires an
inspection review reference and a complete archive budget. Its automatic
promotion requires a closed inventory, classified coverage, byte-verified
batches, and the current trusted safety epoch. The Public and Private Draft
workers can run concurrently on independent schedules and budget state. Both
use the same HTTPS pacing gate and reserve capacity for overlapping writes.
RFC reconciliation preempts both Draft workers.

Add `--mode private` to `draft status --json`, `draft archive pause`,
`draft archive resume`, `draft archive retry`, and `draft archive review-gap`
to operate on the Private archive. Use
`draft rollback GENERATION --expect-sequence SEQUENCE --mode private`
to select a retained Private generation. These commands require the Private
runtime configuration.
