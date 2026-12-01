# 0013 — Independent Internet-Draft publication

The maintainer approved the Phase 10 identity, storage, and locking design.
Source, rights, and activation approvals follow the later phase gates.

RFC MCP Docker will serve the IETF public Internet-Draft archive alongside
the published RFC Series. Include every verifiable public revision for which
the service has the applicable rights. Drafts are works in progress. Archive
coverage can be incomplete, and public availability alone establishes neither
authenticity nor rights. Record the missing evidence and leave the affected
capability disabled. [Phase 9 evidence](../phase9-discovery.md)

## Identity and storage

Keep one deployment, one MCP endpoint, and shared PostgreSQL and BLAKE3
storage. Keep numeric RFC keys, the RFC generation table, and the RFC
active pointer. Use additive Draft tables for series, revisions, artifact
versions, generation membership, and evidence. Allocate Draft generation IDs
from the existing PostgreSQL generation identity sequence through a
coordinator-guarded routine. Each Draft generation has its own table and
uses the common generation lock namespace. This lets existing RFC queries
and recovery routines keep their RFC-only row scope. Restore the allocator
above the maximum ID across both families before resuming writes.

Use distinct typed RFC, Draft series, and Draft revision identities.
Validate canonical ASCII filenames before constructing a source path.
Preserve the revision suffix on the wire and order revisions numerically
within series. Admit historical spelling exceptions only from verified
inventory evidence under the same path and length constraints. Quarantine
ambiguous aliases pending review. Keep revision identity, TXT or XML
artifact version, current Datatracker metadata, and membership distinct.
A correction to an archived revision creates new artifact and receipt
identities. A retained generation or cursor can still identify the exact
prior version, subject to current rights and removal restrictions.

### Reviewed historical filenames

The Phase 10 review compared one official rsync inventory with
Datatracker revision events and HTTPS headers. Schema 15 admits the
following four exact TXT filenames. The archived case in the first row
is a source filename override for the lowercase Datatracker identity.
The other three identities retain their Datatracker punctuation.

| Datatracker revision | Archive filename |
| --- | --- |
| [`draft-albanna-iana-ipv4-mcast-guidelines-00`](https://datatracker.ietf.org/doc/draft-albanna-iana-ipv4-mcast-guidelines/00/) | `draft-albanna-iana-IPv4-mcast-guidelines-00.txt` |
| [`draft-balus-l2vpn-vpls-802.1ah-00`](https://datatracker.ietf.org/doc/draft-balus-l2vpn-vpls-802.1ah/00/) | `draft-balus-l2vpn-vpls-802.1ah-00.txt` |
| [`draft-bradner-1240.his-00`](https://datatracker.ietf.org/doc/draft-bradner-1240.his/00/) | `draft-bradner-1240.his-00.txt` |
| [`draft-conta-ipv6-nd_ext_ind-00`](https://datatracker.ietf.org/doc/draft-conta-ipv6-nd_ext_ind/00/) | `draft-conta-ipv6-nd_ext_ind-00.txt` |

Similar spellings, additional revisions of these historical series, and
overlapping alternative filenames require their own evidence. The
filename review establishes addressing only. Artifact comparison and
rights remain Phase 11 and Phase 12 gates.

### Seals and ownership

Use per-corpus active pointers, expected publication sequences, retention,
and jobs. Preserve RFC manifest formats 1–5 exactly. Seal the Draft
manifest in a new format with a Draft domain tag covering membership,
artifact digests, source comparison, metadata evidence, initial rights
receipts, typed links, and coverage. Enforce corpus ownership, foreign
keys, uniqueness, byte ranges, valid lifecycle transitions, and immutable
sealed rows in PostgreSQL. Record later rights decisions separately.

## Transactions, locks, and recovery

Collect Draft inventory, metadata, and requested artifacts into bounded
private staging before acquiring the common coordinator. Run Draft work in
bounded batches under the existing Sync deployment leader `-3`. Reserve
RFC request, scheduling, database, and storage capacity. Release shared
locks between batches. Scope crash recovery and retention to the owning
corpus. Keep schema changes under the independent migration lock `-2`.

| Operation | Order and failure behavior |
| --- | --- |
| Draft staging and publication | Acquire the stable mirror root lock, then the existing PostgreSQL coordinator `-1`. Commit revalidated staged references and checkpoint pins under that coordinator. Install and flush originals and the generation-lock file before freezing membership and its manifest. In the promotion transaction, recheck proof freshness and the expected Draft sequence, then update only the Draft pointer, sequence, job, and outbox. Inspect that pointer and outbox after an ambiguous commit before retrying. |
| Reader and worker | Resolve the corpus-scoped pointer or pinned generation in a read-only transaction. Take the shared database generation lock, then the shared mirror lock, and recheck membership and lifecycle. Keep the mirror fence through original reads and worker reap. At buffered response handoff, take the shared rights fence and recheck the observed epoch. Fail the response if that check fails. |
| Retirement and shared GC | Enter through the mirror root and database coordinator. Try the live-backup fence `-5` before pruning and defer when a backup holds it. Try the exclusive database generation lock and, for a readable generation, the exclusive mirror generation lock. Defer busy work. Determine reachability across both families, including candidates, checkpoints, observations, and evidence, before enqueuing a digest. Revalidate reachability and canonical file properties before deletion. |
| Rights and restore | Use the existing `-4` rights fence and a common monotonic epoch. When a rights operation needs the coordinator, take it before the rights fence. Keep changes to the latest restriction ledger independently recoverable. Restore both pointers and sequences, all readable generations and fences, and all checkpoint and proof pins from a verified paired DB/mirror backup. Replay and verify the current restriction ledger before opening ingress. |

The private RFC publication message retains its current wire shape and
sequence. Use a distinct Draft outbox keyed by Draft sequence and a
corpus-domain event identity. An RFC receiver must never interpret a Draft
sequence as RFC progress. As part of the private control upgrade, version
any Draft delivery explicitly and retain current authentication, replay
checks, and key rotation. Schedule Draft reconciliation locally. [Current
publication locks](../publication.md#locks-and-retention) · [Private control plane](../control.md)

Fresh and populated upgrades use forward-only additive migrations after
schema 14. Use a maintenance window and a verified paired backup for the
schema 14 to 15 upgrade.
Treat downgrade as a paired restore when binaries or backup formats cannot
read the migrated state. Draft application rollback must preserve RFC
state, current restrictions, and digests referenced by either family.

## Source and rights decisions

The IETF archive inventory tracks availability, Datatracker supplies
lifecycle and relationship evidence, and equivalent HTTPS and rsync
original bytes establish source agreement. The two transports are under
the same authority. Keep transport status, comparison, timestamps, and
source digest evidence distinct. Require an authenticated HTTPS capture
matched by an official rsync byte comparison or a reviewed, equivalent
checksum audit. Incomplete or conflicting proof cannot authorize an
original. Keep verified TXT as the coordinate representation and optional
verified XML as separate evidence. Unavailable TXT permits authorized
metadata with explicit coverage. [IETF Open records](https://www.ietf.org/about/open-records/)

Configure fixed official origins, paced requests, and bounded retries.
Validate redirect destinations, names, media, and sizes. Parse XML without
external resolvers or network access and enforce parser limits. Use
Datatracker bulk or filtered pages with a stable key, deduplication, a
bounded watermark and overlap, and a recheck of the window before sealing.
If a needed filter or stable order is unsupported, pin the collected
observations and report incomplete or stale metadata. A successful recheck
does not establish an atomic upstream snapshot. Store revision-specific
submission evidence independently of a series modification timestamp.

Represent supersession, replacement, current activity, archive presence,
withdrawal, and publication as separate facts. Pin explicit relationships
and their provenance. A reference can point to a revision, series, or RFC,
and may have an unresolved target. Ordinary expiry and archive IO
failures do not establish removal. On official confirmation of exceptional
removal, immediately restrict public display across current and retained
generations and require a documented disposition for any privately held
bytes. Preserve a permitted removal marker and avoid acquiring removed
bytes from other archives. [IESG archive removal policy](https://datatracker.ietf.org/doc/statement-iesg-iesg-statement-on-removal-of-an-internet-draft-from-the-ietf-web-site-20121025/)

Classify each artifact using the documented terms for its contribution date
and stream, the original notices, third-party material, and any applicable
additional license. Assess inspection and retention, internal body search,
whole reproduction, sequential whole-file delivery, and unmodified
excerpts separately. Bind approval to exact revision, format, digest,
terms, and evidence. Public Draft pages and excerpts require all applicable
notice and attribution context. If context cannot fit, return only
otherwise-authorized coordinates or metadata. Unknown internal search
rights produce unknown body predicates and exclude worker access. Metadata,
derived headings, and relationships require their own provenance and
disclosure checks. [Rights evidence and open questions](../phase9-discovery.md#rights-review)

## Public contract

Preserve anonymous read-only Streamable HTTP at `2026-07-28`, the five
RFC tools and their schemas, signed cursor behavior, byte coordinates, and
error contract. Register six additive tools when Draft exposure is enabled
and a readable Draft generation is available.

| Tool | Contract |
| --- | --- |
| `draft_list` | List exact revisions and coverage. Allow a typed RFC relationship filter for clients navigating from an RFC to its related Drafts. |
| `draft_search` | Use bounded three-valued DSL evaluation with Draft identity, status, and typed relationship predicates. |
| `draft_get` | Require an exact revision. Use verified original TXT for whole, bounded range, section, and continuation reads under the applicable rights. |
| `draft_table` | Require an exact revision. Return parser coverage and section ranges, with original headings where permitted. |
| `draft_rg` | Run the confined worker against authorized exact originals in the selected revisions. Use bounded scan and response budgets. |
| `draft_history` | Show the known revisions of an exact series, submission date evidence, coverage, and typed replacement and RFC relationships. |

List, search, and regex default to all known revisions in the pinned
generation, including permitted historical entries. Provide explicit
latest-known selection and an active-only filter. Choose latest known by
numeric revision before applying availability and rights checks. Apply
active-only using explicit current revision evidence. Keep revision
results deterministic with canonical series ordering and numeric revision
tie-breaking. Exact lookup never substitutes another revision. Return
corpus, exact revision, series, official source, work-in-progress status,
and applicable generation, sequence, coverage, and notices. Bind Draft
cursors to corpus, tool, normalized arguments and selector, generation,
rights epoch, and expiry. Keep cross-corpus search and text-changing
diffs outside this delivery.

## Acceptance by phase

| Phase | Required acceptance evidence |
| --- | --- |
| 9 | Review this decision, the boundary inventory, bounded official observations, a preliminary capacity model, and unresolved rights. Record unavailable evidence as an open gate. |
| 10 | Apply a forward migration to empty and populated schema-14 databases. Verify legacy format 1–5 manifests and pinned retained RFC reads. Reject cross-corpus keys, manifest substitution, and excessive grants. Publish and roll back Drafts across a stale-sequence conflict and an interrupted commit. Check independent RFC state and shared-digest GC with checkpoint pins and a concurrent reader. Keep Drafts private. |
| 11 | Replay clean, mismatched, corrected, missing, and tombstoned captures, approved TXT-only and XML-bearing revisions, page drift, missing dates, and throttling. Interrupt and resume a bounded batch. Verify exact TXT comparison, optional XML isolation, idempotent checkpoint recovery, and incumbent preservation for incomplete evidence. |
| 12 | Exercise reviewed rights receipts and denied/unknown cases across whole, paginated, ranged, table, SQL, regex, and snippet reads. Assert original-byte parity for CRLF, form feeds, non-ASCII and non-UTF-8. Restrict a revision during a buffered response and verify subsequent cursors, retained generations, rollback, and old-backup recovery cannot reveal denied data. |
| 13 | Compare discovery, the five RFC schemas, and RFC results and errors to the baseline. Verify the six Draft tools, default all-revision results, explicit latest-known and active-only selection, no older-revision substitution, exact history, typed RFC backlinks, cursor substitution rejection, and bounded search/worker parity. |
| 14 | Rehearse paired upgrade and restores on disposable Compose and Minikube stacks, including populated RFC restrictions and retained generations. Verify both pointers, shared reachability, outbox replay, scoped privileges, and current rights after restore. Inject disk exhaustion, DB/lock loss, stalled workers, and incomplete Draft refresh while checking RFC availability and the live-backup fence. |
| 15 | Qualify pinned images and the mixed workload, including private backfill, at comparable RFC-only and mixed client tiers. Report p50/p95/p99, errors, freshness, request rates, DB pool and WAL, disk, GC, and restore cost. Meet the agreed capacity margins and complete legal, recovery, package, and maintainer approvals before public activation. |

Install with Draft acquisition and exposure disabled. Enable private
sample synchronization, inspect receipts, then backfill privately in
bounded resumable batches under an approved source and capacity budget.
Publish a sealed Draft generation with explicit coverage. Enable public
tools only after operator approval and keep acquisition and exposure
independently disableable. RFC readiness and normal reconciliation
continue through Draft degradation. [Capacity guardrails](../phase9-discovery.md#capacity)
