# Phase 9 Internet-Draft discovery

The baseline at `9831dc6` uses PostgreSQL schema 14, RFC manifest formats
1–5, and five anonymous read-only MCP tools. This report supplies the evidence
for the [Draft architecture decision](decisions/0013-internet-draft-corpus.md).

## Official archive observations

The bounded replay started on 2026-12-01 at 13:22 UTC. The IETF publishes
the same archive over HTTPS and as `rsync.ietf.org::id-archive`. Its active
repository has a different purpose and membership. An active-repository
absence is insufficient evidence of archive removal. [IETF Open records](https://www.ietf.org/about/open-records/) · [Repository and archive](https://authors.ietf.org/submitting-your-internet-draft)

The metadata-only rsync listing exited successfully after 5.446 seconds
with 36,196,853 bytes of listing output. Counts cover regular files with
canonical Draft revision names and `.txt` or `.xml` suffixes. The flat
listing had no duplicate canonical format entries or unparseable rows.
It also contained 156,837 other regular files and 268 Draft-like TXT/XML
names outside the probe's canonical grammar. The composition and overlap
of those 268 entries remain open. Treat the canonical count as a measured
floor pending their classification.

| Listed scope | Revisions or files | Artifact bytes |
| --- | ---: | ---: |
| Canonical distinct revisions | 183,619 | 15,215,438,115 across both formats |
| TXT only | 102,029 | |
| XML only | 1 | |
| TXT and XML | 81,589 | |
| TXT files | 183,618 | 9,641,024,961 |
| XML files | 81,590 | 5,574,413,154 |

Median and p95 file sizes were 34,202 and 155,028 bytes for TXT and
42,319 and 207,881 bytes for XML. The largest listed files were 5,245,592
bytes for TXT and 2,414,277 bytes for XML. The probe's smaller 2 MiB
per-artifact limit applies to the named sample. Phase 11 must account for
the larger official artifacts when setting acquisition limits.

Five named public revisions supplied ten pairs. All matched byte for
byte. The probe compared raw bytes before summarizing with SHA-256.
Nothing from the transfers was installed in a mirror. The HTML metadata
sources below document the selection rationale and do not substitute for
the paired archive observations.

| Exact revision | Evidence | Matched TXT bytes | Matched XML bytes |
| --- | --- | ---: | ---: |
| `draft-ietf-6lo-schc-15dot4-15` | Active in the observed [Datatracker list](https://datatracker.ietf.org/doc/active/) | 127,463 | 122,199 |
| `draft-ietf-6lo-schc-15dot4-14` | Earlier revision of the same [series](https://datatracker.ietf.org/doc/draft-ietf-6lo-schc-15dot4/) | 127,461 | 122,198 |
| `draft-ietf-quic-transport-34` | Archived precursor series for [RFC 9000](https://datatracker.ietf.org/doc/rfc9000/) | 476,100 | 701,641 |
| `draft-tsvwg-quic-protocol-02` | Expired and explicitly replaced by `draft-hamilton-early-deployment-quic`. [Datatracker record](https://datatracker.ietf.org/doc/draft-tsvwg-quic-protocol/02/) | 82,698 | 74,115 |
| `draft-fossati-tls-attestation-10` | Public revision announcing author withdrawal. That announcement and archive presence are separate observations. [Datatracker record](https://datatracker.ietf.org/doc/draft-fossati-tls-attestation/10/) | 74,130 | 127,592 |

SHA-256 digests of the compared originals from that run are recorded
below. Each digest was identical on the two transports.

```text
4d587ceabf0a6fa5b6d94205300f07fb070d49ba046a2311194e21b98a9fc4a3  draft-fossati-tls-attestation-10.txt
d0e3fbe712bac8b68acebdd88d73d507a46dadeabdca9463236d3c7348189e6e  draft-fossati-tls-attestation-10.xml
cf13fca156ab23051d29ce75b45d0bbe369c25d2b599e24c211fe0413f6f746e  draft-ietf-6lo-schc-15dot4-14.txt
c3a32f906a344dfc124f9a70b2b0013933e70f39e4cc6fd99a1f6ed73ab3a0f4  draft-ietf-6lo-schc-15dot4-14.xml
c267e3c93e30379c36e08c0ed6a3e9044a75d95b6091f5b407be9c0f104d5529  draft-ietf-6lo-schc-15dot4-15.txt
53f95da7cd177d2ae70d831e8d727c69e6f9e69d1489c4081703efc01d336adf  draft-ietf-6lo-schc-15dot4-15.xml
d7f4b742ef216af3b4ce3bc5af2fe58d04e0ff1fea2d13145462701b959dda55  draft-ietf-quic-transport-34.txt
5fd831ebc4bd2bc42c93ab3713784093740be312c431a9154fd86348cf66e912  draft-ietf-quic-transport-34.xml
a7d145ed10e980a9a2c51c76ebcf68e088868781b74460b09796909ed7386ca3  draft-tsvwg-quic-protocol-02.txt
96ad1ac8d7a71d119cc4a53e7287713ee35f6ed2444314b4df930fa53c8ccf4e  draft-tsvwg-quic-protocol-02.xml
```

The named sample is deliberately small and XML-bearing. TXT-only coverage
is measured from inventory and represented by a synthetic fixture in the
probe's offline checks. The metadata-only sample includes expired
`draft-levine-iduse-01` and a historical series,
`draft-ietf-poised95-std-proc-3`. Its current Datatracker revision was
`06`. The terminal `-3` is part of that series name. [Expired sample](https://datatracker.ietf.org/doc/draft-levine-iduse/01/)

Byte agreement establishes the observation for the exact file and sample
window. It says nothing about agreement across the whole inventory,
independence of the archive infrastructure, or how many historical
revisions are missing. The [IESG archive policy](https://datatracker.ietf.org/doc/statement-iesg-iesg-statement-on-removal-of-an-internet-draft-from-the-ietf-web-site-20121025/)
describes exceptional removal. For removal and rights review, use the
synthetic cases below instead of looking for removed text.

| Case | Inputs and expected interpretation |
| --- | --- |
| Synthetic tombstone | Both transports can show the same removal notice. The notice is a removal observation and yields no original body, even if a retained generation previously had the exact digest. |
| Synthetic ambiguous license | `draft-example-uncertain-00` has a verified public archive identifier, but the revision date is missing and the legend attribution is uncertain. Keep authorized metadata only. The proposed classifier must refuse public body output, internal search, acquisition and retention until each operation has documented authority. |

## Datatracker metadata

Both discovery endpoints and all four resource schemas returned JSON.
The observed read-only resources are `/api/v1/doc/document/`,
`/api/v1/doc/state/`, `/api/v1/doc/docevent/`, and
`/api/v1/doc/relateddocument/`. The API is database-model oriented.
Document, event, and relationship schemas advertise ordering by numeric
`id`. A first attempt at `order_by=name` and filters of the form
`doc=<series>` and `source=<series>` returned HTTP 400. Use the
document-name relationship traversal form and schema-supported ordering.
[API notes](https://datatracker.ietf.org/api/)

A targeted follow-up verified these request shapes with `format=json`
and `limit=5`.

| Check | Query and observed result |
| --- | --- |
| Filter, order, and offset | `document/?type=draft&name__startswith=draft-ietf-6lo-&order_by=id` returned a reported total of 31 on both pages. The second page began at offset 5, the next link retained the filters, and the ten observed IDs were unique and increasing. The first page was unchanged on recheck. |
| Revision history | `docevent/?doc__name=draft-ietf-quic-transport&type=new_revision&order_by=id` reported 35 events. The first five had times and revision strings `00`–`04`. Revision `00` had event time 2016-11-29 00:07:47 UTC. The same query for the historical `draft-ietf-poised95-std-proc-3` reported seven events, with its first entry dated 1995-09-12. |
| Replacement | `relateddocument/?source__name=draft-hamilton-early-deployment-quic&target__name=draft-tsvwg-quic-protocol` returned one `replaces` edge. Its direction is newer series to replaced series. |
| RFC publication | `relateddocument/?source__name=draft-ietf-quic-transport&target__name=rfc9000` returned one `became_rfc` edge. Reversing the two query sides returned zero rows. The RFC document record identifies numeric RFC 9000. |

The page recheck bounds the observation to this run. It does not show
transactional snapshot semantics. Use the advertised stable ID ordering,
window overlap, deduplication, and rechecks in Phase 11. The observed
replacement and publication edges are series-level evidence. They do
not identify which exact revision the link applies to.

The state query with `type__slug__in=draft` returned six states and a
five-row page. The seven document responses yielded an exact latest
revision or RFC identity. Draft RFC fields were null, including on the
QUIC precursor record. Some streams were null, including on the expired
and author-withdrawn samples. For the replaced sample, the Datatracker
document modification time was in 2024 even though the last archived
revision is dated 2016. Use positive revision-event evidence for
submission time. A series modification timestamp or an expiry field
cannot stand in for that evidence.

The request query `type=new_revision&time__gte=2026-11-24` returned a
Datatracker total of 372 through the observation on December 1 and five
events with revision and time present. This is a recent event count
reported by the API. It does not count removals and corrections, confirm
archive presence, or require per-revision metadata requests.

Across the interrupted attempt, replay and targeted schema and query
checks, the probe started 43 HTTPS requests. The reported requests showed
no 429 or `Retry-After`. The actual upstream throttling thresholds remain
unknown. The offline probe verifies stop-on-throttle behavior.

## Capacity

The measured canonical total is **14.17 GiB** of TXT and XML before CAS
deduplication, exclusions, receipts, old corrected bytes, and other
formats. TXT accounts for 8.98 GiB. The paired rsync batch moved
2,035,597 bytes in 3.744 seconds, including setup. The sum of ten HTTPS
request durations was 1.953 seconds, excluding paced gaps. These
measure about 0.52 MiB/s for that rsync batch and 0.99 MiB/s during the
individual HTTPS requests. The sample is too small to predict sustained
throughput. An illustrative single transfer of the 14.17 GiB at the
observed rsync rate would take about 7.8 hours.

With one second between starts, per-file HTTPS alone has lower bounds of
51.0 hours for TXT or 73.7 hours for all 265,208 listed TXT/XML files.
Metadata, retries, and interrupted batches would add time. This is why
initial private backfill needs durable checkpoints and fair pacing.
At the canonical inventory mean of 82,864 bytes per revision including
its available XML, the observed 372 recent events represent about
29.4 MiB of original data if each event adds one representative revision.
Meeting-period bursts, corrections, and a recent XML mix different from
the archive average can increase that volume.

| Filesystem component | Preliminary sizing scenario, incremental to the RFC service |
| --- | --- |
| Canonical mirror | 14.17 GiB to hold one copy of every listed original. Add measured metadata and receipt bytes, retained corrected originals, and preexisting RFC data. |
| Database tables and indexes | Model 1–4 times the listed TXT mass, about 9–36 GiB, for metadata, versions, search structures, and index bloat. Replace these assumptions with measured physical sizes. |
| Peak WAL | Model 0.5–1 times the above DB footprint, about 4.5–36 GiB. Size from measured rewrite, index, checkpoint, and backup overlap in qualification. |
| Private spool and audit | Model separate 2 GiB hard limits for spool and audit, inclusive of transient originals, checkpoint batches, and retained evidence. Adjust after measuring the largest supported batch, evidence growth, and recovery pins. |
| Independent backup and restore | Budget a verified canonical copy plus a dump and an isolated restored DB. Using the modeled DB footprint as the sizing proxy for each DB copy gives about 32–86 GiB before restore WAL and temporary index work. |

These are planning scenarios. Index amplification, deduplication, WAL,
search relevance, and restore costs are unqualified on official Draft
data. Require at least 25% projected free space on **each** affected
filesystem after peak use. Reserve RFC reconciliation slots and shared
request, CPU, DB, and disk capacity before admitting Draft work. Measure
the same RFC traffic and query shapes in RFC-only and mixed runs at one
and 16 clients. Pause Draft work if comparable RFC p95 rises more than
10% or RFC errors increase. Record absolute p95 and resource-limit rates
as well. A production backfill requires a separate approved schedule and
measured capacity.

## Rights review

Use [RFC 5378](https://www.rfc-editor.org/rfc/rfc5378.html) for inbound
rights and [RFC 8721](https://www.rfc-editor.org/rfc/rfc8721.html) for
outbound licensing objectives. The applicable official legal provisions,
original notices, and separate licenses determine each service operation.
The [corrected TLP 5.0](https://trustee.ietf.org/documents/trust-legal-provisions/tlp-5/)
records a March 25, 2015 effective date and distinct whole-work and
excerpt grants in §3.c. Treat the modern paired samples as limited private
unmodified comparison under the provisional §3.c(i) reading. That sample
decision grants no runtime publication or excerpt authority. For the
older sample with unresolved terms, retrieve only metadata.

| Policy question | Review required before enabling the operation |
| --- | --- |
| Governing terms | Match submission timestamp, applicable stream, and notices to the correct revision and artifact. Resolve historical provisions such as RFC 2026 §10, RFC 3667, RFC 3978, and RFC 4748, plus the applicable TLP version. |
| Version transition | The IPMC page still labels December 1, 2026 a proposed TLP 6.0 cutover. Verify any final announcement, stream terms and transition rule before using it. Apply historical terms according to their own scope. [Historic provisions](https://trustee.ietf.org/documents/trust-legal-provisions/) · [IPMC TLP](https://www.ietf-ipm.org/tlp/) |
| Inspection, retention, and internal search | Find affirmative authority for each even when the archive is public. Keep unresolved captures outside public storage. Disable internal body evaluation if it lacks authorization. |
| Whole and paginated delivery | Review §3.c(i) unmodified reproduction where applicable. Evaluate separate delivery receipts for one whole response and sequential continuation. Preserve all original bytes, notices, and attribution. |
| Excerpts and derived data | Review §3.c(iii) and all applicable notices. Attach notice and attribution context for all returned Draft text pages and excerpts. Track rights on derived headings, edges, and match inference. |
| Restrictive legends, third-party content and code | Evaluate no-derivatives, I-D-only, and Pre-5378 legends separately. Document the permission scope for XML and for any separately licensed code component. Document how third-party material affects byte ranges and required notices. |
| Removal and restore | Review retention and disposition separately from public suppression. Preserve and replay the current restrictions before restoring public ingress. |

## RFC compatibility inventory

The following boundaries were traced in the schema-14 checkout. Later
phases must exercise each affected entry point against a retained RFC
generation from this baseline.

| Boundary | RFC assumptions and exposure | Draft extension and verification |
| --- | --- | --- |
| Types and SQL keys | `RfcNumber` is positive. Migration 0001 uses `rfc_number` as the identity domain, with composite membership and version FKs and numeric graph endpoints. Sections, chunks, notices, and relation evidence use document-version FKs and original-byte bounds. [Core](../crates/core/src/lib.rs) · [Base migration](../migrations/0001-storage.sql) | Add separate series/revision and typed target keys. Enforce composite version and corpus FKs and byte ranges. Compare the prior RFC rows across upgrade. |
| Source and checkpoints | Sync discovery and acquisition select numbered RFC Editor filenames. HTTPS receipt identities, XML lineage, rsync comparisons, audited expected lists, checkpoints and candidates are RFC-scoped. [Ingestion](ingestion.md) · [Acquisition](../crates/sync/src/acquisition.rs) · [Source proof migration](../migrations/0011-https-publication.sql) | Add Draft-specific source records and select membership by exact revision and format. Pin both sides' source observations. Verify staged resume and distinct corrections without an RFC receipt reinterpretation. |
| Manifest, CAS, and GC | Manifest members, edges, coverage, and source rows encode numeric RFC identities in formats 1–5. Blob identity is digest and length. Reachability includes generations, observations, evidence, candidates, and restart checkpoints. [Manifest](../crates/storage/src/manifest.rs) · [Recovery](../crates/sync/src/recovery.rs) | Keep exact legacy encodings, add a corpus-bound Draft seal, and extend reachability and backup inventory. Test candidate, retained, orphan, shared-digest, and interrupted-deletion cases. |
| Policy and final response | Policy receipts and denial rows use `rfc_id`. Serve reads per-generation grants plus current denial, then fences buffered tool handoff against the rights epoch. Private policy inspection and restrictions accept numeric RFC identifiers. [Redistribution migration](../migrations/0013-redistribution.sql) · [Policy CLI](../crates/sync/src/policy_cli.rs) · [Response gate](../apps/src/public.rs) | Add exact Draft policy targets to private operations, a shared monotonic fence, and distinct rights receipts. Test all byte-bearing and derived outputs and recovery from an older backup. |
| List, get, table, notices | List emits RFC catalog and original availability, source URLs and pointers. Get and table select an exact numeric RFC, optionally exposing original whole, paginated, section, range, notices or heading bytes. Errors can carry source attribution. [Reads](../crates/search/src/reads.rs) · [MCP API](mcp.md) | Reuse guarded ranges and response budgeting after Draft-specific identity and receipt checks. Compare RFC tool names, inputs, errors, ranges, source notices and outputs. |
| Native and hybrid search | Search DSL, SQL joins, relation traversal, generation ordering and cursors carry numeric IDs. Metadata, titles, and graph coverage come from SQL. Hybrid exact reads verify canonical bytes. Snippets may expose original ranges, witness terms, and notices. Sealed trigrams reuse digest keys, and native lexemes are version scoped. [Query](../crates/search/src/query.rs) · [SQL](../crates/search/src/sql.rs) · [Snippets](../crates/search/src/snippets.rs) · [Byte index](../migrations/0014-byte-trigrams.sql) | Keep the RFC predicate domain and three-valued semantics. Add explicit Draft predicates. Rights-scope each derived path, including digest-shared index use. Compare SQL and bounded fallback against an independent evaluator and byte slices. |
| Regex and cursor boundaries | `rg` accepts RFC-number allowlists and walks authorized original TXT. Regex output includes positions and optionally bytes and notices. The worker runs under independently retained generation fencing. Signed continuations bind the tool, normalized inputs, generation, and rights epoch. [Regex](../crates/search/src/rg.rs) · [Worker](../crates/search/src/worker.rs) · [Search cursor](../crates/search/src/cursor.rs) | Add a Draft-only worker selection path and corpus-bound cursors. Check identical RFC results and cursor lifetimes. Reject cross-corpus replay and verify cleanup under cancellation and revocation. |
| Exported schemas and fixtures | Tool discovery, exported structured schemas, test-support, and fixtures assume RFC-only output and include numeric fixture IDs and groupings. Worker, MCP frames and policy regression probes use that baseline. [Export](../apps/schemas/tools.json) · [App fixtures](../apps/tests/fixtures.rs) · [Wire probe](../scripts/phase0/mcp-wire.py) | Add separate Draft schemas only at exposure. Re-run existing RFC golden contracts. Use deterministic Draft fixtures for mixed corpora and rights-sensitive cases. |
| Feed and publication | The singleton RFC pointer, sequence-checked SQL promotion, exclusive retirement, outbox sequence key, and authenticated `GenerationCommitted` message are RFC-specific. [Promotion](../migrations/0003-publication.sql) · [Control message](../apps/src/control/mod.rs) | Use separate Draft state and outbox identities. Keep existing acknowledgments and replay behavior. Test updates, rollback, and duplicate delivery without affecting RFC state. |
| Upgrades, backup, and roles | Maintenance snapshots the singleton pointer, readable generation IDs and digest inventory. Preflight validates exact schema history, scoped privileges, TLS and pinned RFC reads. Restore recreates stable generation locks. [Upgrade](../scripts/deploy/upgrade.py) · [Maintenance](../scripts/deploy/maintain.py) · [Restore](publication.md#backup-and-restore) | Version the backup inventory and verify both pointers, checkpoint pins, sequence allocator, readable fences, and current restrictions. Rehearse old and new populated states, maintain read-only Serve access and keep Feed off the DB and mirror. |

## Reproduce the bounded probe

The offline check requires Python 3. The opt-in live command also needs
`curl`, `rsync`, Linux `prlimit`, and network access to the official
public endpoints.

```sh
python3 -B scripts/phase9/upstream.py --self-test
umask 077
report_dir=$(mktemp -d /tmp/rfc-phase9-report.XXXXXXXX)
python3 -B scripts/phase9/upstream.py --live > "$report_dir/report.json"
```

The live probe caps the listing at 180 seconds and 128 MiB, the named
batch at eight revisions and 32 MiB per transport, and the HTTPS starts
at 48 total with at least one second between starts. It closes child
processes on timeout and discards temporary document copies. A 429 or
`Retry-After` ends the HTTPS probe. `--skip-rsync` collects HTTPS-only
observations without repeating a listing or transfer. A nonzero exit
from a live run marks evidence required by the probe as incomplete.
Inspect the JSON report for observed fields, sizes, and statuses. [Status
and executed checks](implementation-status.md#internet-draft-phase-9)
