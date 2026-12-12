# RFC redistribution and search

RFC MCP gives readers access to authentic Internet standards and the rest of
the RFC Series. Sync keeps verified official TXT intact, including copyright
notices, legal legends, authorship, line breaks, and form feeds. Serve checks
the BLAKE3 digest before using the bytes and reports the publication status
from the RFC Index. The service returns exact original bytes with attribution.

## Rights by operation

The policy evaluates internal copying and search, complete reproduction,
sequential whole-file delivery, and unmodified quotation independently.
RFC 8721 §§4.1–4.4 gives the dissemination and quotation objectives. The
actual terms come from the applicable outbound grant. The RFC Editor and IPMC
publish affirmative guidance supporting complete reproduction. A separate
grant supports quotation, including quotation of an identified Code Component.
[BCP 78](https://www.rfc-editor.org/rfc/rfc5378.html) ·
[RFC 8721 §4](https://www.rfc-editor.org/rfc/rfc8721.html#section-4) ·
[RFC Editor guidance](https://www.rfc-editor.org/series/rfc-use/) ·
[IPMC guidance](https://www.ietf-ipm.org/faq/)

| Evidence | Operations covered |
| --- | --- |
| RFC Series guidance and applicable historic distribution notices | Complete unmodified reproduction. Sequential delivery uses the same fixed original, with the required context and attribution on each page where the terms permit it. |
| Historical grants and notices | Apply the actual terms in the original, including the explanatory and implementation grant under RFC 2026 §10.4 and Code Component terms under RFCs 3667, 3978, and 4748. |
| IETF Stream TLP 1.0–5.0 | Apply §3.c(i) for complete reproduction and §3.c(iii) for attributed unmodified quotation. Apply the relevant §4 grant to identified Code Components when its conditions are met. |
| IAB, IRTF, and Independent Streams | Apply the applicable outbound terms, including TLP §§8 and 3.a(i) where in effect, and any document-specific grant. |
| Editorial Stream | Apply the general whole-copy guidance and any affirmative document-specific quotation grant. Check for final IPMC terms and their effective dates before applying TLP 6.0. |

When a publication month crosses a TLP effective date, use permissions common
to the plausible editions. Identify the applicable licenses in diagnostics.
[RFC 2026 §10](https://www.rfc-editor.org/rfc/rfc2026.html#section-10) ·
[RFC 3667](https://www.rfc-editor.org/rfc/rfc3667.html) ·
[RFC 3978](https://www.rfc-editor.org/rfc/rfc3978.html) ·
[RFC 4748](https://www.rfc-editor.org/rfc/rfc4748.html) ·
[TLP archive](https://trustee.ietf.org/documents/trust-legal-provisions/) ·
[Corrected TLP 5.0](https://trustee.ietf.org/documents/trust-legal-provisions/tlp-5/) ·
[RFC 5743](https://www.rfc-editor.org/rfc/rfc5743.html) ·
[RFC 5744](https://www.rfc-editor.org/rfc/rfc5744.html) ·
[RFC 5745](https://datatracker.ietf.org/doc/html/rfc5745) ·
[RFC 9920 §6.1](https://www.rfc-editor.org/rfc/rfc9920.html#section-6.1) ·
[IPMC provisions](https://www.ietf-ipm.org/tlp/)

Interpret no-modification and no-derivatives legends according to their scope.
A standard Pre-5378 legend identifies potential limits on inherited rights.
The applicable general quotation grant supports unmodified quotations unless
specific evidence identifies affected material. Check an independent
historical, third-party, or code license for those ranges. Descriptions of
copyright and BSD terms in the body carry no denial by themselves.

Serve can search a verified original internally and return the occurrence's
coordinates and official URL when it lacks a basis to quote the match. It
returns exact quote bytes when the grant and required notice material support
them. Response notice groups carry attribution and applicable conditions once
per RFC per page. [MCP API](mcp.md)

## Diagnose rights

Run the Sync CLI privately. Use the active generation by default or pass
`--generation ID` to inspect a retained generation.

~~~sh
rfc-mcp-docker-sync policy explain --rfc 8174
rfc-mcp-docker-sync policy audit --status unresolved --format json
~~~

These commands report the license evidence, original ranges, unresolved
operations, and emergency denials. Sync applies the policy on verified
material during ordinary reconciliation. Publication continues to depend on
acquisition proof, integrity, and the publication sequence.

## Restrict an operation or recover the ledger

Inspect the current epoch with `policy explain` or `status --json`. Pass
`--deny full_reproduction`, `--deny pagination`, `--deny excerpt`, or
`--deny internal_search`. A full-reproduction denial covers both delivery
forms. An excerpt denial allows metadata-only matches where internal search
is authorized. Internal-search denial leaves body predicates unknown and
excludes the original from regex scanning. The existing `--ceiling` values
retain their effects on public bytes. Restrictions accumulate.

~~~sh
rfc-mcp-docker-sync policy restrict --rfc "$RFC" --deny excerpt \
  --reason rights_revoked --review-ref "$REFERENCE" --expect-epoch "$EPOCH"
~~~

The commit takes effect across Serve replicas and readable generations.
It expires earlier cursors and invalidates buffered responses that have
yet to pass the final rights fence. Keep ingress closed after restoring
an older backup until the latest verified restriction ledger has been
replayed in epoch order and the final epoch and effective rights have
been checked. Back up `rfc.policy_state` and `rfc.policy_restrictions`
with the paired database and mirror inventory. [Publication and recovery](publication.md) ·
[Deployment](deployment.md)

### Draft restrictions and ledger replay

A confirmed exceptional archive removal adds an exact Draft revision to
the private ledger under the same rights fence as RFC restrictions.
Export both ledgers with `rfc-mcp-docker-sync draft export-ledger` to
protected operator storage after recording a restriction. Record the final
epoch and the export digest independently. After a paired schema 16
restore, keep ingress closed and Draft acquisition disabled while checking
the export against that recorded digest. Pipe the verified export to
`rfc-mcp-docker-sync draft replay-ledger FINAL-EPOCH` with the matching Sync
image and database. The command verifies the restored prefix and applies
only the missing suffix in epoch order in one transaction. Compare a new
export with the supplied ledger before resuming service. Handle retained
Draft originals under the documented removal disposition. Phase 12 adds
the guarded Draft read primitives used for private qualification.

### Exact Draft approvals

Schema 17 ties every approval to one revision, representation, BLAKE3
digest, byte length, normalized submission and stream evidence, classifier,
and legal registry. Inspect the named sample with
`policy explain --draft REVISION`. Use `policy audit --draft REVISION
[--generation ID]` to inspect recorded decisions and effective denials.
Both commands print private evidence without original text.

Import a reviewer-supplied JSON decision on stdin with
`policy approve --draft REVISION`. The decision contains `revision`,
`format` (`txt` or `xml`), `digest`, `byte_length`, `evidence`,
`registry`, `classifier`, `review_ref`, `operations`, `license`,
`attribution`, `notices`, and `quotes`. The diagnostic report supplies
the observed digest, length, evidence, registry, and classifier. A license
records `family`, `version`, `section`, and `url`. A notice records
`category`, `start_byte`, and `end_byte`. Each quotation grant has
`start`, `end`, `license`, `legend` (nullable), and optional
`notices`. Ranges are zero-based and half-open. List the granted
operations in the order shown below. Record exact source and authority
in the review, including any applicable authorship or third-party notices.

| Operation | Evidence to review |
| --- | --- |
| `full_reproduction` | Authority for a complete, unmodified copy in the original format. Check TLP §3.c(i) where applicable and any separate third-party restrictions. |
| `pagination` | Authority for sequential whole-file delivery in this service, with attribution and applicable notices on each page. |
| `excerpt` | Authority for exact unmodified byte ranges, with source identification, attribution and applicable notices. Check TLP §3.c(iii) where applicable. |
| `internal_search` | Authority to parse and index the original TXT internally and send eligible inputs to the confined worker. |
| `retention` | Authority for durable private copying, including staged bytes, CAS and their paired recovery copies. |
| `inspection` | Authority for temporary inspection copies. Fill `inspection_review_ref` for the configured sample before enabling its official transfers. |
| `metadata` | Authority for disclosure of the specific metadata and derivations. Body match coordinates also require internal search rights. |

Review each operation independently. Use original notices and corroborated
contribution and stream evidence for the submission date. RFC 5378
describes inbound rights. Use the applicable outbound provisions or an
independent license for service permissions. Review historical
contributions under the historical provisions. Check date-boundary
ambiguity and any final TLP 6.0 transition directly with the IPMC.
Record no-derivatives, Internet-Draft-only and Pre-5378 legends
independently. Review any separate BSD Code Component grant for the exact
component, governing terms, source and license notice. A classifier
proposal or successful byte comparison leaves the decision awaiting
review. [Historical provisions](https://trustee.ietf.org/documents/trust-legal-provisions/) ·
[Corrected TLP 5.0](https://trustee.ietf.org/documents/trust-legal-provisions/tlp-5/) ·
[IPMC TLP status](https://www.ietf-ipm.org/tlp/)

Use `policy restrict --draft REVISION --deny OPERATION --reason CODE
--review-ref REF --expect-epoch EPOCH` for current, revision-wide denials.
Supply comma-separated operations when one decision applies to several.
Use `rights_revoked`, `legal_takedown`, or `evidence_conflict` as the
reason. Use `draft confirm-removal` for corroborated exceptional archive
removal. Both changes advance the common epoch. Export and independently
verify the latest ledger after the change. For schema 17 and later, use the matching
Sync image during recovery to replay the suffix from a verified ledger, including
operation-specific Draft records, before reopening ingress. Schema-16
exports can supply the prefix.

For physical disposition, document the lawful handling of already retained
copies. Publish a clean replacement if the restriction affects a live
generation. Use `draft discard GENERATION` to retire a ready candidate
and `draft gc` for eligible retained generations and unreferenced files.
Check retention floors, shared RFC and Draft CAS references and separately
managed backup copies before claiming erasure. A documented takedown applies
immediately at query and response boundaries while that review proceeds.

### Draft metadata approval

Schema 18 can seal revision metadata and typed Datatracker links even
when TXT is unavailable. Before enabling exposure, inspect the named
sample with `policy explain --draft REVISION`. Review the proposed
`observation.metadata` and use the displayed `metadata_evidence` digest
with the private Sync command.

```sh
rfc-mcp-docker-sync policy approve-metadata --draft REVISION \
  --evidence DIGEST --review-ref REFERENCE
```

The next verified staging window can include the approval when its
normalized facts still match. Changes require review of the new digest.
Body operations continue to use exact-artifact approvals. A current
metadata denial or exceptional removal suppresses the revision in public
reads and continuations. The shared restriction ledger governs recovery.

## Serving-mode foundation

Schema 21 registers existing RFC and Draft generations as `public`. The
current runtime continues to enforce all Public Mode rights rules. Sync and
Serve accept an explicit public configuration and reject private selections;
no license enforcement is disabled by this migration.

The storage model defines `private_mode_auto` as operational approval evidence
for one exact private generation member. It is separate from the license
classification, and does not claim a grant or authorize public disclosure.
This evidence type is not yet used by acquisition or publication.

The writer-only `restriction_domains` view preserves the historical ledger's
operation masks and classifies license-only reasons independently from safety
holds. Explicit takedowns and archive removals are safety holds; ambiguous
historic evidence conflicts remain effective. `private_safety_state` reports
the latest non-license restriction epoch without changing the existing public
rights epoch. An audited domain-clarification workflow and private enforcement
are still required before enabling Private Mode.

### Schema 22 restriction clarification

Use the private Sync CLI to inspect the exact restriction, evidence digest,
and current ledger head.

~~~sh
rfc-mcp-docker-sync policy restriction-evidence --epoch "$RESTRICTION_EPOCH"
rfc-mcp-docker-sync policy clarify-restriction --epoch "$RESTRICTION_EPOCH" \
  --evidence "$EVIDENCE" --domain license --reviewer "$REVIEWER" \
  --review-ref "$REFERENCE" --expect-epoch "$RIGHTS_EPOCH" \
  --expect-clarifications "$CLARIFICATION_SEQUENCE"
~~~

Only historically unclassified restrictions are eligible. The ledger links
the decision to the original mask and evidence, the authenticated Sync
identity, and the named reviewer. Public Mode continues to apply the
original mask. A clarification advances the Private safety epoch. An
additional safety hold can cover an operation already denied on license
grounds.

Set `RFC_POLICY_JOURNAL_DIR` on the operator command and startup rights
preflight to a private directory on independently protected storage. On a
fresh or verified current database, use `policy init-ledger` once to record
the trusted head. A policy change durably writes `pending.json` before
committing and keeps `head.json` until the database confirms the transition.
On restore, replay the trusted pending record when present and the trusted
head otherwise. `draft replay-ledger` checks the supplied ledger against the
independent journal when configured. If the paired backup predates schema
22, restore it with ingress and acquisition closed, then complete the
offline upgrade to schema 22 before replaying the full schema 22 ledger.
Compare a new export with the verified input. Run `policy refresh-startup`
to verify the database and finalize any committed transition before
opening ingress.
