# RFC search DSL

Search returns RFC metadata in ascending numeric RFC order. Every page identifies the corpus generation and publication sequence, including continuations after a publication or rollback. Phase 4 exposes the Rust search interface and the private Compose fixture. Phase 5 wires the interface into the public MCP tool.

## Text predicates

Use `in::fulltext` for the official TXT body and `in::title` for the upstream catalog title.

| Example | Meaning |
|---|---|
| `in::fulltext:"TLS"` | Find the contiguous, case-sensitive bytes `TLS`, including inside `DTLS` |
| `in::title:"TLS"` | Find the same case-sensitive substring in the catalog title |
| `in::fulltext:'handshake TLS'` | Find both PostgreSQL `simple` lexemes anywhere in the same RFC |
| `in::title:'handshake TLS'` | Find both lexemes in the catalog title |
| `in::fulltext:"%_"` | Find a literal percent sign followed by an underscore |

For text predicates, double quotes preserve punctuation, whitespace, line endings, and the original Unicode sequence. Single quotes use the pinned PostgreSQL dictionary for tokenization and case normalization. All terms must occur, in any order, including across chunks. An input with zero searchable terms reports a syntax error.

Escape the active quote delimiter, backslash, newline, carriage return, or tab with a backslash. For example, `in::fulltext:"line 1\r\nline 2"` matches across an original CRLF sequence. In `in::title:'a "quoted" word'`, the double quotes are part of the token input.

## Current RFC status

Use `status::"PROPOSED STANDARD"` to filter the current RFC Editor status
stored in the pinned published generation. The predicate compares the entire
label, not a substring or token. It does not test publication-time status,
stream, STD/BCP numbers, or whether another RFC obsoletes this RFC.

Use double quotes, with the same literal escaping described above. The decoded
label must be at most 128 bytes of printable ASCII. Surrounding ASCII spaces
are removed and ASCII letters are uppercased using deterministic C-collation
comparison; an empty result is invalid. Internal whitespace is preserved,
and punctuation (including percent signs and underscores) is literal.
Unrecognized nonempty labels are accepted. Stored metadata is not rewritten.

```text
status::"PROPOSED STANDARD" AND in::title:'TLS'
status::"PROPOSED STANDARD" AND in::fulltext:"handshake"
status::"PROPOSED STANDARD" AND relation::references:8446
status::"INTERNET STANDARD" OR status::"BEST CURRENT PRACTICE"
status::"PROPOSED STANDARD" AND !is::obsoleted:true
NOT(status::"HISTORIC")
```

Null, empty, or space-only stored status yields UNKNOWN, including under
negation. Nonempty nonmatching status yields FALSE. Only final TRUE matches
are returned. Filtering does not add catalog-only RFCs to the corpus or
require opening originals; excerpts still require positive full-text
evidence and authorization. This predicate is RFC-only.

## Relationships and composition

Every predicate evaluates direct edges. The RFC on the left is the result candidate and `N` is a positive RFC number up to 2,147,483,647.

| Forward predicate | Inverse predicate |
|---|---|
| `relation::references:N` | `relation::referenced_by:N` |
| `relation::normative_reference:N` | `relation::normative_referenced_by:N` |
| `relation::informative_reference:N` | `relation::informative_referenced_by:N` |
| `relation::updates:N` | `relation::updated_by:N` |
| `relation::obsoletes:N` | `relation::obsoleted_by:N` |

`depend::id:N` is an alias of `relation::references:N`. The any-class predicate also includes unclassified references. `is::obsoleted:true` checks for a known incoming obsolescence edge. `is::obsoleted:false` requires complete catalog-wide knowledge of incoming obsolescence.

Use uppercase `AND`, `OR`, and `NOT`. Negation binds first, then `AND`, then `OR`. The `!` operator can precede a predicate or group. `NOT` requires parentheses.

```text
relation::references:8446 AND !is::obsoleted:true
(relation::updated_by:8174 OR relation::obsoleted_by:9110) AND in::title:'TLS'
relation::updates:8446 AND NOT(relation::obsoletes:8446)
```

The following inputs report errors with zero-based, half-open query-byte spans.

| Input | Reason |
|---|---|
| `int::fulltext:"TLS"` | Unknown predicate namespace |
| `in::title:'TLS` | Unclosed quote |
| `in::title:"a" in::title:"b"` | Missing boolean operator |
| `NOT is::obsoleted:true` | Missing parentheses |
| `relation::references:2147483648` | RFC number exceeds the supported range |
| `in::title:'%_'` | No searchable lexemes |
| `status::'PROPOSED STANDARD'` | Status requires a double-quoted literal |
| `status::"   "` | Blank normalized status label |

## Coverage, pages, and excerpts

Positive evidence can establish a match even when coverage is incomplete. An absent edge establishes false only when the relevant source and relationship family are complete. Negating UNKNOWN still yields UNKNOWN. Only final TRUE rows appear. An original blob that fails verification leaves an exact predicate UNKNOWN. The page reports how many evaluated rows had unknown evidence, and the catalog-only count when available.

PostgreSQL evaluates title, status, relationship, and full-text token predicates as sets over the pinned generation. Full-text token matches use the lexeme index. All normalized terms must be present. An indexed positive can be known on a partial index. A negative requires a compatible, complete index and internal search authorization. SQL combines these facts with three-valued logic. Coverage counts final UNKNOWN separately from documents with any unknown text or relationship predicate. Queries containing status predicates also report the page-local `coverage.unknown_metadata` (including zero) and warn with `incomplete_metadata` when nonzero. This counts evaluated RFCs with at least one unknown status fact, even if Boolean composition masks that uncertainty. Legacy queries omit the field; unknown status alone is not an incomplete text or relationship index. Title-only searches can stop evaluating predicates at the first hit beyond the page and count coverage from the member range.

The optional `limit` defaults to 20 and accepts 1–100. PostgreSQL-native pages contain the next matching RFCs after the cursor. These pages count all evaluated RFCs through the last returned hit, including nonmatches. The final page also counts the remaining tail. `catalog_only` describes the pinned generation on every page. When a hit does not fit, the cursor leaves that hit for the next page. A successful native search with no remaining matches finishes with no cursor.

Any exact full-text predicate selects the hybrid executor. Case-sensitive contiguous matches use the original TXT bytes. A sealed byte-trigram index can rule out literal comparisons, and Serve still opens and verifies the original before using a negative. Candidate positives use the exact byte matcher. Short literals and missing index rows use the same bounded matcher. A partial page with `scan_truncated: true` can contain zero hits. Follow any `next_cursor` with the original arguments. Signed v2 cursors retain their pinned generation, publication sequence, and rights epoch across the schema 13 to 14 rollout when the key is retained.

Serve selects an exact-search profile through `[search].exact_profile` in the [Serve configuration](deployment.md#size-and-operate-the-serve-database-pool). Original open attempts, expected read bytes, and comparison work are charged before dispatch. Comparisons are charged as original length multiplied by the number of literals still needing verification. Snippet work uses the same byte budgets.

| Profile | RFCs evaluated | Original opens | Original reads | Comparison work | Internal batch |
|---|---:|---:|---:|---:|---:|
| `legacy` (default) | 512 | 612 | 32 MiB | 512 MiB | 32 |
| `conservative` | 4,096 | 1,024 | 64 MiB | 1 GiB | 64 |
| `expanded` | 16,384 | 4,096 | 128 MiB | 2 GiB | 128 |

Indexed configurations and raised profiles admit at most two concurrent exact searches. Smaller pools may admit one. Saturation returns `resource_limit_exceeded`. Set `[search].disable_byte_index = true` to use bounded fallback with the selected limits. With the legacy profile this setting also restores ordinary pool admission.

The engine accepts up to 8 KiB of query text, 4 KiB per decoded literal, 128 syntax nodes, 16 levels of nesting, and 64 normalized token terms. The SQL statement timeout is 5 seconds and the search deadline is 15 seconds. A deadline returns `deadline_exceeded`. Exceeding the PostgreSQL temporary-file limit returns `resource_limit_exceeded`. Failed native requests return a typed error without a continuation.

Set `include_snippets` to request original-byte excerpts from positive full-text evidence. Snippets are materialized after selecting hits, using the same original-read and comparison budgets. PostgreSQL-native searches without snippets read no original blobs. Each excerpt carries original byte coordinates and refers to the document's complete notice group. The engine returns at most eight excerpts per document and groups excerpts for at most ten documents. Token excerpts require an exact round trip through PostgreSQL's token highlighting on up to 256 KiB of original UTF-8. Where policy, byte verification, notices, or the 256 KiB serialized search payload budget prevent excerpts, the confirmed hit remains available as metadata.

## Source rights and original matches

Catalog metadata and structural information remain available where text
redistribution is restricted. Full-text predicates use internally authorized
originals and can report metadata-only matches. Excerpts require a grant
covering the actual returned bytes and their required notices. Ripgrep scans
the verified whole original when internal search is authorized. A hit with
unresolved excerpt rights reports coordinates and the official URL.
[Source policy](source-policy.md)

## Internet-Draft search

`draft_search` uses the same quoting, escaping, Boolean precedence,
and limits described above. Its `in::title` and `in::fulltext`
predicates operate on reviewed Draft metadata and eligible verified TXT.
A missing or denied original leaves a body predicate unknown. A
relationship with incomplete coverage can establish a positive match,
while an absent edge leaves the predicate unknown.

```text
id::series:"draft-ietf-quic-transport" AND relation::published_as:rfc:9000
id::draft:"draft-example-04" AND in::fulltext:"literal bytes"
is::active:true AND in::title:'transport security'
relation::replaced_by:series:"draft-example-next"
```

Identity predicates take a double-quoted canonical revision or series.
Lifecycle fields are `active`, `expired`, `withdrawn`, `superseded`,
`replaced`, and `published_as_rfc`. Use `replaces` and `replaced_by`
with a typed series target. A positive full-text predicate can
supply a snippet when its coordinates and original bytes are authorized.
[Internet-Draft tool arguments](mcp.md#internet-draft-research)
