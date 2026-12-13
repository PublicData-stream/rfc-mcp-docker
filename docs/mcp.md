# RFC MCP API

Send one JSON-RPC message per request to `POST /mcp`. The endpoint uses anonymous, read-only Streamable HTTP at revision `2026-07-28`. Use `server/discover`, `tools/list`, and `tools/call` on independent requests. Responses are JSON. GET and DELETE return HTTP 405. [Streamable HTTP specification](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http)

```http
POST /mcp HTTP/1.1
Host: rfc.example
Content-Type: application/json
Accept: application/json, text/event-stream
MCP-Protocol-Version: 2026-07-28
Mcp-Method: tools/call
Mcp-Name: get

{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get","arguments":{"id":2119},"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"example","version":"1"}}}}
```

## Tools

| Tool | Arguments | Behavior |
| --- | --- | --- |
| `list` | `limit`, `cursor`, `sort` | Lists published members with original TXT. Default order is `id_asc`. Use `id_desc` for descending order. Coverage reports the catalog-only count when known. |
| `search` | `query`, `limit`, `cursor`, `include_snippets` | Uses the [RFC search DSL](search.md), including [current RFC status filtering](search.md#current-rfc-status). PostgreSQL-native queries page by matching RFCs. Exact full-text predicates use bounded scans and may return empty pages with a cursor. Snippets carry original match offsets and notice bundles. |
| `get` | `id`, `section_id`, `filter_section_text`, `section_number`, `range`, `max_bytes`, `cursor`, `format` | Retrieves whole TXT by default. Supply at most one selector. Heading text matches the parser's heading exactly, including case. Section numbers match indexed labels exactly. Ambiguous matches return candidate IDs. Section slices include descendants. |
| `table` | `id`, `max_depth`, `limit`, `cursor` | Lists indexed sections in original order. Includes section IDs, indexed display numbers, depth, parent, parser coverage, and original bounds. Exact heading bytes and the parsed heading label appear when the source policy and complete notices permit excerpts. |
| `rg` | `pattern`, `mode`, `case_sensitive`, `multiline`, `ids`, `context_lines`, `limit`, `cursor` | Searches verified original TXT in RFC and byte order. Returns match coordinates, source attribution, and original bytes where quoting is permitted. |

An exact full-text page can be partial or empty when a work limit is
reached. Follow any `next_cursor` with the same arguments. Search verifies
original bytes for exact predicates and keeps pagination on the pinned
generation. For queries containing `status::"VALUE"`, `coverage.unknown_metadata`
counts evaluated RFCs with missing or blank status, even when other predicates
determine the final result. A nonzero count adds `incomplete_metadata`.
The field is omitted for legacy queries. [Search coverage and budgets](search.md#coverage-pages-and-excerpts)

Arguments are JSON objects. The [exported schemas](../apps/schemas/tools.json) describe input fields and structured success and error output. A tool error uses `isError: true` with a stable code, message, and relevant recovery details. Protocol errors use the JSON-RPC contract for the pinned revision. Successful outputs report the generation and publication sequence as decimal strings. The MCP text block contains serialized JSON matching `structuredContent`.

`list`, `search`, and `table` default to 20 entries and accept 1–100. Send the same normalized arguments when resuming those tools. For `get`, send the same `id` and the returned cursor. Repeated optional arguments must agree with the cursor. Cursors expire within 30 minutes and refer to the original generation. Start a fresh request after `cursor_expired` or `generation_unavailable`.

`rg` defaults to case-sensitive single-line regex, zero context lines, and
20 matches. Use `mode: "literal"` for a fixed string and `multiline: true`
to allow native ripgrep multiline matches. Patterns accept up to 2,048
UTF-8 bytes, context accepts 0–5 lines, and the limit accepts 1–100
matches. Omit `ids` to search across the corpus. An explicit list accepts
up to 100 RFC numbers. Continue with the same normalized arguments and the
returned cursor. A resumed document is evaluated from byte zero.

Each occurrence includes the official `filename`, one-based `line_number`
and `end_line_number`, and a zero-based half-open `match_range`. The end
line is the last line occupied by the match. A zero-width match uses its
start line. On a text-bearing result, `start_byte` and `end_byte` bound
the bytes actually included. Context can be shortened to fit the grant and
response budget. Non-UTF-8 excerpts use base64. A metadata-only hit carries
`content_omitted_reason` and the official source URL. A single notice group
per RFC per page holds source attribution and the applicable conditions for
the excerpts included. The richer match schema is returned by default,
including for existing calls. Strict clients should load the current schema.

`scan_complete` is true when the scan reaches the end of the selected scope
with complete coverage. Metadata-only hits count toward coverage.
The `omitted` array identifies originals the scan skipped on this page.
An omission keeps coverage incomplete across continuation pages. An
incomplete scan can end with `truncation_reason: "source_coverage"` and a null
`next_cursor`. Follow `next_cursor` when present to continue a scan stopped by
a page limit or budget. Each page evaluates up to 128 originals and charges
up to 32 MiB toward `source_bytes_charged`, including scans that stop early.
A failed worker confinement check yields `sandbox_unavailable`.

### Direct numbered sections

To retrieve the indexed section corresponding to a link ending in
`#section-4.1`, pass the label as a JSON string, not the URL or anchor:

```json
{"name":"get","arguments":{"id":10024,"section_number":"4.1"}}
```

For an indexed appendix, use the same selector, for example:

```json
{"name":"get","arguments":{"id":10024,"section_number":"A.1","max_bytes":4096,"format":"text"}}
```

These examples require RFC 10024 and the requested section to be present in the
authorized published generation. Use the exact `number` from
`table.sections[]`, including appendix labels such as `A` or `A.1`.
Labels contain 1–256 ASCII bytes and at most 16 components: a numeric
root or one uppercase ASCII letter, followed by optional dot-separated
nonempty digit components. Leading zeros are significant. No whitespace,
case folding, terminal dot, URL, anchor, or numeric JSON value is accepted.

Supply at most one of `section_number`, `section_id`,
`filter_section_text`, or `range`. A unique indexed match uses the same
original byte selection (including descendants), notices, and range rights
as its section ID. Malformed section numbers or conflicting selectors return
`invalid_arguments`.
No indexed match returns `section_not_found` when
excerpt lookup is permitted; multiple indexed matches return
`ambiguous_section` with up to ten candidate IDs in ordinal order.
A partial or unavailable index can omit original headings, including
duplicate numbered headings, so a missing indexed match does not establish
absence in the original document. Restricted originals remain subject
to the existing source policy and can return `source_policy_restricted`.

Use `max_bytes` and `format` as for other selectors. Resume with the same
`id` and `cursor`, optionally repeating the exact label and compatible
page arguments. A different selector is not interchangeable even if it
identifies the same byte range. The original generation, selection and
rights epoch remain pinned. Existing selector cursors retain their
encoding. Both status filtering and numbered lookup work against existing
schema 20 storage with a compatible Serve image; no migration, re-ingestion,
or reindexing is needed. Use the existing
[compatible Serve replacement procedure](deployment.md#upgrade-existing-volumes)
and refresh tool schemas with `tools/list`. Keep the cursor key and retained
generation to preserve legacy cursors, subject to expiry and current rights.
Older Serve versions do not support the new initial request arguments.

## Original bytes and notices

Source records can include `source_verification` with the proof `method`
recorded for that generation. `rsync_checksum_match` can also include its
negotiated `algorithm`. `dual_source_byte_match` records an exact comparison
of two independently captured originals. Historic records report their
recorded `dual_source`, `legacy_https_verified`, or `rsync_integrity`
method. Each record retains its original `source_url`.

`range` uses zero-based `start_byte` and exclusive `end_byte`. When text is returned, JSON decoding followed by UTF-8 encoding reproduces the original range, including CRLFs and form feeds. Use `format: "base64"` for exact byte slices that split a UTF-8 character. Originals with other encodings default to base64. An explicit text request for those originals returns `unsupported_source_encoding`.

Each `get` page contains up to 64 KiB of original bytes. The complete serialized JSON-RPC response has a 256 KiB limit, including both representations and all notices. A page can contain fewer bytes to fit. Continue until `next_cursor` is null. Compare the reassembled bytes with the returned full BLAKE3 digest.

Whole TXT can be returned in one response or through a sequential cursor
when the terms permit it. The continuation keeps the same original and
selection. Range and section reads require a grant for the requested bytes.
Where the selected operation cannot return the original, use the official
URL. [Source policy](source-policy.md)

## Serving in Docker Compose

For the production profile, see [Docker Compose deployment](deployment.md).

Start `rfc-mcp-docker-serve` with its default entry point. Configure its existing database TLS credentials for the SELECT-only role and mount the mirror read-only. Mount a dedicated secret file containing exactly 48 random bytes for cursor authentication. Use a shared stable key for restarts that should preserve outstanding cursors.

| Setting | Value |
| --- | --- |
| `RFC_MCP_BIND` | HTTP bind address. Default `127.0.0.1:8780`. For a separate TLS proxy container, bind on the private ingress interface. |
| `RFC_MCP_ADMIN_BIND` | Loopback bind for GET `/live`, `/ready`, and `/metrics`. Default `127.0.0.1:8781`. |
| `RFC_MCP_HOSTS` | Required comma-separated allowed Host authorities. A listed port must match. |
| `RFC_MCP_ORIGINS` | Comma-separated canonical allowed origins, such as `https://rfc.example`. Requests without Origin are accepted. |
| `RFC_MCP_TRUSTED_PROXIES` | Comma-separated trusted proxy IPs. Serve uses the list to check the socket peer and to recognize trusted hops in chain mode. Direct callers are limited by their socket peer. |
| `RFC_MCP_CLIENT_IP_HEADER` | Case-insensitive name of the client IP header. Default `X-Real-IP`. |
| `RFC_MCP_CLIENT_IP_HEADER_MODE` | `single` accepts one bare IP address. `chain` accepts comma-separated bare IP addresses in client-to-Serve order. Default `single`. |
| `RFC_SERVE_CONFIG_FILE` | Optional path to a UTF-8 TOML file with top-level `client_ip_header` and `client_ip_header_mode` keys and a `[database.pool]` table. Environment settings take precedence per key. Explicit values in each source must be valid. |
| `RFC_MCP_CURSOR_KEY_FILE` | Cursor key mount path. Default `/run/secrets/rfc_cursor_key`. |

Terminate HTTPS at the ingress proxy and preserve the validated Host and MCP headers. Keep the database and admin listener on private routes. The server bounds request bodies to 64 KiB, reads headers within five seconds, and allows 15 seconds for a request after its headers arrive. Initial admission limits are 16 simultaneous requests and five requests per second per source with a burst of ten. Shared network egress shares a bucket. Liveness indicates the process is running. Readiness returns HTTP 200 only when an active generation is readable and the ripgrep sandbox is available. The loopback metrics report `rfc_mcp_rg_available`.

For a trusted socket peer, Serve requires exactly one instance of the
selected header. In chain mode it scans from the right, skips trusted
proxy addresses, and limits requests by the first untrusted address. It
returns HTTP 400 for missing or repeated fields, malformed values, or a
chain containing only trusted addresses. Both modes accept IPv4 and IPv6
and normalize IPv4-mapped IPv6 addresses. [Configure the ingress proxy](deployment.md#proxy-and-network-boundaries)

Propagate downstream disconnects from the proxy. Serve leases one PostgreSQL
session for an operation and returns it to the pool after a confirmed
transaction completion. Cancellation or uncertain completion closes that
session. PostgreSQL checks the socket every 100 ms during queries so it can
release a blocked read promptly. Waiting for pool capacity can return
`resource_limit_exceeded`. Elapsed operation deadlines return
`deadline_exceeded`, and a database connection or verification failure can
return `search_unavailable`. Readiness and authenticated publication
notifications each have reserved capacity. [PostgreSQL TCP settings](https://www.postgresql.org/docs/19/runtime-config-connection.html#GUC-CLIENT-CONNECTION-CHECK-INTERVAL)

Run the [private Phase 5 gate](../scripts/phase5/integration.py) after preparing the images with the Phase 0 Compose probe. It uses Python 3, the Python `jsonschema` package, and OpenSSL. The gate mounts disposable keys and test data from `/tmp`.

## Client compatibility

The [Phase 8 restore probe](../scripts/phase8/integration.py) exercised distinct clients against the restored service behind a disposable HTTPS proxy, with certificate verification and per-request MCP metadata enabled.

| Client | Discovery, listing, and direct calls to all five tools | Revision `2025-11-25` | GET stream and DELETE session |
| --- | --- | --- | --- |
| Python 3.14.4 `http.client` | HTTP 200 at `2026-07-28` | HTTP 400, unsupported | HTTP 405, unsupported |
| curl 8.18.0 over HTTP/1.1 | HTTP 200 at `2026-07-28` | HTTP 400, unsupported | HTTP 405, unsupported |

Other clients need to support the pinned request metadata and headers, including direct calls without initialization. Legacy initialization, stdio, and standalone HTTP+SSE are unsupported. Hosted clients require their own integration test. [Observed Phase 8 results](implementation-status.md#phase-8)

## Source attribution and notices

When a response includes an excerpt, its notice group supplies the
attribution and applicable original legal ranges. The `policy` object
retains its existing summary fields for clients. Use private policy
diagnostics for the precise grant and operation. A rights change expires
earlier cursors. [Source policy](source-policy.md)

## Internet-Draft research

Enable `[draft].expose` in the Serve TOML after publishing a readable,
reviewed format-8 Draft generation. The tool catalog exposes the six
Draft tools when approved metadata is available. The switch defaults to
false. RFC readiness and the RFC tool catalog continue through Draft
publication, outages, and disablement.

| Tool | Arguments and behavior |
| --- | --- |
| `draft_list` | Page known approved revisions. Optional filters include `series`, `active_only`, `related_rfc`, and `revision_scope`. Use `related_rfc: 9000` to navigate from RFC 9000 to the associated Draft series. |
| `draft_history` | Require an exact `series` and page its known approved revisions, dates, lifecycle evidence and typed links. |
| `draft_search` | Require `query`, with the same scope filters as `draft_list`. Use `include_snippets` to request an authorized original-byte match with the applicable notices. |
| `draft_get` | Require an exact `id` such as `draft-example-04`. Retrieve verified original TXT using whole-file delivery, `range`, `section_id`, or a continuation. Supports `max_bytes` and `format`. |
| `draft_table` | Require an exact revision `id`. Page section byte ranges and approved original headings. An optional `max_depth` filters the table. |
| `draft_rg` | Require `pattern`. Use the same matching options as RFC `rg`, with exact Draft IDs in `ids` and the Draft scope filters. Results carry original match coordinates and an authorized excerpt when it fits. |

Discovery defaults to `revision_scope: "all"`. Use `"latest_known"` to
select the highest known revision before checking rights and availability.
A later unapproved or unstaged revision can therefore leave a series
absent from those results. `active_only` uses explicit revision evidence.
A Draft linked to a published RFC is still identified as a work in
progress. Named samples return partial coverage.

Send the same arguments with the returned `next_cursor`. Continuations
pin the generation, publication sequence, operation and rights epoch.
For `cursor_expired` or `generation_unavailable`, start again without
the cursor. Use the official source links to navigate from metadata-only
results or when a relationship target is outside the local sample.
[Draft search syntax](search.md#internet-draft-search) ·
[Metadata review](source-policy.md#draft-metadata-approval)

## Private serving mode

When enabled, the Private endpoint uses the same RFC and Draft tools over Streamable HTTP.
Serve selects the configured Private database projection and the read-only
Private mirror before handling requests. Native TLS accepts the configured
mTLS, static bearer, or OIDC credential. The service checks credentials and
the current safety epoch again before returning buffered corpus data.

Private cursors bind the endpoint's mode and generation. Exact operational
approvals allow the configured Private reads, subject to current safety
holds and confirmed removals. A Draft delivery with unresolved license
evidence reports that status in the existing `license` object.
