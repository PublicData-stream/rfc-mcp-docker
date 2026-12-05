# RFC MCP Docker

A read-only RFC research MCP service under development. Sync builds and publishes indexed snapshots of original RFC Editor TXT and metadata with recorded source evidence. Feed and publication hints use private authenticated HTTP. Operators can roll back retained generations, and readers hold a generation guard while accessing corpus data. The MCP endpoint exposes generation-scoped list, search, retrieval, section, and sandboxed ripgrep tools.

Reviewed Internet-Draft revisions can be exposed through six opt-in tools on the same endpoint. They support original-byte research, revision history, and typed links to RFCs. Sync can backfill the archive privately before an operator publishes a sealed generation. [Internet-Draft research](docs/mcp.md#internet-draft-research) · [Private archive backfill](docs/ingestion.md#private-archive-backfill)

Sync acquires original TXT and RFCXML over HTTPS and requires an rsync checksum audit or a fresh dual-source byte match for each required TXT before publication. The standard Compose deployment uses the same engine for automatic and manual reconciliation. [Source evidence and operator commands](docs/ingestion.md)

Use the Sync CLI's `status`, `watch`, and `diagnose` commands to inspect reconciliation, retry deadlines, and publication delivery. [Monitoring commands](docs/ingestion.md#monitor-sync)

Compose startup provisions the database and applies supported upgrades after verifying a fresh backup of populated data. [Initialize or upgrade](docs/deployment.md#initialize-or-upgrade)

See [Docker Compose deployment](docs/deployment.md), the [MCP API](docs/mcp.md), [implementation status](docs/implementation-status.md), [candidate ingestion](docs/ingestion.md), [control plane and key rotation](docs/control.md), [publication and recovery](docs/publication.md), [storage and database provisioning](docs/storage.md), and [contributing](CONTRIBUTING.md).

See [Phase 8 release readiness](docs/release-readiness.md) for qualification commands, the acceptance matrix, and public-release gates.

See the [HTTPS-first decision](docs/decisions/0010-https-first-rfc-synchronization.md#cold-start-timing) for the cold-start timing contract and the upstream pacing constraint.

The sandboxed `rg` tool searches verified RFC TXT across the corpus. It
returns official filenames, line numbers, and byte offsets. Where the
license permits, it attaches the exact original match bytes and applicable
notices. [MCP API](docs/mcp.md) · [Source policy](docs/source-policy.md)

Filter RFCs by current catalog status with `search`, for example
`status::"PROPOSED STANDARD" AND in::title:'TLS'`.
[Current RFC status](docs/search.md#current-rfc-status)

Retrieve indexed numbered RFC sections directly with `get`, for example
`{"id":10024,"section_number":"4.1"}` when the section is available and
permitted. [Direct numbered sections](docs/mcp.md#direct-numbered-sections)
