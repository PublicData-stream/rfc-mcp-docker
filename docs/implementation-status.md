# Implementation status

## Phase 0

**Verified locally on rootless Linux amd64 on 2026-11-22.** The application entrypoints provide Phase 0 probes and version reporting. Storage, ingestion, publication, the public tool catalog, and internal HMAC are later phases.

### Environment and pins

Validation host was Linux amd64, kernel `7.0.0-44-generic`, rootless Docker Engine `29.10.0`, Docker Compose `v5.8.0`. Docker reported its built-in seccomp profile. Rust `1.99.1` reported compiler commit `58cf8f9c3`. Cargo output was under `/tmp/rust/target`. Runtime test mounts, keys, and captures used private directories under `/tmp`.

| Input | Index or package pin | Linux amd64 manifest | Linux arm64 manifest |
|---|---|---|---|
| Rust builder `1.99.1-alpine3.24` | `sha256:44819b27be4c97b0e4d7203bd2e02c4820f97700211b6a37fb4c246a2de59383` | `sha256:2c83bf1a38975801abfd05e92387242ab4d5f96fe05131e2a279f3009ad16393` | `sha256:0a555e8b51945db91fd7b8411b4272bb5b8bfa04261d31eaeb2ada564bc02632` |
| Alpine runtime `3.24` | `sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf` | `sha256:0f49f331d9212aff11b932863be4eb01cdf962969aa86dab7d1ee21ac6f5f52b` | `sha256:1829893486be257df5049ab3b7fc95afbd0fc09d89803cbc580bda1ba5386b29` |
| PostgreSQL `19.0-alpine3.24` | `sha256:8b0ff4cdf221f0c53d7fcda681d3b461be725c492cd881c5ec9c0ad25023f188` | `sha256:8e81a484097154610d0b72f2fd1b70e1f8c31fd6b743b6d0da8b2a8c1ab2ea1d` | `sha256:8de50f3aa8f3da32960999886322bb746614951eed44304ea838b63430bb808a` |
| `rmcp` | `3.11.0`, archive SHA-256 `391f153431ab68664d946513ea0cb3edbca78eaf99c5a983036cacab6220d85b` | | |
| ripgrep musl archives | `15.2.0` (`e89fff89ac`) | SHA-256 `33e15bcf1624b25cdd2a55813a47a2f95dbe126268203e76aa6a585d1e7b149c` | SHA-256 `800b1e7206afe799dfb5a6901f23147cfaabe0e52210538100f61e86e1740915` |
| Alpine rsync | `3.5.2-r1` from v3.24/main | | |

[Official Rust image](https://hub.docker.com/_/rust) · [Alpine image](https://hub.docker.com/_/alpine) · [PostgreSQL Alpine image source](https://github.com/docker-library/postgres/blob/master/19/alpine3.24/Dockerfile) · [rmcp 3.11.0](https://docs.rs/rmcp/3.11.0/rmcp/) · [ripgrep releases](https://github.com/BurntSushi/ripgrep/releases/tag/15.2.0)

### Commands and observations

- `cargo fetch --locked`, `scripts/phase0/check-rust.sh`, and `actionlint .github/workflows/ci.yml` passed locally. The Cargo script runs formatting, build, Clippy, five core and fixture tests, loopback wire assertions, doc tests, and rustdoc. The tests use local fixtures after dependency prefetch.
- The original `rmcp` integration was tested on loopback and in the unmodified Alpine serve build (`sha256:fd7e017e1b465d38e1c64be4b662f29f9316ffbd1ddbca91cfdd4e1e7da4cdab`) using the wire suite in its direct-baseline mode. Discover, list, and direct calls already worked. Legacy `initialize` returned a JSON-RPC rejection with HTTP 200, and `notifications/initialized` returned 202. The rejection middleware sets the correct HTTP boundary for these requests. The spec makes `clientInfo` optional. The suite asserts that omitting it succeeds and that omitting required version/capabilities yields HTTP 400 and JSON-RPC `-32602`. [MCP metadata rules](https://modelcontextprotocol.io/specification/2026-07-28/basic#general-fields) · [HTTP rules](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http)
- The Rust dependency graph from `cargo tree --workspace --frozen -e features` selected Rustls `0.23.46` with ring `0.17.14` and `rustls-native-certs` `0.8.5` for the HTTPS probes. The app graph had neither `native-tls` nor `openssl-sys`. The PostgreSQL Alpine image is built with OpenSSL and ICU and includes full ICU data. [PostgreSQL Alpine image source](https://github.com/docker-library/postgres/blob/master/19/alpine3.24/Dockerfile)
- `python3 scripts/phase0/upstream.py --output /tmp/rfc-mcp-phase0-upstream-capture` passed on 2026-11-22 UTC. All seven requests returned HTTP 200 with zero redirects. The status, effective URLs, byte counts, media types and SHA-256 values are in the capture report. [RFC Editor source inventory](https://www.rfc-editor.org/series/rfc-download/)

### Upstream observations

| Capture | Bytes | Content-Type | Parser requirements seen in the sample |
|---|---:|---|---|
| Atom | 12,967 | `application/atom+xml;charset=utf-8` | Namespaced `feed`; 15 complete entries |
| RSS | 13,598 | `application/xml;charset=utf-8` | `rss` root with one channel and 15 items |
| Catalog prefix | 196,608 | `application/xml;charset=utf-8` | Namespaced `rfc-index` and 261 complete `rfc-entry` nodes; `updates` and `obsoletes` are nested lists |
| Catalog XSD | 17,241 | `application/octet-stream` | XML Schema content; use root and namespace checks as well as media type |
| RFC 2119 TXT | 4,723 | `text/plain;charset=utf-8` | Original UTF-8 bytes with three form feeds |
| RFC 8174 TXT | 6,071 | `text/plain;charset=utf-8` | Original UTF-8 bytes with four form feeds |
| RFC 9110 XML | 1,223,686 | `application/xml;charset=utf-8` | `rfc` root with nested reference groups and 84 complete reference elements |

The catalog server ignored the Range header, so the probe enforced its byte cap locally and counted complete elements within the prefix. The catalog root namespace matched the XSD target namespace. The incomplete transfer supports format observations only. Both real TXT files are preserved with [capture hashes and fixture review](../fixtures/rfc/provenance.json). Feed and XML content remain data. Collection URLs come from fixed approved endpoints.

### Runtime and release scope

`python3 scripts/phase0/integration.py --project rfc-phase0-check` built and passed the rootless Compose gate. The final rerun with `--skip-build` passed on the same image IDs and added explicit GIN index use and both lock-release paths.

| Runtime target | Tested image ID |
|---|---|
| `serve` | `sha256:b894790c834375a14726caad44fccd2320d4fdd00aa964857f8a9b60233bc6d8` |
| `sync` | `sha256:2cb193c99e7657d5510a708ff1cf705c12e353199f3ae75873fca2c0a401b1a1` |
| `feed` | `sha256:0e73f5e0713e6d21a6a7279e002a437c58d264c4ab4844f0f9f3521a06a26d8e` |
| PostgreSQL | `sha256:8b0ff4cdf221f0c53d7fcda681d3b461be725c492cd881c5ec9c0ad25023f188` |
| Disposable upstream and wire client | `sha256:44ce256ef2cf98cfde805d6d9493558435aac224a21f26b78c07be9187531700` |

- Container startup and effective isolation passed. The non-root services had zero effective capabilities, read-only roots, `no-new-privileges`, and enforced seccomp. Serve's mirror was read-only. Sync wrote the byte-identical rsync fixture. Serve and sync reached PostgreSQL through their respective private networks, while feed had neither database reachability nor corpus mount or credentials. No host ports were published.
- The strict MCP suite passed against the serve image without a session or initialization. Supported modern requests, missing and mismatched headers, unsupported versions, optional and required metadata, encoded names, legacy methods, and Origin were checked at the HTTP wire.
- PostgreSQL 19.0 reported `x86_64-pc-linux-musl` and data directory `/var/lib/postgresql/19/docker`. UTF-8, ICU provider `i`, locale `und`, and collation version `153.136` matched after restart. Accented ordering, distinct Unicode byte sequences, Unicode `simple` token matching, and a query using a `pg_trgm` GIN index passed. Bootstrap reported that the libc `locale` utility was absent. The SQL and restart checks confirmed the configured ICU behavior. Verified TLS and SCRAM worked. The reader SELECT and shared lock succeeded, the exclusive lock conflicted until commit or rollback, and explicitly read-write DML, schema creation and temporary table attempts returned insufficient privilege. The restricted writer executed fixture DML inside a rollback.
- The ripgrep worker matched the approved fixture under Landlock ABI 8 and the worker seccomp allowlist. The mounted secret, unselected file, process status, scratch writes and new sockets were denied after positive controls. Both inherited socket descriptors were closed. A first attempt denied a musl startup `poll` call. A trace performed under the same Docker restrictions identified it, and the repeat passed with bounded polling support and the socket syscalls still denied.
- `file` and `readelf` on binaries copied from the tested images reported static PIE for the three Rust applications and ripgrep, with no dynamic `NEEDED` entries. `apk --no-network list --installed` and `ldd` confirmed the rsync musl loader and libraries, Alpine musl `1.2.6-r3`, the trust bundle `20261020-r0`, and PostgreSQL ICU libs/data `78.1-r0` and OpenSSL `3.5.9-r1`. Rustls accepted the trusted fixture certificate and rejected the wrong CA and hostname in sync and feed. PostgreSQL loaded `pg_trgm` in the server process and executed the indexed query.

Arm64 evidence covers registry manifests. Hosted CI, public deployment, and subsequent phase gates are outside this local verification.

## Phase 1

**Verified locally on rootless Linux amd64 on 2026-11-22.** Linux kernel `7.0.0-44-generic`, Docker Engine `29.10.0`, Compose `v5.8.0`, Rust `1.99.1`, and ext4-backed named volumes under `/tmp`. PostgreSQL used the same pinned 19.0 Alpine image as Phase 0. The locked client uses `tokio-postgres 0.7.18`, `tokio-postgres-rustls 0.14.0`, and Rustls `0.23.46`. [Storage format and provisioning](storage.md)

| Tested target | Image ID |
|---|---|
| serve | `sha256:ce23a015d4ce73d2170fc84d2e9d22b6b2ae1fb6e4163b369c1b46c3842f293d` |
| sync | `sha256:679ea43f0ef593fcca25ebde4da234c8ded176af29d98313ccf89d3e5a2b2523` |
| feed | `sha256:574aee203ed9cd799d82cbcc15627a4c180d895708341443ef746a6a1dd19535` |
| PostgreSQL 19.0 | `sha256:8b0ff4cdf221f0c53d7fcda681d3b461be725c492cd881c5ec9c0ad25023f188` |
| Phase 0 fixture client | `sha256:4bdd4cd9311846e22c7028c759552fc948fb226d7bffea3658afb450b9a3f83c` |
| Phase 1 fixture driver | `sha256:c04f57ba82ca91d87215e8fb14db804ac6b7666103a82e6be75912104d50d4d0` |

### Commands and observations

- `cargo fetch --locked`, `scripts/phase0/check-rust.sh`, `cargo clippy --workspace --all-targets --all-features --frozen -- -D warnings`, `cargo test --workspace --all-features --frozen`, and `actionlint .github/workflows/ci.yml` passed. Cargo output was under `/tmp/rust/target`. Storage unit tests covered exact bytes and bounds, digest changes, unsafe paths, quarantined collisions, deterministic manifest bytes, and process termination before and after file sync, after rename, and after directory sync before registration.
- `cargo tree --workspace --frozen -e features` confirmed the app dependency graph uses Rustls and omits `native-tls` and `openssl-sys`. `file` and `readelf -d` on all three rebuilt Alpine application binaries showed static PIE with zero dynamic `NEEDED` entries.
- `python3 scripts/phase0/integration.py --project rfc-phase1-regression` passed on the recorded images. Results covered the strict MCP wire suite, rootless isolation, exact rsync transfer, TLS failures, PostgreSQL restart and ICU/GIN behavior, and the ripgrep worker's Landlock and seccomp boundaries.
- `python3 scripts/phase1/integration.py --image-prefix rfc-phase1-regression` passed. In the source project, four concurrent installs converged on one file. Path traversal, symlink, and FIFO candidates were rejected. Reinstalling against a same-size corrupt entry preserved it and quarantined the incoming bytes. The serve mount denied writes and private staging access. Feed had neither database reachability nor storage or credential mounts. The first integration attempt stopped at a mount override that kept the original Compose service mount. The final harness uses a separate Compose override file and verified rejection of both inverted mount modes.
- PostgreSQL applied and reran schema version 1. Under explicit read-write transactions the serve role was denied corpus DML, DDL, `TRUNCATE`, temporary tables, role changes, sequence use, unsafe functions, and `COPY TO PROGRAM`. Sync built two ready generations, reused their document versions, and was denied frozen mutations and active-pointer updates. Both generations had manifest digest `b99769e6663431cd18814166422fcd2b4fb27e51a6d235a83d502e217918aeca`. Tests verified TLS and SCRAM, migration-owner default function grants, actual FTS matching, original-byte range constraints, and lock release on commit and rollback. Startup checks rejected wrong role credentials, bad TLS identities, and excess grants.
- After container recreation the reader reverified both generations on the source volumes. The harness restored the quiescent database dump and three reachable blobs to a fresh Compose project, then rechecked each digest, stored range, manifest, and runtime role boundary. The TXT inputs were the two checked-in RFC originals. Catalog data, index ranges, and provenance observations were fixture data. The active generation remained unset at sequence zero.

The Phase 1 gate covers the local rootless amd64 fixture profile and process interruption. Qualification on other hosts, physical power-loss behavior, live ingestion, publication recovery, and release restore of a serving corpus remain separate from this evidence.

### Schema 12 fixture regression

The amd64 Phase 1 CI job at `aefb82a` stopped at the ready transition
because the storage fixture supplied format-3 inputs after migrating to
schema 12. The fixture now records a synthetic policy bundle and two
`metadata_only` receipts before sealing its private sample generations.
[CI failure](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/45773566467/job/139757044871)

On 2026-11-26, the offline Rust gate and the frozen all-feature Clippy
and test commands passed with Rust 1.100.0. Fresh Linux amd64 images
built and loaded through `scripts/ci/docker-e2e.py` with Docker 29.10.1
and Compose v5.8.0. Phases 0, 1, and 8 passed through the same runner.
Phase 1 applied the migrations twice, sealed distinct ready generations
with equal format-4 manifest digests, and verified both policy receipts
after PostgreSQL recreation and after restoring the database and all
three blobs into a fresh project. The active generation stayed unset at
sequence zero. Phase 8 verified 16 restored blobs, 773 indexed ranges
and line starts, and three manifests. It preserved publication sequence
2 and rights epoch 1.

## Phase 2

**Verified locally on rootless Linux amd64 on 2026-11-22.** Runtime code at 60a9c38 passed the fixture gate and the bounded live-upstream smoke on Linux 7.0.0-44-generic, Docker Engine 29.10.0, Docker Compose v5.8.0, Rust 1.99.1, and the Phase 0 PostgreSQL 19.0 image pin. The lockfile selects roxmltree 0.21.2 and Rustls 0.23.46. Cargo artifacts used /tmp/rust/target. The disposable projects kept fixture inputs, test credentials, and volume backing directories under /tmp. [Ingestion commands and storage contracts](ingestion.md)

| Tested image | Local image ID |
|---|---|
| Serve | sha256:8b061fef07cd16d6ab0a45a450178a23dad49b32ff7bf34f3abc00192aefdeb1 |
| Sync | sha256:b06d93e9dcef71de27751efb22cf4623c6a8bad26ea36b2689f79b5ec54b99cc |
| Feed | sha256:cd4e0a852980c97c1fd2e8464496496b836be90170539987d9cb45cea8f58e84 |
| Phase 2 fixture driver | sha256:7aa1a2ab20f726ff4818a65a6ecc2013fc88fd99a22f72b845df4131400feec2 |

- cargo fetch --locked, scripts/phase0/check-rust.sh, workspace Clippy and tests with --all-features --frozen, and actionlint passed. The frozen feature graph confirmed Rustls and roxmltree and omitted native-tls and openssl-sys. Format-1 and format-2 manifest tests verified deterministic encoding for identical inputs.
- python3 scripts/phase0/integration.py --project rfc-phase2-regression passed against rebuilt images. It covered the strict MCP wire behavior, exact rsync transfer, TLS rejection cases, the pinned PostgreSQL checks, and effective Landlock and seccomp restrictions.
- python3 scripts/phase1/integration.py --image-prefix rfc-phase2-regression passed. Both format-1 fixture generations retained their original manifest digest after schema version 2, container recreation, and restore into a fresh Compose project.
- python3 scripts/phase2/integration.py passed. A full fixture candidate verified five TXT bodies, including invalid UTF-8 preserved in bytes mode, and recorded one catalog-only RFC. The reader reconstructed the candidate manifests and checked stored line, heading, section, notice, evidence, and chunk byte ranges. An exact literal spanned a chunk boundary, and PostgreSQL retained that token and terms on either side. A metadata-only refresh reused all five verified TXT observations and document versions. The gate also exercised the migration from schema version 1, a scoped sample, typed catalog and reference edges, and incomplete RFCXML fallback.
- The fixture gate rejected a vanished catalog entry, catalog drift, malformed catalog, redirects, encoded and oversized HTTPS bodies, an interrupted rsync stream, a missing or symlinked TXT, and a byte mismatch. The mismatch went to private quarantine. A competing run was rejected while sync held the advisory lock. The active generation remained unset at sequence zero with an empty outbox, and the fixture verified the serve and feed permission boundaries.
- python3 scripts/phase2/integration.py --live verified RFCs 2119, 8174, and 9110 from official rsync and HTTPS in a fresh Compose project. The catalog digest matched across both captures and the scoped candidate reached ready with manifest c6feca1a6071e62c97b19f4f7447195ba5dceed516c065e211f12ac522d4695d. The report recorded two unavailable RFCXML bodies, one RFC with incomplete reference coverage, and one RFC with incomplete section coverage. The active pointer stayed unset.

The live sample is the extent of upstream verification. Full live reconciliation, publication, and production-scale capacity remain later verification work.

### NUL-containing TXT regression

Verified on 2026-11-23 with Rust `1.99.1` and rootless Docker `29.10.0` with Compose `v5.8.0` on Linux amd64. `cargo fetch --locked`, `scripts/phase0/check-rust.sh`, and frozen workspace Clippy with all targets and features passed. The Phase 0, 1, and 2 offline Compose probes passed against the rebuilt `rfc-nul-regression` app images. Phase 0 exercised the MCP wire, PostgreSQL, and service isolation. Phase 1 verified original bytes, ranges, and manifests after restoring into a fresh PostgreSQL and mirror project.

The Phase 2 fixture reached `ready` with six verified TXT bodies and reported `contains_nul = 1` and `invalid_utf8 = 1` for two separate documents. The valid UTF-8 NUL fixture retained its exact bytes, BLAKE3 digest, LF offsets, and verified RFCXML reference. Its sealed document version had unavailable text indexes and no TXT-derived rows. The reader reconstructed both manifests and confirmed reuse of the same document version and TXT observation after a catalog metadata refresh. A mismatched rsync body containing NUL still failed and went to quarantine. The active pointer stayed unset and the outbox stayed empty. This run used synthetic NUL input in disposable Compose projects.


### Bounded reconciliation pipeline

The collector stages one rsync batch at a time and commits RFCs in ascending order. The Compose sync service has a 512 MiB scratch mount, a 2 GiB memory limit, and two CPUs. The document pipeline reserves 48 MiB of raw payload space across three slots. A shared gate enforces one second between HTTPS starts while allowing separately configured in-flight work. [Resource budgets and operator settings](ingestion.md#pipeline-and-recovery)

The serial baseline is signed commit `e2e5a41`. Measurements used the pinned Rust 1.99.1 Alpine binaries, PostgreSQL 19.0, Docker Engine 29.10.0, and Compose 5.8.0 on Linux amd64. The serial and candidate fixtures used fresh databases and mirrors, the same 512 MiB scratch and 2 GiB memory limits, deterministic delayed HTTPS and rsync, and fixed source observation timestamps for exact manifest comparison. The benchmark used the rootless engine. The offline Compose qualification used the rootful engine. Temporary evidence and image receipts are under `/tmp/rfc-pipeline.SI9kWP` on the qualification host.

The initial parallel probes exhausted the rootless Docker address pool. The rootful rerun used sequential Compose probes and loaded the pinned Rust image for the Phase 7 worker fixture. A cached fixture binary lacked the new metrics. Rebuilding the sync fixture variants from source resolved that mismatch. The Phase 3 waiting-reader assertion passed on rerun with a freshly rebuilt fixture. Two early large one-request trials failed on HTTPS after 56 and 59 commits during runs with slow blob installs. The candidate then moved blob fsync to a single supervised blocking task. The collector continues to fail closed on a required transfer error.

#### Paced fixture benchmark

Each row uses three successful cold runs. CPU is median process and child CPU time. Memory is the highest sync cgroup peak. Stage payload is the largest set of rsync TXT files before they were drained.

| RFCs | Collector | Median wall (s) | Median CPU (s) | Peak memory (MiB) | Peak stage payload (MiB) | HTTPS starts per run |
|---:|---|---:|---:|---:|---:|---:|
| 6 | Serial | 27.334 | 0.067 | 5.28 | 0.026 | 14 |
| 6 | Pipeline, one in flight | 21.970 | 0.072 | 5.15 | 0.026 | 14 |
| 6 | Pipeline, two in flight | 25.661 | 0.075 | 5.18 | 0.026 | 14 |
| 96 | Serial | 294.322 | 0.476 | 10.64 | 1.075 | 194 |
| 96 | Pipeline, one in flight | 249.178 | 0.518 | 8.64 | 1.075 | 194 |
| 96 | Pipeline, two in flight | 218.306 | 0.518 | 8.06 | 1.075 | 194 |

For 96 RFCs, two in flight reduced median wall time by 25.83% versus serial and 12.39% versus one in flight. This met the 10% gate and set the default to two. The shortest observed interval across the paced runs was 1,000,223 µs. The 194 starts imposed a 193-second floor between first and last dispatch. All paced repetitions agreed on manifest digests and accepted bytes for their corpus size. The 96-RFC manifest was `8fd33b84ce545b3d2827c8c6a4195ee883aa028967aa62185f9e19f6249411bb`. The manifest includes canonical TXT, document/index, membership/provenance, relation/evidence, and coverage identities.

In the serial 96-RFC runs, aggregate blob installation took a median 62.4 seconds, database work 18.0 seconds, rsync 0.94 seconds, and parsing 0.017 seconds. Wall time varied with host filesystem and database latency. With six RFCs, one in flight gave the lowest median. The separate unpaced six-RFC diagnostic measured 30.4 seconds for serial and 10.1 seconds for the pipeline at two in flight, one run each. All timing results are from private fixtures.

#### Offline verification

`cargo fetch --locked`, `scripts/phase0/check-rust.sh`, frozen all-feature Clippy and tests, and the effective Compose configuration check passed. The rebuilt default-two images passed offline Compose Phases 0, 1, 2, 3, 6, and 7. Those checks covered the pinned public MCP wire protocol and service roles, storage restore, ingestion and cancellation, publication and recovery, daemon scheduling and control, and the effective 512 MiB production sync mount. The fixture suite ran in disposable Compose projects.

The Phase 2 default check observed two in-flight HTTPS requests and two out-of-order completions. The 33-RFC stress run transferred 32 maximum-size TXT files followed by a second batch. It observed one staging directory at a time, 134,217,728 bytes of staged TXT, 134,221,824 bytes of scratch use on the 144 MiB fixture mount, 150,810,624 bytes of peak cgroup memory, and two active parsers at the configured limit. The fixture also exercised a full scratch mount, parse budget exhaustion, SIGTERM during rsync, an injected membership transaction failure, and successful recovery and retry. NUL and invalid UTF-8 originals, byte offsets, and provenance were checked in the regular Phase 2 run.

| Rebuilt image | Local image ID |
|---|---|
| Sync | `sha256:27c22b6ed9bcc60650fd663af830bc9fb3c2a6dbe4ec07009e5e21ff485f6e2e` |
| Ingestion fixture | `sha256:3b1b03642708d3d40893b875ca7e9772e23c0b43b382a38f943d6bcd36132c56` |
| Publication fixture | `sha256:f44d9a37033870425c6c01aa6d9f896a039b1cac2b496f0347ca3ff848bc3a0a` |
| Daemon fixture | `sha256:da2296e295dbb281db047139d1dfd8281ec4becd274647b4db0454f55e03a8f2` |


## Phase 3

**Verified locally on rootless Linux amd64 on 2026-11-22.** The runtime changes are in `bde10fc` and `8204309`. Tests used kernel `7.0.0-44-generic`, Docker Engine `29.10.0`, Compose `v5.8.0`, Rust `1.99.1`, and the PostgreSQL 19.0 Alpine image pinned in Phase 0. Cargo output used `/tmp/rust/target`. The Compose projects kept test data, credentials, and volume backing directories under `/tmp`. [Operator commands, lock ordering, and backup procedure](publication.md)

| Tested image | Local image ID |
|---|---|
| Serve | `sha256:6c20eeb96ea212479f8b44a9ac54bcac8667129efe9a4ffcf64441e8a1053988` |
| Sync | `sha256:29034f624ddd9771b1b2eac90a0031c6c48bb944dc767248ae3831e761c2862d` |
| Feed | `sha256:528f7cff4a3a66184d0862feb1a391c33dba8fb9747229882a6ab7c320ba1c77` |
| PostgreSQL | `sha256:8b0ff4cdf221f0c53d7fcda681d3b461be725c492cd881c5ec9c0ad25023f188` |
| Phase 3 fixture | `sha256:39de3e7a73acac9b939730468f262c7972abefc19f4ed79aa247aef3f9a38e72` |

### Commands

```sh
export CARGO_TARGET_DIR=/tmp/rust/target
cargo fetch --locked
scripts/phase0/check-rust.sh
cargo clippy --workspace --all-targets --all-features --frozen -- -D warnings
cargo test --workspace --all-features --frozen
actionlint .github/workflows/ci.yml
python3 scripts/phase0/integration.py --project rfc-phase3-final
python3 scripts/phase1/integration.py --image-prefix rfc-phase3-final
python3 scripts/phase2/integration.py --image-prefix rfc-phase3-final
python3 scripts/phase3/integration.py --image-prefix rfc-phase3-final
```

### Observations

- The locked Rust checks, full-feature Clippy and tests, and `actionlint .github/workflows/ci.yml` passed locally. The Phase 0 Compose probe passed strict MCP wire behavior, PostgreSQL 19 locks and privileges, TLS, exact fixture rsync, and the effective Landlock and seccomp controls. The Phase 1 and Phase 2 regressions passed storage and restore compatibility, original-byte ingestion and indexing, and the service permission boundaries. Phase 2's first run during parallel fixture image exports timed out in Compose setup. The rerun after image export passed, and the two leftover test volumes were removed.
- The Phase 3 Compose suite upgraded a schema 2 database to schema 3 and preserved the existing ready row byte for byte. On an initially empty pointer, an interrupted promotion and an injected outbox insert failure left the pointer at sequence zero. Process exit after commit made the new generation readable with a pending event. The suite rejected a scoped sample, a stale expected sequence, and a corrupted canonical file. Seven publication events included two successful rollbacks. Concurrent readers observed consistent metadata, manifests, and original bytes through a pointer change.
- The suite terminated sync around candidate insertion, file and directory sync, and readiness. Recovery cleared incomplete candidates and staging while the active generation remained readable. It terminated a PostgreSQL backend during an accepted read and proved the shared mirror fence still blocked removal. A reader waiting behind exclusive retirement observed the tombstone before accessing bytes. A held mirror coordinator blocked concurrent reconciliation even after the collector lost its PostgreSQL backend. Cancelling a fixture worker reaped it. The active and retained generations continued sharing unchanged blobs on the same inode.
- The suite interrupted retirement before and after its database commit and interrupted deletion before unlink, after unlink, and after directory sync. Recovery drained the queue; a queued digest could not be registered before cleanup. Count and age protections and explicit ready-candidate discard passed. A fresh Compose project restored the quiescent PostgreSQL dump, registered blob inventory, and readable generation locks, then reproduced the active and retained guarded reads and the outbox count.

The evidence covers synthetic fixtures, process interruption, and PostgreSQL connection loss on the local profile. Full live corpus publication, physical power loss, hosted CI, public deployment, and authenticated notification delivery remain separate verification work.

### Interrupted discard CI regression

The amd64 Phase 3 job at `a047e369` failed at the interrupted-discard
assertion after recovery started holding the live-backup fence on a second
`rfc_sync` connection. The rootful Docker baseline reproduced the assertion.
The probe now terminates the backend holding the candidate's exclusive
generation lock and checks that the separate backup fence survives the
termination. [Failed Phase 3 job](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/46167171101/job/141053019853)

On 2026-11-28, `scripts/ci/docker-e2e.py` built a native amd64 bundle on
rootful Docker and verified it on both engines using Docker `29.10.1` and
Compose `v5.8.1`. Phase 0 passed on rootful Docker. Full Phase 3 passed on
both engines. Competing reconciliation was denied after the retirement backend
exited, the interrupted candidate remained ready, and a fresh discard
retired it. Unlink recovery, restore, and checkpoint recovery also passed.
The offline Rust gate and Markdown link check passed.

### Schema 17 CI regression

The amd64 Phase 3 probe at `ab3ec3c` applied schema 17 and then failed
because its migration-history assertion stopped at schema 16. The exact CI
image bundle reproduced the failure on rootful Docker. The affected Compose
probes now use the service image's `--storage-schema-version` output to check
the complete ordered database history. Phase 10 verifies the mixed-corpus
backup directory and receipt against the same image target.
[Failed Phase 3 job](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/46837896244/job/143318363480)

On 2026-12-02, the exact amd64 CI archive and its image IDs were verified
on Docker `29.10.1` with Compose `v5.8.1` on both engines. Full Phase 3
passed on rootful and rootless Docker. Phase 0 and Phases 4, 5, 7, 8, 10,
11, and 12 passed on rootful Docker. A synthetic schema 18 history passed
the shared check, which rejected truncated, gapped, and extended histories.
The offline Rust and MCP gate, Markdown link check, and `git diff --check`
passed.

## Phase 4

The search gate passed locally on 2026-11-22 with rootless Docker Engine 29.10.0, Compose v5.8.0, Linux 7.0.0-44-generic amd64, Rust 1.99.1, and the Phase 0 PostgreSQL 19.0 Alpine image. Cargo used `/tmp/rust/target`. Test inputs, bind mounts, credentials, and cursor keys were under `/tmp`. The search library is available for Phase 5 MCP integration. [DSL reference](search.md)

| Tested image | Local image ID |
|---|---|
| Serve | `sha256:db235950e7b8773aad8167ea7b05474186fefcbdb2d9e2e0b5cd3619fb46b9fe` |
| Sync | `sha256:f0c9a1f43175654cdf0519802accb7f83195e12ebe2eaaa54b6b3ca4c057c1a7` |
| Feed | `sha256:659f503ee155a7596d7db3247845575aebd074947cee2632e5e1b60be95fd695` |
| PostgreSQL | `sha256:8b0ff4cdf221f0c53d7fcda681d3b461be725c492cd881c5ec9c0ad25023f188` |
| Phase 4 fixture | `sha256:f0ac5a90b5632c59669094b18e4fc6a473e581cf7ccd538f6a503c9155212ff4` |

### Commands

```sh
export CARGO_TARGET_DIR=/tmp/rust/target TMPDIR=/tmp
cargo fetch --locked
scripts/phase0/check-rust.sh
cargo clippy --workspace --all-targets --all-features --frozen -- -D warnings
cargo test --workspace --all-features --frozen
actionlint .github/workflows/ci.yml
python3 scripts/phase0/integration.py --project rfc-phase4-final
python3 -B scripts/phase1/integration.py --image-prefix rfc-phase4-final
python3 -B scripts/phase2/integration.py --image-prefix rfc-phase4-final
python3 -B scripts/phase3/integration.py --image-prefix rfc-phase4-final
python3 -B scripts/phase4/integration.py --image-prefix rfc-phase4-final
```

### Observations

- The locked workspace checks, all-feature Clippy and tests, and `actionlint` passed. Phase 0 verified the strict Streamable HTTP wire behavior, PostgreSQL TLS and ICU, and the effective Landlock and seccomp controls on the rebuilt images. Phases 1 and 2 verified least-privilege storage, restored manifests, original-byte ingestion and indexing, and the existing failure fences. Phase 3 verified publication, reader locking, recovery, and restore of the active and retained snapshots.
- The Phase 4 fixture upgraded schema 3 to 4, reran the migrations, preserved a legacy manifest row, and ran queries as the SELECT-only serve role. The suite compared 124 known and generated ASTs with an independent three-valued evaluator. It checked every relationship direction, duplicate evidence, catalog gaps, document-wide token AND, exact literals crossing chunks, invalid UTF-8, and corrupt originals.
- On the pinned PostgreSQL image, the position cap probe stored a terminal position of 16,383 and 255 positions for the repeated lexeme. The 2,048-byte test lexeme was ignored. Search uses document-wide lexeme membership for body token matching.
- The fixture checked authenticated cursor binding, tampering, expiry, complete pagination across publication and rollback, and refusal after retirement. A deliberate relation lock returned `deadline_exceeded`, and the reader connection closed. Exact and token excerpts and their complete notice bundle matched original byte ranges for the synthetically approved document. Policy-blocked results stayed metadata-only.
- Early runs exposed a JSON borrowing error for escaped literals and a blocking stdin loop that delayed fixture connection cleanup. Owned request strings and asynchronous fixture input resolved both. The first benchmark also exposed broad observation and coverage scans. The final SQL uses correlated lookups and the benchmark asserts the expected index use.

### Query plans and timings

The fixture published a seeded 10,000-document generation. Each timing is from a warm local request under the serve role, including connection checks and generation locking. The table shows six measured requests per case after one warmup. Most synthetic documents share a 192 KiB original blob.

| Case | RFCs evaluated | Median (ms) | Maximum (ms) |
|---|---:|---:|---:|
| Title token query | 27 | 42.07 | 44.66 |
| Inbound obsolescence | 512 | 50.16 | 62.40 |
| Empty partial page at row budget | 512 | 49.82 | 54.23 |
| Exact query at original-byte budget | 188 | 122.37 | 135.38 |
| 64 exact literals at comparison budget | 60 | 76.20 | 87.95 |

The compiled 32-candidate `EXPLAIN (ANALYZE, BUFFERS)` samples used `generation_documents_pkey` for the generation and RFC window and `source_observations_pkey` for the original URL. Inbound obsolescence used an index-only scan on `relations_inbound_obsolescence` with generation and target conditions and zero heap fetches. Reference lookups used `relations_inverse`. Both relationship samples used the coverage uniqueness index to check the applicable family. The fixture prints the full plans.

The measurements describe a synthetic local corpus. Live corpus performance, concurrent production traffic, hosted CI, and public MCP search require their own verification.

## Phase 5

**Verified locally on 2026-11-22.** The Phase 5 serving endpoint uses `rmcp` 3.11.0, schema 5, and PostgreSQL 19.0. Verification ran on rootless Docker Engine 29.10.0, Compose 5.8.0, Linux 7.0.0-44-generic amd64, and Rust 1.99.1. Cargo artifacts were under `/tmp/rust/target`. Compose used private networks and disposable bind mounts, database passwords, cursor keys, and certificates under `/tmp`. [MCP API and serving configuration](mcp.md)

| Image | Local image ID |
|---|---|
| Serve | `sha256:afbe7deaab3ac29c69b28bf3a487635dbac2a1d30db2fb06f26f6b15f4358961` |
| Sync | `sha256:1a0ed8dc9cb969211b90bfbe31a6c9d48fec5af10c887ba856cf79deca6b435e` |
| Feed | `sha256:e9b00b21d47ee5ee9a964d8410cd98ac0aece2ad3786f1e0112b6b322cb6d8db` |
| PostgreSQL | `sha256:8b0ff4cdf221f0c53d7fcda681d3b461be725c492cd881c5ec9c0ad25023f188` |
| TLS proxy and upstream fixture | `sha256:0ab3ec8a69751f517b4408e04194e2b5304fc57f933607663c44c30efd916734` |
| Publication and review fixture | `sha256:25f3e57e9cac33f49353728fdcc93200e133d15715e320481d0c6c1bf2e1dca8` |

### Commands

```sh
export CARGO_TARGET_DIR=/tmp/rust/target TMPDIR=/tmp
cargo fetch --locked
scripts/phase0/check-rust.sh
cargo clippy --workspace --all-targets --all-features --frozen -- -D warnings
cargo test --workspace --all-features --frozen
actionlint .github/workflows/ci.yml
python3 -B scripts/phase0/integration.py --project rfc-phase5-complete
python3 -B scripts/phase5/integration.py --image-prefix rfc-phase5-complete
for phase in 1 2 3 4; do
    python3 -B "scripts/phase$phase/integration.py" --image-prefix rfc-phase5-complete
done
```

### Observations

- The locked Rust checks, all-feature Clippy and tests, and workflow lint passed. The Phase 0–4 Compose regressions passed on the final service images, including effective Landlock and seccomp checks, PostgreSQL TLS and role checks, original-source ingestion, guarded publication and restore, and the generation-pinned DSL suite.
- The private gate upgraded schema 4 to 5, reran the migration, and preserved the existing whole-only document version. A client using the pinned protocol exercised discovery, direct calls, all five schemas, and typed errors through a localhost-published TLS proxy. Readiness reported an empty corpus before publication. Raw requests checked version and header mismatches, malformed messages, Host and Origin rejection, and legacy transport behavior.
- The original-byte checks served RFC 2119 and RFC 8174 under their existing single-response approvals. The UTF-8 fixture reassembled to 93,023 bytes and its largest serialized JSON-RPC response was 221,679 bytes. The non-UTF-8 fixture reassembled to 44 bytes and preserved its original notice in base64. Both reassemblies matched their full BLAKE3 identities. Tests covered escaped control bytes, CRLF, UTF-8 boundaries, section coverage and duplicate headings, absent or oversized notice bundles, and exact search snippets and heading ranges.
- The gate exercised rate limits for trusted and untrusted peers and the 16-request admission limit. PostgreSQL denied writes under the serving role, serve could not write to the mirror, and sync and feed lacked the cursor key. Fresh reads saw the committed pointer without a notification, while continuations stayed pinned across promotion and rollback and failed after retirement.
- Early fixture runs exposed a disposable CA missing its key-usage extension, a NUL in the binary fixture, and an incorrect assumption about the original headings fixture's coverage. The private suite now uses a strict TLS chain, an ingestible non-UTF-8 fixture, and an explicit orphan-section fixture. The disconnect probe also found a blocked PostgreSQL backend still present at the end of the observation window. With connection-loss checks enabled for serve, the private gate observed the blocked session cleared within 78 ms of disconnect. A separate lock deadline returned `deadline_exceeded` and left zero reader sessions. [PostgreSQL TCP settings](https://www.postgresql.org/docs/19/runtime-config-connection.html#GUC-CLIENT-CONNECTION-CHECK-INTERVAL)

Official RFCs require digest-scoped review receipts before enabling whole-document pagination. The Phase 5 implementation returned `sandbox_unavailable` for `rg`. Hosted CI, a live corpus, and public deployment have separate acceptance gates.

## Phase 6

**Verified locally on 2026-11-23.** Runtime commits `988b50c` and `360f246` ran with Rust 1.99.1, Docker Engine 29.10.0 in rootless mode, Compose 5.8.0, Linux 7.0.0-44-generic amd64, and the pinned Phase 0 PostgreSQL 19.0 Alpine image. Cargo used `/tmp/rust/target`. Fixture inputs, restricted key mounts, logs, and volume backing directories used `/tmp`. The gate used disposable Compose projects and synthetic upstream feeds. Production Compose verification remains Phase 7 work. [Control-plane configuration and runbook](control.md)

### Commands

- `cargo fetch --locked`, `scripts/phase0/check-rust.sh`, `cargo clippy --workspace --all-targets --all-features --frozen -- -D warnings`, `cargo test --workspace --all-features --frozen`, and `actionlint .github/workflows/ci.yml` passed.
- `python3 scripts/phase0/integration.py --project rfc-phase6-final` passed on the final images. It exercised the pinned MCP wire protocol, exact rsync transfers, TLS and least-privilege PostgreSQL checks, service isolation, and the Landlock and seccomp denial probes.
- The Phase 1 through 5 integration scripts passed with `--image-prefix rfc-phase6-final`. The Phase 4 rerun used `--skip-fixture-build` with its already-built driver. The Phase 3 rerun observed the waiting reader from a preconnected PostgreSQL session and verified the post-lock tombstone check.
- `python3 scripts/phase6/integration.py --image-prefix rfc-phase6-final` passed. The local redacted test output is in `/tmp/rfc-phase6-logs/phase6-verified.log`.

### Observations

- **Feed independence and visibility (A18–A19).** With feed unavailable, startup and daily reconciliation published verified snapshots. An hourly catalog digest change queued a full run. Concurrent duplicate nonces produced one acceptance, and repeated logical events shared a durable job record. The queue held one running job and one pending rerun. Process termination before and after event acceptance and publication commit exercised the durable recovery paths. Reordered hints and a restarted serve process left the active generation visible through fresh MCP reads.
- **Authentication and isolation (A27–A30).** Independent request and response golden vectors matched. Checks covered original-body and whitespace mutations, method, path and header rejection, clock skew, expired previous keys, old epochs, and replay-cache exhaustion. A forged identity response prevented command delivery, and forged acknowledgments left the outbox pending. The same rows cleared after a genuine signed acknowledgment. Compose checked per-service key mounts, read-only mirror access, denied database mutations, and ingress isolation after recreation.
- **Polling and upgrade.** Schema 6 upgraded a schema 5 database, preserved the existing job row, and reapplied cleanly. Atom and RSS each returned 304 after the client supplied validators. Repeated and reordered entries and a format switch produced the same logical IDs. Malformed and oversized feeds produced no events. Successive requests after HTTP 429 honored the fixture's four-second retry interval.
- Early runs exposed a missing JSON lock-error report in the refactored manual command and fixture issues involving Compose subnet overlap, container startup timing, and transient queue contention. The final run kept the original CLI report, selected an unused private subnet, and retried test submissions with fresh nonces. The runtime database permissions and lock deadlines remained in effect.

## Phase 7

**Verified locally on rootless Linux amd64 on 2026-11-23.** Runtime changes are in `ccd01c2` and `932df99`. The qualification used Rust 1.99.1, Docker Engine 29.10.0, Compose 5.8.0, Linux 7.0.0-44-generic, cgroup v2, and Landlock ABI 8. Cargo used `/tmp/rust/target`. Disposable originals, secrets, certificates, and volume backing directories used `/tmp`. [Operator configuration and verification](deployment.md)

| Image | Local image ID |
|---|---|
| Serve | `sha256:f61136884b17e10562be086859c9683f549b951b51899f8eff892d693acee37d` |
| Sync | `sha256:276f1a60df9501fdc0be8c671450bce527a2b43d7d0e667ffd3b8a7d7579bdb8` |
| Feed | `sha256:8581b1df79302eb5f26a26d5f173965134e94381b0c8f102a86c1320c935a269` |
| PostgreSQL 19.0 Alpine | `sha256:8b0ff4cdf221f0c53d7fcda681d3b461be725c492cd881c5ec9c0ad25023f188` |

### Commands

```sh
export CARGO_TARGET_DIR=/tmp/rust/target TMPDIR=/tmp
cargo fetch --locked
scripts/phase0/check-rust.sh
cargo clippy --workspace --all-targets --all-features --frozen -- -D warnings
cargo test --workspace --all-features --frozen
actionlint .github/workflows/ci.yml
docker compose --env-file deploy/compose.env.example config --quiet
python3 -B scripts/phase0/integration.py --project rfc-phase7-qualified
for phase in 1 2 3 4 5 6 7; do
    python3 -B "scripts/phase$phase/integration.py" --image-prefix rfc-phase7-qualified
done
```

### Observations

- The locked Rust checks, full-feature Clippy and tests, workflow lint, Compose configuration check, and Phase 0 Docker probe passed. The built ripgrep reported 15.2.0 and `-pcre2`. Phase 0 verified the pinned Streamable HTTP protocol, TLS and separate database grants, and Landlock and seccomp enforcement in the rebuilt image.
- The Phase 1–6 regression suites passed on the qualified images. They covered storage and restore, original-byte ingestion, publication and recovery, the pinned search DSL, MCP reads, and authenticated control and feed behavior.
- Phase 5 exercised all five tools through a local HTTPS proxy. Ripgrep returned original byte ranges and notices for reviewed synthetic RFCs, rejected invalid and PCRE2-only regex syntax, treated option-like patterns as data, and handled BOMs, CRLF, Unicode, repeated and zero-width matches. Dense output reached the frame limit and returned explicit partial coverage or a typed resource error. Signed continuations stayed pinned across publication and rollback and became unavailable after generation retirement.
- The production profile initialized an empty PostgreSQL 19.0 cluster at `/var/lib/postgresql/19/docker`, applied schema 6 through the local peer socket, and restored a synthetic generation. It verified the runtime UIDs, file permissions and service secret mounts, effective cgroup limits, serve’s read-only mirror, feed’s isolation from PostgreSQL, and ingress reachability before and after recreation.
- The production sandbox probe denied the mounted test secret, metadata, staging and retired fixture paths, parent process credentials, writes, new TCP and Unix sockets, and inherited sockets. It enforced the address-space and CPU limits and preserved raw binary offsets. A disposable blocking executable exercised the production supervisor. Two occupied slots rejected a third call. Disconnect and wall deadlines killed and reaped workers and released the mirror fences. The canceled database reader closed. A simulated Landlock refusal disabled `rg` and returned HTTP 503 from readiness while the other read tools remained usable.
- Early fixture runs exposed a BOM placement that prevented the existing notice parser from recognizing authorship and a zero-width assertion that used a page smaller than the expected match count. The passing checks use a separate BOM line and an explicit page limit. A concurrent edit to the test overlay interrupted one teardown. The exact disposable project was cleaned up and the complete gate was rerun.

The gate used synthetic sources and a disposable localhost HTTPS proxy. Live corpus reconciliation, other host profiles, hosted CI, registry publication, and public deployment have separate acceptance gates.

## Phase 8

**Local qualification passed A01–A39 on 2026-11-23. Public release is unapproved with A40 open.** The qualification used Linux `7.0.0-44-generic` amd64, rootless Docker Engine `29.10.0`, Compose `5.8.0`, cgroup v2, and Landlock ABI 8. The toolchain was Rust `1.99.1`, rmcp `3.11.0`, ripgrep `15.2.0` without PCRE2, and PostgreSQL `19.0` on Alpine. Cargo used `/tmp/rust/target`. Temporary certificates, test credentials, original bytes, backups, and reports stayed under `/tmp`. [Acceptance matrix and release evidence](release-readiness.md)

| Qualified image | Local image ID |
| --- | --- |
| Serve | `sha256:5b7d3c33b32aa8360153962466849dbf4581ee497a672c22448eed7f182fb503` |
| Sync | `sha256:75d9c4b0657b329071b8c428904fc725919eeefc044517eaf44cc34ede284a68` |
| Feed | `sha256:4290ce2cf46ba4f33ad962fac004ba70a33151e73c741b46d945f3a4ceaac8e4` |
| PostgreSQL | `sha256:8b0ff4cdf221f0c53d7fcda681d3b461be725c492cd881c5ec9c0ad25023f188` |

### Commands and evidence

- `cargo fetch --locked` and `RFC_PHASE8_IMAGE_PREFIX=rfc-phase8-final bash scripts/phase8/verify.sh` passed. The runner checked frozen Rust builds, formatting, all-feature Clippy and tests, workflow lint, 258 HTTP mutations, Phase 0–7 Compose probes, destructive restore, and both capacity profiles. The runner started with Phase 8 changes in the working tree on base `a63480a`. The results, per-command logs, `restore.json`, and `capacity.json` are under `/tmp/rfc-phase8-evidence.lYnISDyA`.
- `python3 -B scripts/phase0/upstream.py` passed with seven bounded HTTPS captures at `/tmp/rfc-mcp-upstream-n6xorhp9`.
- `python3 -B scripts/phase2/integration.py --context rootless --image-prefix rfc-phase8-final --live` verified RFCs 2119, 8174, and 9110. Candidate manifest `405d8d2e2e97562b45c497881013d6477cb29b1d052bf49888e8d6c9d0c85fac` reached ready and the active pointer stayed unset. See the per-RFC results in the release report and the local receipt at `/tmp/rfc-phase8-observed/live-final.log`.
- `RFC_PHASE8_IMAGE_PREFIX=rfc-phase8-final bash scripts/phase8/audit.sh /tmp/rfc-phase8-audit-signed` uses a checksum-verified Trivy archive. The outputs include four CycloneDX SBOMs, dependency and license inventories, advisories, and redacted secret reports. The audited code commit is `16fb0bb`.

### Recovery and security

- The crash and recovery fixtures exercised PostgreSQL and file durability boundaries, original-byte and notice checks, missed and reordered notifications, concurrent-reader retirement and reclamation, and sequence-bound rollback. The Phase 6 test observed one running and one coalesced pending sync job. Both HMAC links passed signed overlap, sender switching, outbox delivery, and expired-key rejection.
- The final restore rehearsal destroyed the source project, verified independent backup bytes, and restored 16 blobs, 794 ranges and line starts, and three manifests into fresh volumes. Python and curl passed discovery, listing, and all five direct tool calls against the restored HTTPS service. Both clients observed HTTP 400 for the old revision and HTTP 405 for GET and DELETE.
- The 1,000- and 10,000-RFC capacity tests covered 1, 4, 16, and 32 clients. At 32 clients, the observed successful rates were 28.1 and 25.0 calls/s. The admission test held at 16 active requests, and each profile returned to zero DB readers and ripgrep workers after overload. [Capacity measurements](release-readiness.md#capacity-methodology)
- Initial testing found a startup race where Docker could allocate a fixed control listener address to a dynamic client. The updated example puts those clients in disjoint address pools. The qualification starts sync first and verifies address pools and reachability after recreation. An initial restore run also attempted the verifier while serve held its fixed address. The verifier now runs before serve opens. A burst hit the disposable proxy's own limits, which were raised in the fixture before rerunning the load gate.
- The maintainer confirmed the existing MIT license for the application and its documentation. Public release still requires disposition of the pinned PostgreSQL image findings under A40, review of redistribution terms for included components, qualification of the real hosting configuration, and full live-corpus validation. Hosted CI, registry publication, and public activation are separate gates. [Supply-chain review](release-readiness.md#supply-chain-review)

## GitHub Actions CI matrix

Branch pushes and pull requests run the frozen Rust checks, all-feature checks, and HTTP mutation smoke on native Linux amd64 and arm64. The amd64 Compose matrix runs Phases 0–7, the Phase 8 restore, legacy Phase 6, the paced bootstrap, and HTTPS publication and fault probes. The arm64 matrix runs Phases 0, 5, and 7 and HTTPS fault probes. Each architecture builds one image bundle. The case jobs verify the archive checksum, source revision, architecture, and loaded image IDs before running the probes. Phase 8 capacity and live upstream checks remain part of local qualification. [CI workflow](../.github/workflows/ci.yml) · [Docker workflow](../.github/workflows/docker-e2e.yml)

### Local verification on 2026-11-23

- On Linux amd64, the offline Rust checks, all-feature Clippy and tests, and all 258 HTTP mutation cases passed. A fresh Rustup directory under `/tmp` installed Rust `1.99.1` and the required components. Workflow lint and production Compose configuration validation passed.
- Docker Engine `29.10.0` and Compose `5.8.0` built the nine amd64 service and fixture images on kernel `7.0.0-44-generic` from the working tree based on `636a987`. Both Docker contexts loaded the archive and reported the expected IDs. The runner and the Phase 3 probe rejected a missing preloaded fixture. The loader rejected an incorrect checksum, a different source revision, and a nonnative host before calling Docker load. Local evidence is under `/tmp/rfc-ci-e2e.n1WaHiUy`.
- The preloaded Phase 0–7 cases and Phase 8 destructive restore passed on rootful amd64. The restore report verified 16 blobs, 794 ranges and line starts, three manifests, and public MCP `2026-07-28` over HTTPS. Phase 0 and Phase 7 also passed on rootless amd64 with the same image IDs. The existing rootless Phase 0 invocation with `--skip-build` passed.

### ARM64 Rust CI fix

- In the [hosted PR run](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/45118553865), the amd64 Rust job and both Compose matrices passed. ARM64 workspace Clippy failed with `unused_mut` because the seccomp syscall list was only mutated on x86-64. The ARM64 all-features checks and HTTP smoke were skipped, and the CI summary failed.
- The fix uses an immutable shared syscall list and appends the existing x86-64 entries through an iterator. The syscall entries, order, and filter actions are identical to the previous implementation.
- On local amd64 with Rust `1.99.1`, the offline workspace checks, all-features Clippy and tests, and all 258 HTTP smoke cases passed. The rootless Compose Phase 0 probe passed on rebuilt images, including the `2026-07-28` Streamable HTTP wire checks, the expected ripgrep match, and the Landlock and seccomp controls.
- On `aarch64-unknown-linux-gnu` with Rust `1.99.1` under Docker/QEMU, frozen workspace Clippy passed for all targets with default features and with all features, both with `-D warnings`. Hosted CI and native ARM64 runtime verification for the fix are pending.

### Phase 6 event recovery CI fix

- The hosted amd64 Compose probe received HTTP 503 when resending an event after a sync restart. The unmodified probe passed locally. Holding the PostgreSQL queue advisory lock in a disposable rootful Compose project reproduced the 503. Releasing the lock allowed a fresh signed request to receive a valid acknowledgment for the original event and job. [Hosted Phase 6 failure](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/45121751933/job/137520063790?pr=1)
- The crash-recovery probe retries HTTP 503 within a 15-second window using a freshly signed request for the same event. It verifies the old epoch is rejected, checks the acknowledgment signature and event ID, and forces queue contention after the committed-event crash to verify the retry preserves the original job association.
- On 2026-11-23, the CI runner built one native amd64 image bundle and verified it in both Docker contexts. Phase 6 passed twice on rootful Docker and once on rootless Docker. All three runs observed the forced 503 and preserved the committed event's job. Phase 0 passed in both contexts with Docker Engine `29.10.0`, Compose `5.8.0`, and Linux `7.0.0-44-generic`. The bundle receipt and probe logs are under `/tmp/rfc-phase6-fix-compose.s7KJse`.
- The locked offline Rust checks, all-feature Clippy and tests, all 258 HTTP smoke cases, and workflow lint passed locally. The hosted result for this fix is pending.

### Rust 1.100.0 minimum

- On 2026-11-23, Rust `1.100.0` (`0ef1bc386`) passed the offline Phase 0 Rust checks, all-feature Clippy and tests, and all 258 HTTP smoke cases on Linux amd64. Cargo reported `1.100.0` for all six workspace crates. A frozen workspace check with Rust `1.99.1` failed with the expected minimum-version error. Workflow lint and production Compose configuration validation passed.
- The same rebuilt amd64 images passed Phase 0 on rootful and rootless Docker Engine `29.10.0` with Compose `5.8.0`. The probes passed for MCP `2026-07-28` over Streamable HTTP, PostgreSQL TLS and permissions, exact rsync transfer, and Landlock and seccomp. Separate `linux/amd64/v3` builds of serve, sync, and feed passed the entrypoint version checks. The AMD64v3 serve image ran ripgrep `15.2.0` with PCRE2 disabled.
- The image bundle receipt and test logs are under `/tmp/rfc-rust100.EctmDcEt`. Cargo artifacts used `/tmp/rust/target`. Native ARM64 verification remains pending the hosted CI matrix.

### Schema 10 CI build isolation

The amd64 `phase2`, `phase6-legacy`, and `bootstrap-quick` jobs rejected the
schema 10 fixture database. The build log shows `rfc-storage` compiling for
the current checkout and being reused in the pinned historical compile.
Both builds shared the same Cargo target mount.
[Failing CI run](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/45605432824)

The image build uses a separate BuildKit instance for the pinned schema 10
checkout. To reproduce a mixed bundle locally, create two distinct
`docker-container` builders on the same Docker context and pass their names
to `scripts/ci/docker-e2e.py build` with `--builder` and
`--schema10-builder`. The bundle carries the image sets for both revisions.

- On 2026-11-25, a native Linux amd64 build compiled `rfc-storage`
  independently on each BuildKit 0.34.1 instance. Rootful Docker 29.10.1
  and rootless Docker 29.10.0 both loaded and verified the 15-image
  archive. A current-only build also passed. The runner rejected absent
  or shared builder names for a mixed bundle before invoking Docker.
- The rootful Compose 5.8.0 replay passed `phase2`, `phase6-legacy`, and
  `bootstrap-quick`. The six-RFC private bootstrap reached a byte-exact
  MCP read at 33.293 seconds. The fixture made 14 HTTPS starts with a
  minimum interval of 1,000,443 microseconds.
- The offline Phase 0 Rust checks and workflow lint passed. The current
  `phase0`, `phase1`, and `phase6` controls passed on rootful Compose.
  Rootless Minikube 1.39.0 with Kubernetes 1.37.0 and
  containerd passed stock preflight, manual and Feed-triggered
  publication, exact MCP reads, authenticated outbox delivery, and repair
  after pod replacement. The warm run reused six TXT and three RFCXML
  originals with five HTTPS starts. Cleanup removed the disposable
  builders, image tags, profile, and both ext4 mounts.

### Legacy Phase 6 Feed fixture

The amd64 `phase6-legacy` probe failed its control-event count check
after starting Feed and rewriting `feed-mode` in place. The fixture
read the empty file between truncate and write and served valid Atom
data during the malformed-feed check. The CI runner applies a fixture
patch to the disposable schema 10 checkout for this case. The patch
selects `malformed` before starting Feed and switches modes by atomic
file replacement. [Failing GitHub Actions job](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/45776980589/job/139770845501)

On 2026-11-26, both Docker engines verified the amd64 image bundle from
the failed run, including the pinned schema 10 revision, archive checksum,
and loaded image IDs. Holding the old mode file empty in a disposable
checkout let Feed queue an event and reproduced the original assertion
failure.

- On Docker Engine 29.10.1 and Compose 5.8.0, the patched `phase6-legacy`
  case passed twice on rootful Docker and once on rootless Docker. The
  Feed fault scenarios left the event count unchanged, and valid Atom
  polling added exactly two events. Conditional polling, duplicate
  suppression, crash recovery, and key rotation also passed. One rootful
  attempt timed out waiting for scheduled catalog publication before the
  Feed checks. The retry passed.
- The pinned `phase2` and `bootstrap-quick` controls and the current
  `phase6` Compose control passed on rootful Docker. The current `phase0`
  Compose probe passed on rootless Docker after a rootful container-start
  timeout. The offline Phase 0 Rust gate and workflow lint passed.
  Cleanup removed the replay image tags and the disposable Compose resources.

### Phase 3 checkpoint fixture

The amd64 `phase3` check failed while removing `rfc102.xml`. The synthetic
NUL fixture now uses RFC 542. The checkpoint probe uses `phase2.NUL_RFC` to
expire the RFCXML row, remove the source fixture, and verify blob eviction.
[Failing Phase 3 job](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/45605432824/job/139181936257)

On 2026-11-25, both the focused `--checkpoints` probe and the full `phase3`
CI case passed on rootful Linux amd64. The focused probe checked expiry,
eviction, retries, corruption handling, and garbage collection. The full
case also passed publication, accepted-reader fencing, recovery, and
backup restoration.

## RustSec dependency checks

The RustSec job audits the committed workspace `Cargo.lock` and the repository-managed ripgrep build lock on every CI run and at 04:17 UTC daily on the default branch. `CI summary` requires RustSec, Rust checks, and Docker E2E to succeed before the release workflow can accept that commit's main-branch CI result.

- On 2026-11-23, the checksum-verified `cargo-audit` 0.23.0 fetched fresh RustSec data and found zero vulnerabilities across 241 locked dependencies. The audit passed with one non-blocking unmaintained warning for `chrono 0.4.45`. [RUSTSEC-2026-0543](https://rustsec.org/advisories/RUSTSEC-2026-0543)
- `actionlint` passed. Local workflow probes rejected missing, empty, symlinked, malformed, and vulnerable lockfiles, an unavailable advisory database, and a corrupted scanner archive. The summary passed only when all three jobs succeeded across 64 status combinations.
- The offline workspace checks, Phase 0 MCP wire probe, frozen all-feature Clippy and tests, and all 258 HTTP smoke cases passed with Cargo artifacts under `/tmp/rust/target`. Hosted CI and scheduled execution remain unverified.

### December 2026 dependency audit repair

The [RustSec audit job in CI run 47853428827](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/47853428827/job/146747865588)
failed at `84432882cce224c8ee0458c948feef7daa023aa4` because
`serde_json 1.0.154` was affected by two newly published advisories:
[RUSTSEC-2026-0649](https://rustsec.org/advisories/RUSTSEC-2026-0649) and
[RUSTSEC-2026-0650](https://rustsec.org/advisories/RUSTSEC-2026-0650).
The workspace minimum and resolution are now `1.0.157`, which both
advisories identify as patched. The yanked `pin-project-lite 0.2.18`
was also replaced with `0.2.19`. The all-feature, all-platform dependency
graph resolves one copy of each; no other locked package changed.

On 2026-12-07, the checksum-verified workflow scanner, `cargo-audit 0.23.0`,
loaded 1,627 advisories from a fresh database at
`3fb8d8a3cefedbe6f98a6ecea0b2af55080e800b`. A comparison against that same
database confirmed the original lockfile failed with two vulnerabilities
and two warnings. The repaired lockfile passed with zero vulnerabilities
across 248 dependencies and one allowed warning for the unmaintained
`chrono 0.4.45` (no fixed release available). The RustSec workflow and
required CI checks were not weakened.

| Local qualification | Observed result |
| --- | --- |
| Offline Rust and MCP | Formatting, frozen build, workspace Clippy and tests, MCP wire, documentation tests and warnings, all-feature Clippy and tests passed with Rust 1.100.0. |
| HTTP boundary | All 258 existing seeded mutation cases passed. |
| Native AMD64 image bundle | Six images built with an isolated builder; archive checksum, architecture and image identities verified on both Docker engines. |
| Rootful and rootless Phase 0 | Both passed service permissions, PostgreSQL TLS and restart, MCP wire, ripgrep confinement and isolation checks. |
| Rootful and rootless Phase 5 | Both passed RFC search, original bytes, rights enforcement, generation-pinned continuations, publication, rollback and retirement. |
| Rootful and rootless Phase 13 | Both passed the six Draft tools, scoped rights, metadata and pinned continuations, including current-denial and ordered replay checks. |
| Rootless Minikube | Kubernetes 1.37.0 on Minikube 1.39.0 passed the focused Phase 5 paired fixture restore, native/hybrid status and pinned numbered-section reads. The cluster-scoped cleanup warning was confined to the disposable profile, which was deleted successfully. |
| Documentation | Relative link and anchor checks passed. |

Disposable Compose resources, test image tags, isolated builder and
Minikube profile were removed; shared base caches were preserved. The
repair changes no public contracts, schema, runtime permissions or serving
mode boundaries. Hosted CI, native ARM64, live acquisition, release
publication and production activation are not qualified by this replay.

## GHCR image publication

The release workflow verifies signed tags and exact-commit main CI, builds native AMD64v3 and ARM64 service archives, and promotes the tested manifests to three fixed-version OCI indexes. The workflow publishes a digest receipt for Compose and verifies anonymous pulls. [Release procedure](ghcr-release.md)

### Local verification on 2026-11-23

- The offline Rust checks, `actionlint`, and release shell and Python syntax checks passed. The source gate accepted the actual [successful main CI attempt](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/45127806469) for `2aef81d`. The gate rejected invalid tag events, a mismatched build suffix, missing CI, and a newer failure following an older successful attempt.
- Native Linux AMD64v3 archives for the local candidate `1.0.0-build.a9e52bdb` reported the stamped version in all three services. The exact same images passed Phase 0 in rootless and rootful Docker Engine `29.10.0` with Compose `5.8.0`, including MCP wire, TLS, permissions, and ripgrep sandbox checks. Trivy `0.76.2` found no advisories in the two Cargo lockfiles and no critical or fixable high findings in the three images using the 2026-11-23 advisory database. The release audit policy also rejected synthetic blocking findings and missing scan results. Evidence is under `/tmp/rfc-release-validation.zlFnDuGR`.
- The pinned BuildKit exported the requested AMD64v3 and ARM64 platform descriptors. A disposable loopback registry verified both descriptors, all three index digests, anonymous downloads, rejection of missing artifacts and conflicting tags, digest-only upload, and partial publication retry. A second rehearsal combined the real AMD64v3 images with ARM64 descriptor fixtures and confirmed that Docker selected and ran all three AMD64v3 binaries by index digest. Registry evidence is under `/tmp/rfc-release-registry.buTb2xnX` and `/tmp/rfc-release-compose-pull.QhAboRrC`.
- Native ARM64 release-image qualification, the hosted release workflow, and anonymous GHCR pulls remain pending for the first authorized release. The release rehearsal used only the loopback registry.

### Stable `latest` promotion on 2026-11-23

- `actionlint .github/workflows/publish-images.yml`, `cargo fetch --locked`, and `scripts/phase0/check-rust.sh` passed. The rebuilt rootless Compose Phase 0 project `rfc-mcp-phase0-cazqtymi` passed the MCP wire, PostgreSQL, rsync and TLS, permissions, and Landlock and seccomp probes on Docker Engine `29.10.0` with Compose `v5.8.0`.
- A disposable loopback registry verified that all three aliases resolved anonymously to the versioned OCI index digests, including both platform descriptors. The rehearsal covered first promotion, idempotent reruns, numerical version ordering, a failed second alias copy and retry, beta and build exclusion, and rejection of invalid annotations and digest conflicts. The fixture and command log are in `/tmp/rfc-latest-registry.lgPhSz`.
- Hosted GHCR promotion and anonymous alias verification are pending the first eligible stable release through the updated workflow.

## ripgrep 16.0.0

- The build pins the signed release's source commit `669cb4c755db20b26c3af3d923c042ae224c7496` and verifies its archive checksum. The initial build failed because ripgrep 16 uses a procedural macro and Cargo passed the static-link flag to the host compiler invocation. An explicit native Cargo target scopes the flag to the worker build. [Upstream release](https://github.com/BurntSushi/ripgrep/releases/tag/16.0.0)
- On 2026-11-23, `cargo fetch --locked` and `scripts/phase0/check-rust.sh` passed with Rust 1.100.0 and `/tmp/rust/target`. The same native AMD64 image bundle passed Phase 0 on rootful and rootless Docker Engine 29.10.0 with Compose 5.8.0 on Linux 7.0.0-44-generic. The serve image `sha256:157bf3ea115ba94a2de6ca9c7dd5ed3dcac1f135dab40e22decc99cd911d94eb` reported ripgrep 16.0.0 with PCRE2 disabled, matched the approved stdin fixture, and passed the Landlock ABI 8 and seccomp denial checks.
- Phases 5 and 7 passed on the same bundle in both Docker contexts. Phase 5 verified original byte ranges, signed pagination, literal option-like patterns, and coverage limits. Phase 7 verified production confinement, worker saturation, cancellation, reaping, and fail-closed behavior. The first rootless Phase 5 attempt hit a loopback port collision with the concurrent rootful proxy. The serial retry passed.
- The AMD64v3 serve image `sha256:c241380a88b8d4d805ad0a25ae8a4f286f242845379161bc756650692704ae8d` also passed rootless Phase 0 with the AMD64 support images. Its worker was static PIE with no ELF interpreter or `NEEDED` entries and reported PCRE2 disabled.
- The exported ripgrep lockfile SHA-256 was `4216c9689e2f80812a51abde30731dbbf5f36d404fda3945bb50f10973336361`. Trivy 0.76.2 used advisory database schema 2, updated at 13:07 UTC on 2026-11-23. Both Cargo lockfiles had zero matched advisories. Each service image had seven medium and four low findings and passed the stable release thresholds.
- The image bundle receipt, runtime patch, probe logs, and audit reports are under `/tmp/rfc-rg16-verify.oUkl52Vh`. Native ARM64 qualification remains pending hosted CI.

## Dual-queue bootstrap implementation Phase 0

The cold-start clock covers empty-volume initialization through an active publication, loopback readiness, and a byte-exact MCP read. The ADR records the proposed TXT trust policy, resource budget, rollback, and the HTTPS request-start floor for the 900-second target. [Cold RFC bootstrap and first publication](decisions/0009-cold-rfc-bootstrap.md)

### Reproduce the private baseline

Use Python 3 with `jsonschema`, OpenSSL, and a Docker Compose host with delegated cgroup v2 CPU and memory controllers. Preload the PostgreSQL image pinned in the Phase 1 Compose file and build the six runtime and fixture images before starting the clock.

```bash
for image in serve:serve sync:sync feed:feed phase0-fixtures:fixtures \
             phase3-fixture:publication-fixture phase6-fixture:control-fixture; do
    docker --context rootless build --target "${image%:*}" -t "rfc-bootstrap-phase0-${image#*:}" .
done
python3 -B scripts/bootstrap/baseline.py --context rootless --image-prefix rfc-bootstrap-phase0 \
    --evidence /tmp/rfc-bootstrap-baseline
```

Use a new evidence directory on every invocation. The runner refuses image pulls and uses a private synthetic source. It runs three fresh stacks for each fixture size and one controlled TXT disagreement. Each trial records separate setup and workflow times, database and notification timestamps, request and payload measures, and sampled resource peaks. It verifies membership, BLAKE3 manifests, byte ranges and exact fixture TXT bytes after the timed read. A failed trial keeps a receipt and any available service logs.

### Observed on 2026-11-23

The six paced trials used benchmark commit `61dd9d1`, the collector behavior at `db38619`, PostgreSQL 19.0, and preloaded images. The x86-64 KVM host provided 18 CPUs and 34.2 GiB RAM. Rootless Docker 29.10.0 and Compose 5.8.0 ran on Linux 7.0.0-44-generic with overlayfs and delegated cgroup v2 limits. The receipts record exact image IDs and the observed CPU and memory limits for Sync, Serve, Feed and PostgreSQL. Those limits matched the comparison profile.

| Fixture TXT count | T0–T1 trials (s) | Median T0–T1 (s) | Median collector wall (s) | Median T0 to observed notification (s) |
| ---: | --- | ---: | ---: | ---: |
| 6 | 27.349, 27.783, 30.712 | 27.783 | 17.140 | 28.514 |
| 96 | 212.995, 213.107, 212.124 | 212.995 | 198.786 | 213.070 |

Every trial published exactly one full fixture generation at sequence 1, returned the same generation and sequence over MCP, and delivered the authenticated notification on its first attempt. The startup jobs recorded zero retries. Each size reproduced its manifest digest. The 96-RFC fixture also reproduced the manifest of the earlier paced candidate benchmark. The TXT disagreement probe recorded a failed generation at 16.033 s with the first retry scheduled, sequence zero, an empty outbox and `/ready` still returning 503. The harness observed the failure before shutting down its disposable stack.

| Fixture TXT count | Rsync payload bytes | HTTPS payload bytes read | Accepted bytes | RFCXML 200 / 404 / 410 / errors | HTTPS starts | Starts/s range |
| ---: | ---: | ---: | ---: | --- | ---: | --- |
| 6 | 27,435 | 32,113 | 32,113 | 3 / 2 / 1 / 0 | 14 | 0.845–0.923 |
| 96 | 2,886,555 | 2,935,483 | 2,935,483 | 33 / 62 / 1 / 0 | 194 | 0.982–0.991 |

The shortest HTTPS start interval was 1,000,184 µs. The 194 starts in the 96-RFC trials impose a 193-second floor between first and last dispatch, compared with the median 198.786-second collector wall time. Across the 96-RFC trials the median cumulative stage times were 0.931 s for rsync, 2.405 s for catalog HTTPS, 63.700 s for TXT HTTPS, 115.460 s for RFCXML HTTPS, 0.022 s for parsing, 20.721 s for blob installation, 4.012 s for DB operations, and 374.855 s for queue waits across 386 waits. These spans overlap. Median PostgreSQL initialization was 3.925 s and migrations took 0.164 s. The JSON receipts include all stages and the separate publication, readiness and notification timestamps.

| Fixture TXT count | Median Sync and child CPU (s) | Peak Sync process RSS (MiB) | Peak Sync cgroup memory (MiB) | Rsync scratch high-water (MiB) | Sampled mirror / PGDATA peak (MiB) |
| ---: | ---: | ---: | ---: | ---: | --- |
| 6 | 0.098 | 12.09 | 8.60 | 0.051 | 0.125 / 48.50 |
| 96 | 0.702 | 12.41 | 14.12 | 1.098 | 3.40 / 66.75 |

PGDATA includes WAL. Disk peaks are five-second samples with a final sample. Scratch is measured at completed rsync batches. Sync CPU here covers the process and its reaped children at candidate completion. The receipts also record the full-workflow cgroup CPU and memory measurements for each service.

Preloaded image inspection and fixture extraction took 4.182 s before T0. In the 96-RFC trials the median database TLS setup was 0.136 s, proxy TLS 0.039 s, and synthetic fixture and upstream TLS preparation 0.045 s. Synthetic control-secret provisioning took 0.817 s. Compose DNS and real TLS handshakes took place inside the workflow. Manual production provisioning and cold registry pulls were outside this private benchmark and remain unmeasured. The trials qualify the measurement contract at fixture scale. The ADR’s 2 h 44 min request-start floor still applies to the 9,861-RFC planning case with the current HTTPS interval.

The full receipts and service logs are under `/tmp/rfc-bootstrap-phase0-evidence/final` on the verification host. Pilot logs are alongside them. Early pilots exposed a Docker metadata format error, a wrong bind source, a duplicate Serve test address, and a mismatched expected error string. The final runs used the corrected harness.

### Offline verification

- `cargo fetch --locked`, `scripts/phase0/check-rust.sh`, and frozen all-feature workspace Clippy and tests passed on Rust 1.100.0 with Cargo artifacts under `/tmp/rust/target`.
- The repository’s offline Compose Phases 0, 1, 2, 3, 6 and 7 passed sequentially with preloaded images on the rootless context. They covered MCP wire and sandbox checks, storage roles and restore, NUL and legacy-byte preservation, publication and recovery, daemon control and authenticated notification, and production Compose confinement. The exit statuses and logs are under `/tmp/rfc-bootstrap-phase0-evidence`.

## Dual-queue bootstrap implementation Phase 1

Sync reads a versioned ingestion TOML at startup. The daemon uses one snapshot for its jobs and hourly catalog probes. Each manual reconciliation uses one snapshot for its candidate. Production Compose requires `RFC_SYNC_CONFIG_HOST_FILE` and mounts it read-only for Sync. Official HTTPS starts are at least one second apart. The collector verifies TXT against the official HTTPS body or an eligible prior proof. [Settings and preflight](ingestion.md#sync-configuration)

### Verification on 2026-11-24

- `cargo fetch --locked`, `scripts/phase0/check-rust.sh`, frozen all-feature workspace Clippy and tests, `actionlint`, and production `docker compose config --quiet` passed. Cargo used Rust 1.100.0 and `/tmp/rust/target`.
- The RustSec audit scanned 247 locked dependencies and passed with the existing `chrono 0.4.45` unmaintained warning. [RUSTSEC-2026-0543](https://rustsec.org/advisories/RUSTSEC-2026-0543)
- One native Linux amd64 image bundle was built locally and loaded into both Docker contexts. Tests ran on Docker Engine 29.10.0, Compose 5.8.0, and Linux 7.0.0-44-generic. The Rust, audit, image bundle, and Compose logs are under `/tmp/rfc-bootstrap-phase1.DZamDFRu`.
- Offline Compose Phase 0 passed on both engines. The rootless Phase 1 storage, Phase 3 publication and recovery, Phase 6 daemon and control, and Phase 8 destructive restore probes passed. Phase 6 rejected invalid daemon and manual configuration before job, generation, or upstream activity. The daemon completed two publications after the mounted file was changed to an invalid version, confirming that subsequent jobs used the startup snapshot.
- The isolated preflight probes accepted the defaults and the example file, exercised legacy settings and file rejections, and rejected the default profile under a 768 MiB cgroup or a 128 MiB scratch mount. The one-document profile passed with 768 MiB RAM and a 16 MiB tmpfs. Compose rendered the read-only bind exclusively for Sync, including when the tools profile was enabled.
- Phase 2 passed on rootless Docker. The omitted, default-file, and tuned sample profiles produced the same manifest at publication sequence zero. The tuned run used three one-file rsync batches, peaked at one pending document, one HTTPS request and one parser, and measured a shortest HTTPS start interval of 1,050,987 µs for the 1,050 ms setting. The input-cap and occupied-scratch probes rejected their runs. The byte-fidelity, HTTPS fault, cancellation, and recovery checks also passed.
- Phase 7 passed on both engines with the same preloaded images. The initial rootful attempt exposed a fixture helper incompatibility, which was corrected before the passing run. The initial rootless Phase 2 probe timed out waiting for `docker exec ... pidof rsync` during concurrent fixture runs. It passed when rerun in isolation.

## Dual-queue bootstrap implementation Phase 2

Sync supports one persistent rsync session for each catalog-selected TXT set on a dedicated capped ext4 filesystem. Admission starts after a successful transfer and exact inventory check. The default profile still uses strict batched ingestion. The optional bulk bootstrap policy records rsync-only evidence on schema 7 and requires HTTPS comparison for new or changed TXT after the first publication. [Ingestion settings](ingestion.md#sync-configuration) · [Bulk staging](deployment.md#bulk-rsync-staging)

### Verification on 2026-11-24

- The locked Phase 0 Rust checks and all-feature Clippy and tests passed. Cargo artifacts were under `/tmp/rust/target`. The default and bulk Compose configurations rendered successfully. Only Sync had the writable bulk staging mount.
- The local strict bulk fixture transferred 36 selected files in one rsync session. The warm run reported 36 checksum hits and zero transfers, with the same manifest. Changing one file while preserving its size and timestamp resulted in one replacement transfer. An upstream symlink over a cached name stopped admission.
- The six-RFC opt-in bootstrap fixture recorded six rsync-only TXT observations and zero TXT HTTPS requests. It preserved CRLF, NUL and invalid UTF-8 bytes and verified their offsets. Missing and oversized upstream files, catalog drift, timeout, SIGTERM, and exhausted staging bytes or inodes preserved the active publication. The fixture also rejected a stale bootstrap candidate, quarantined an HTTPS mismatch, and verified strict fallback and retained-generation rollback.
- The offline bulk daemon fixture published and delivered its authenticated outbox event. Serve reported ready and returned byte-exact RFC 2119 through MCP revision `2026-07-28`.
- The upgrade drill published a corpus with schema 6 binaries, migrated it to schema 7, reread the original bytes, and confirmed that the manifest, historical source identities and strict reuse survived.
- Phase 0 passed with the same final service images on rootless and rootful Docker Engine 29.10.0 and Compose 5.8.0. The rootless Phase 1 storage, Phase 3 publication and recovery, Phase 4 search, Phase 5 MCP, Phase 6 daemon and control, and Phase 7 isolation suites passed on schema 7. The Phase 8 destructive restore passed, verifying two readable generations, the active pointer, canonical blobs, manifests, byte ranges and pinned MCP reads. Logs and image receipts are under `/tmp/rfc-dual-phase2.pvcZ1jY9` on the qualification host.
- The standard Phase 2 suite and the bulk bootstrap suite passed on the final images in both Docker contexts. The first standard rootless run timed out starting the lock-contention fixture during concurrent Compose tests. The retry passed.

Verification used private fixtures. Official full-corpus acquisition and the 900-second first-publication measurement remain open. The current HTTPS request-start interval is still at least one second in the official profile.

## Dual-queue bootstrap implementation Phase 3

Sync schedules RFCXML as soon as the starting catalog selects RFC IDs. The bounded lookahead overlaps with rsync and TXT parsing. A shared HTTPS gate enforces the configured request spacing and concurrency, including RFCXML retries and provider cooldowns. The reconciliation report distinguishes missing XML, malformed captures, and fetch failures. [Pipeline and retry policy](ingestion.md#pipeline-and-recovery)

### Verification on 2026-11-24

- `cargo fetch --locked`, `scripts/phase0/check-rust.sh`, and fixture-enabled Clippy passed with Rust 1.100.0 and Cargo artifacts under `/tmp/rust/target`. The offline Phase 0 Compose probes passed on rootless and rootful Docker Engine 29.10.0 with Compose 5.8.0 on Linux amd64.
- The rootless Phase 2 suite verified byte ranges, coverage, source evidence, request spacing, and cancellation. The six-RFC paced run made 14 HTTPS starts, reached two in-flight requests, and recorded a minimum start spacing of 1,000,414 µs. The three-slot window reserved 48 MiB of raw payload capacity. The single-slot profile reserved 16 MiB.
- The bulk bootstrap fixture held rsync until the first three XML requests started, then held the first XML response until TXT parsing finished. The HTTP faults exercised 404, 410, malformed and wrong-RFC XML, 429 and 503 cooldowns, retries after 502 and interrupted bodies, timeouts, and HTTP body validation errors. SIGTERM during a response, retry wait, and a long shared cooldown preserved the active generation.
- The rootless Phase 2 strict bulk, Phase 3 publication and recovery, Phase 6 standard and bulk bootstrap, and Phase 7 isolation suites passed. The bulk daemon published its first fixture generation, delivered the authenticated notification, returned a successful `/ready`, and served the original bytes over MCP.
- A fixed-clock, unpaced six-RFC comparison against the Phase 2 images reproduced the manifest `ca0734a5fe6b5a3c700344a0695dd3756e8935a64357f8f48e2a31a393f6fb5e`, 32,113 accepted bytes, and 14 HTTPS starts. The one run per version took 9.323 s before the change and 10.101 s after it. This comparison verifies manifest equivalence at fixture scale. Logs and receipts are under `/tmp/rfc-dual-phase3` on the qualification host.

Verification used private fixtures. At the official one-second start interval, 9,861 RFCXML requests plus two catalog requests require at least 2 h 44 min 22 s between the first and last dispatch. A full official bootstrap through publication and readiness remains unmeasured. [Cold-start measurement contract](decisions/0009-cold-rfc-bootstrap.md#900-second-gate)

## Dual-queue bootstrap implementation Phase 4

Sync seals each accepted TXT index while its RFCXML request can still be pending. The join matches the generation, starting catalog digest and RFC number. A later RFC can commit membership, evidence and coverage and free its slot while an earlier XML request is held. Both commits use the single corpus writer, and the existing manifest serialization determines output order. [Pipeline and recovery](ingestion.md#pipeline-and-recovery)

### Verification on 2026-11-24

- `cargo fetch --locked`, `scripts/phase0/check-rust.sh`, and all-feature Clippy and tests passed with Rust 1.100.0 and Cargo target directory `/tmp/rust/target`.
- The offline Phase 0 Compose probes passed on rootful and rootless Docker Engine 29.10.0, Compose 5.8.0, and Linux amd64.
- The rootless Phase 2 standard suite verified the XML outcome matrix, candidate-only reconciliation, original bytes and evidence ranges, and recovery after an injected membership transaction error. The 33-RFC resource fixture processed 4 MiB TXT bodies and an 8 MiB RFCXML response. It used three slots and two parser workers, with 48 MiB reserved for payloads, 32.0 MiB peak Sync RSS, and 152.6 MiB peak cgroup memory. The one-slot profile reserved 16 MiB for payloads. The default paced fixture recorded a minimum HTTPS start spacing of 1,000,909 µs.
- While the private fixture held RFC 100's XML response, PostgreSQL showed its sealed TXT index, RFC 101's committed membership, and the candidate still building. The HTTP fixture also recorded the newly admitted RFC 2119 request before RFC 100 was released.
- The rootless Phase 2 strict bulk and bulk bootstrap suites passed. Bulk bootstrap preserved the active generation and outbox across a parser panic, catalog drift and SIGTERM after early TXT sealing. Recovery pruned the unreferenced sealed index. The rootful Phase 3 suite passed publication, interrupted reconciliation, reader fencing and restore.
- The rootful Phase 6 standard and bulk bootstrap suites passed. The bulk daemon published its first fixture generation, delivered the authenticated outbox event, returned a successful `/ready`, and served original bytes over MCP revision `2026-07-28`.
- The rootful Phase 7 probes verified the hardened Compose deployment, worker saturation and reaping, and fail-closed behavior with simulated missing Landlock.
- The six-RFC fixed-clock comparison with `3d03dc7` matched all 3,847 manifest bytes, 32,113 accepted bytes, and 14 HTTPS starts. Both runs independently checked original bytes and evidence ranges. Collector wall time was 8.780 s on Phase 3 and 13.143 s on Phase 4 in single, unpaced trials during local qualification. Cumulative CAS installation time was 0.894 s and 6.493 s respectively. These timings characterize the local fixture runs.

Logs and fixture receipts are under `/tmp/rfc-dual-phase4` on the qualification host.

## Dual-queue bootstrap implementation Phase 5

Schema 8 binds new dual-source TXT matches to separate HTTPS and rsync observations. Schema 9 retains bounded restart checkpoints for verified TXT and successfully parsed RFCXML. Reuse preserves the original observation identities and timestamps. Known catalog drift invalidates the attempt's checkpoints, and readiness clears them atomically. Sync starts HTTPS requests at least one second apart by default and limits new rsync-only TXT to first publication. Public MCP continues to serve the existing `2026-07-28` wire schema. [Ingestion](ingestion.md#interrupted-reconciliation) · [Upgrade and rollback](deployment.md#initialize-or-upgrade)

### Verification on 2026-11-24

- The locked Rust gate and all-feature Clippy and tests passed with Rust 1.100.0 and Cargo artifacts under `/tmp/rust/target`.
- The offline Phase 0 probes passed on rootful and rootless Docker Engine 29.10.0, Compose 5.8.0, and Linux 7.0.0-44-generic amd64. Rootless storage, search, and MCP passed. Rootful daemon and confinement suites passed. The bulk daemon fixture delivered the authenticated publication event, reached `/ready`, and served the original bytes over MCP.
- The populated schema 7 upgrade and migration rerun preserved exact observation IDs, timestamps and manifest bytes. Guarded Serve reads confirmed the active and retained generations. A subsequent strict candidate reused all six legacy TXT proofs without a TXT HTTPS request.
- The rootful strict bulk and bulk bootstrap fixtures passed. The strict warm run reused 36 TXT proofs and reproduced the cold fixture manifest. Changing one staged TXT required one new byte comparison. The bootstrap fixture exercised rsync-only provenance, capped staging faults, promotion fencing and retained-generation rollback.
- The isolated rootful standard ingestion suite passed, including the 33-RFC resource fixture with 4 MiB TXT and an 8 MiB RFCXML response. The HTTPS timeout fixture reused five saved TXT proofs and made one TXT HTTPS request on retry. Earlier rootless runs exposed assertions that assumed no checkpoint reuse and a transient Docker exec timeout in the rsync cancellation poll.
- The isolated rootful publication and recovery suite passed after the concurrent rootless run timed out waiting for a fixture reader in the advisory-lock queue. The checkpoint probe covered crash boundaries, pinning, forced synchronous commits, both cache limits, expiry, catalog drift and corruption. A six-RFC retry reused five TXT proofs and one RFCXML capture, fetched the changed TXT again, recovered the missing XML, and recorded a fresh 404 for expired XML. The corruption case kept the suspect file for repair and preserved the published original bytes.
- The rootful destructive restore rehearsal passed after creating the required evidence directory under `/tmp`. It verified both readable generations, the active pointer at sequence 2, canonical blobs, pinned MCP reads and the restored runtime role boundaries.

Verification used disposable Compose projects and private upstream fixtures. Logs and native image receipts are under `/tmp/rfc-phase5-checks`. Official full-corpus startup through publication and readiness remains unmeasured.

## Dual-queue bootstrap implementation Phase 6

Sync reports aggregate progress every 60 seconds during an active generation. The terminal candidate report and the confirmed daemon publication record share the job and generation IDs. The operator workflow uses `--check-config`, then either starts the daemon or explicitly promotes a candidate created with `--phase2-reconcile --full`. [Fresh-stack runbook](deployment.md#initialize-fresh-volumes) · [Reconciliation progress](ingestion.md#reconciliation-progress)

### Reproduce the private cold-start trials

Use the preloaded images and Python prerequisites from the Phase 0 baseline above. Use a host that permits the disposable ext4 loop mount and disk sampling for the test mirror under `/tmp`. Supply the preloaded image prefix and a new evidence directory.

```sh
python3 -B scripts/bootstrap/baseline.py --phase6 --context default \
    --image-prefix "$IMAGE_PREFIX" --evidence /tmp/rfc-bootstrap-phase6
```

The runner creates two independent cold six-RFC stacks using the same bulk configuration, synthetic source contents and fixed source capture times. It checks the daemon job and authenticated delivery. On the manual stack, the private fixture driver calls the shared manual engine, and the Sync CLI performs the explicit sequence-fenced promotion. The runner checks sequence zero and an empty outbox after reconciliation, then the pending notification and serving readiness after promotion. The final comparison verifies identical manifest bytes, including relations and coverage. A separate strict TXT disagreement exercises the failure and retry path.

### Observed on 2026-11-24

The final cold trials ran on an 18-CPU amd64 KVM host with 34.2 GiB RAM, rootful Docker Engine 29.10.0, Compose 5.8.0, and cgroup v2 on Linux `7.0.0-44-generic`. A native image bundle was built from the Phase 6 Sync source, then the same images were used on rootful and rootless Docker. The cold fixtures used preloaded images and PostgreSQL 19.0.

| Six-RFC workflow | Ingestion wall (s) | T0 to published and `/ready` (s) | T0 to byte-exact MCP `get` (s) |
| --- | ---: | ---: | ---: |
| Daemon | 9.794 | 40.564 | 40.602 |
| Manual candidate and explicit promotion | 9.798 | 22.867 | 22.906 |

Both published the same manifest and original bytes at sequence 1, using eight HTTPS starts at least one second apart. Each recorded three XML captures, two 404s, one 410, 27,435 transferred TXT payload bytes, and 32,113 accepted bytes. The admitted-document and XML window peaks were three. The receipts include sampled disk allocations for PostgreSQL, the mirror, and staging, along with Sync and service memory peaks. An initial trial exposed Serve's expected inability to sample private mirror directories. The final trials sampled the same disposable mirror from the host and recorded no disk sampling errors.

The daemon job finished without retries and its authenticated notification was observed at 40.687 s after one attempt. The manual trial reached `ready` at sequence zero with an empty outbox and `/ready` still returning 503. Explicit promotion created one pending outbox entry and Serve read the newly active generation. The strict disagreement was observed at 19.879 s with a failed generation, a retry scheduled, no outbox entry, sequence zero and `/ready` returning 503. The two final success timings are single fixture observations taken while other rootless probes ran. Full-corpus timing and the 900-second gate remain Phase 8 work.

### Offline verification

- `cargo fetch --locked`, `scripts/phase0/check-rust.sh`, and `cargo clippy` and `cargo test` with `--workspace --all-targets --all-features --frozen` passed on Rust 1.100.0. Rust artifacts were under `/tmp/rust/target`.
- The preloaded Phase 0 Compose probes passed on both Docker engines. Rootless Phase 1 storage, Phase 2 ingestion, Phase 6 daemon and control, and Phase 7 production isolation passed. The standalone rootful Phase 6 `--bulk-bootstrap` probe passed, including the job, generation and publication-log assertions. The original timed runner also passed its six-RFC strict fixture and disagreement control.
- The first rootless Phase 3 run failed an assertion on the result of terminating a fixture reader's PostgreSQL session. The same suite passed on rootful Docker, including candidate-only sample rejection, publication, reader and GC fencing, restore, and checkpoint recovery.
- The native image receipt, exact probe invocations, logs and final timing receipts are under `/tmp/rfc-phase6-checks.JLVfUB8l`. The bundle was built from the working tree before the Sync commit was signed, so its revision field names the parent. The `cold-final/` timing receipts record the signed Sync commit and the same image IDs.

## Dual-queue bootstrap implementation Phase 7

The existing Compose gates cover configuration preflight, original-byte ingestion, request and queue bounds, failure recovery, authenticated publication, and service confinement. The local profiles add a 3,072-RFC cold bootstrap, populated historical upgrades, and a paced comparison with the original serial collector.

### Reproduce the local qualification

Use the preloaded native application and fixture images, PostgreSQL image, and Python dependencies from the earlier gates. Build the `sync` and `phase2-fixture` targets from signed revisions `e2e5a41` and `968673e` for the historical profiles. Use the matching Sync and ingestion-fixture tags under each historical prefix. The capped staging probes require a host that can make and mount disposable ext4 images with `sudo -n`.

Use a separate BuildKit builder for each checkout revision when building the comparison images on one host. With a shared builder, give each revision a separate Cargo target-cache ID and force the affected compilation stages to run. Changing the mount ID alone can reuse a previously built layer.

```sh
export RFC_E2E_PRELOADED=1 TMPDIR=/tmp CARGO_TARGET_DIR=/tmp/rust/target
evidence=$(mktemp -d /tmp/rfc-dual-phase7.XXXXXXXX)

cargo fetch --locked
scripts/phase0/check-rust.sh
cargo clippy --workspace --all-targets --all-features --frozen -- -D warnings
cargo test --workspace --all-features --frozen
python3 -B scripts/phase8/http-smoke.py
actionlint
docker compose --env-file deploy/compose.env.example config --quiet
RFC_SYNC_RSYNC_STAGE_DIR="$evidence/render-stage" docker compose -f compose.yml \
    -f deploy/compose.bulk-rsync.yml --env-file deploy/compose.env.example config --quiet

for context in rootless default; do
    python3 -B scripts/phase0/integration.py --context "$context" --project "$IMAGE_PREFIX"
    python3 -B scripts/phase7/integration.py --context "$context" --image-prefix "$IMAGE_PREFIX"
done
for phase in 1 2 6; do
    python3 -B "scripts/phase${phase}/integration.py" --context rootless --image-prefix "$IMAGE_PREFIX"
done
python3 -B scripts/phase3/integration.py --context default --image-prefix "$IMAGE_PREFIX"
python3 -B scripts/phase2/integration.py --context default --image-prefix "$IMAGE_PREFIX" --bulk
python3 -B scripts/phase2/integration.py --context default --image-prefix "$IMAGE_PREFIX" --bulk-bootstrap
python3 -B scripts/phase2/integration.py --context default --image-prefix "$IMAGE_PREFIX" \
    --upgrade-from "$SCHEMA6_PREFIX"
python3 -B scripts/phase2/integration.py --context default --image-prefix "$IMAGE_PREFIX" \
    --upgrade-from-schema7 "$SCHEMA7_PREFIX"
python3 -B scripts/phase6/integration.py --context default --image-prefix "$IMAGE_PREFIX" --bulk-bootstrap
python3 -B scripts/bootstrap/baseline.py --phase6 --context default --image-prefix "$IMAGE_PREFIX" \
    --evidence "$evidence/cold"
python3 -B scripts/bootstrap/baseline.py --phase7-scale --context default --image-prefix "$IMAGE_PREFIX" \
    --evidence "$evidence/scale"
python3 -B scripts/phase2/integration.py --context default --image-prefix "$IMAGE_PREFIX" \
    --benchmark 96 --repeats 3 --serial-image-prefix "$SCHEMA6_PREFIX" --receipt "$evidence/benchmark.json"
```

The scale profile accelerates requests inside the isolated fixture and preserves production TOML validation. The serial comparison uses the one-second request-start interval for all three profiles and ends at a validated candidate. Retain the scale and benchmark receipts separately when evaluating the Phase 8 first-publication objective.

### Private 3,072-RFC bootstrap on 2026-11-24

The preloaded rootful Compose stack published at sequence 1. The collector finished in 639.409 s, `/ready` responded after 687.992 s, and the byte-exact MCP `get` completed at 688.037 s from initialization. Authenticated notification delivery was observed at 688.792 s. The same host ran other disposable qualification workloads during this trial.

One rsync session transferred 3,072 TXT originals totaling 97,261,467 bytes. The fixture recorded zero TXT HTTPS requests and 3,074 total HTTPS starts at an observed 4.81 starts/s. RFCXML returned 1,025 captures, 2,046 HTTP 404s, and one HTTP 410. Every selected RFC had the expected original and XML association. The read-only verifier rehashed 4,098 blobs and checked 3,155,147 ranges and line starts. The queue peaked at three documents with 48 MiB reserved for raw bodies and two in-flight HTTPS requests. Peak Sync cgroup memory was 313.2 MiB at candidate completion. The sampled staging, mirror, and PostgreSQL peaks were 94.6 MiB, 100.1 MiB, and 184.0 MiB respectively.

The accelerated trial measures only the private fixture. The official HTTPS schedule and the full-corpus 900-second gate remain Phase 8 work.

### Offline regression on 2026-11-24

- The host used native amd64, 18 vCPUs, 34.2 GiB RAM, cgroup v2, Docker Engine 29.10.0 in both contexts, Compose 5.8.0, and Rust 1.100.0. Locked Cargo checks, all-feature Clippy and tests, 258 seeded HTTP mutations, workflow lint, and both production Compose renders passed.
- Offline Phase 0 and Phase 7 confinement passed on both engines with rebuilt stock Sync image `sha256:4aad68653aec90a555cea17b17af285bbda621a23f340bc4fdfe76975db956c6`. An earlier stock build reused historical Cargo artifacts and failed the schema check. A separate target cache and forced compilation resolved the mismatch. Rootless Phase 1 storage, Phase 2 ingestion, and Phase 6 control passed. Rootful Phase 3 verified publication, retained readers, recovery, checkpoint expiry and corruption, GC, and restore.
- The ingestion gate measured 1,000,814 µs minimum request-start spacing. Its 33-RFC resource case staged 128 MiB, used 128.004 MiB of scratch, and peaked at 152.3 MiB of Sync cgroup memory. The writer-gated run filled three XML slots with 48 MiB reserved, kept further XML requests waiting, and reproduced the control manifest. The first attempt hit the Sync role's advisory-lock permission boundary. The test now acquires its lock inside a restricted trigger in the disposable database, using the existing runtime grants.
- The rebuilt fixture CLI left the six-RFC manual candidate at `ready` with sequence zero, an empty outbox, and `/ready` returning 503. Explicit promotion then served the exact original bytes and matched the daemon's manifest byte for byte. The daemon delivered its authenticated notification. The strict TXT disagreement control kept sequence zero and scheduled a retry.
- Rootful strict bulk and bulk bootstrap passed. The fault cases included a mid-transfer rsync disconnect, invalid staged names, unselected files, empty and oversized TXT, binary signatures, exhausted staging bytes and inodes, parser panic, SIGTERM, and catalog drift. Releasing rsync and RFCXML on different schedules reproduced the same manifest. Rollback restored the first generation and its byte-exact reads.
- Populated schema 6 and 7 stores migrated to schema 9 twice. Both preserved legacy observation IDs, timestamps, manifest bytes, and guarded reads of published and retained generations. An unchanged run reused all six legacy TXT proofs. A changed RFC with differing source bytes was rejected. Once both sources agreed, Sync recorded a new paired rsync and HTTPS proof and reused the other five legacy proofs.

### Paced 96-RFC comparison on 2026-11-24

Three cold candidates per profile used identical synthetic bytes, request delays, host limits, and one-second start pacing. The historical collector used revision `e2e5a41`, schema 6, and its pinned Rust 1.99.1. Both current profiles used schema 9 and Rust 1.100.0. Other qualification workloads ran on the host during some trials.

| Profile | Collector wall trials (s) | Median wall (s) | RFCs/s at median | Median CPU (s) | Peak Sync cgroup memory (MiB) | Max PostgreSQL / mirror allocation (MiB) |
|---|---:|---:|---:|---:|---:|---:|
| Historical serial | 322.338, 269.029, 305.979 | 305.979 | 0.314 | 0.486 | 12.04 | 66.78 / 3.40 |
| Current one-slot | 325.807, 248.832, 261.883 | 261.883 | 0.367 | 0.634 | 8.05 | 67.16 / 3.40 |
| Current pipelined | 205.206, 211.341, 195.711 | 205.206 | 0.468 | 0.625 | 9.62 | 67.18 / 3.40 |

All nine runs made 194 HTTPS starts and accepted 2,935,483 bytes. The shortest start interval was 1,000,208 µs. The current one-slot and pipelined profiles reserved 16 MiB and 48 MiB of raw payload capacity respectively. The read-only verifier validated each manifest. The two current profiles produced byte-identical manifests. Across both schemas, the comparison matched RFC membership, originals, byte ranges, relation evidence, and coverage.

The receipts and logs are under `/tmp/rfc-dual-phase7.peGcsqOy` on the qualification host. `benchmark.json` holds the nine runs and their image IDs. `scale/summary.json` and `cold-cli/summary.json` hold the cold publication evidence. `compose-results.txt` and `forced-image.log` record the probe exit statuses and the final image identities.

## Dual-queue bootstrap implementation Phase 8

Phase 8 adds cold and incremental trials to the private Compose benchmark, a six-RFC paced CI case, an offline image-import probe, and a schema 9 configuration rollback rehearsal. The production defaults remain strict batched TXT verification and at least one second between HTTPS starts. Persistent bulk with `rsync_bootstrap` is an opt-in for operators who accept rsync-only TXT evidence on first publication. [Settings and reproduction commands](ingestion.md#bootstrap-qualification) · [Strict rollback](deployment.md#return-to-strict-batched-ingestion)

### Qualification environment

The qualification host was an amd64 KVM guest on an AMD EPYC 4585PX with 18 vCPUs and 34.2 GiB RAM. It ran Linux `7.0.0-44-generic`, Docker 29.10.0 in both contexts, Compose 5.8.0, overlayfs, cgroup v2, PostgreSQL 19.0, and Rust 1.100.0 for the current native images. Timed trials used the rootful context and the preloaded `rfc-dual-phase7-rebuilt` image set. Each receipt records exact image IDs and the observed service CPU and memory limits. The initial quick run and cold pilot recorded source base `35c6523` with benchmark changes in the working tree. The definitive full suite used `eb8cdd9` plus the source-policy probe correction in the working tree. Image inspection and fixture binary extraction took 5.557 s before the full suite.

### Full-size private fixture

The three cold trials initialized fresh PostgreSQL, mirror and ext4 staging storage before publishing all 9,861 selected TXT originals. All reached sequence 1, returned HTTP 200 on `/ready`, and served a byte-exact RFC 2119 over HTTPS at MCP revision `2026-07-28`. The incremental passes retained sequence 1 for readers during ingestion and published sequence 2. Each reused 9,851 TXT proofs, obtained ten new dual-source matches, and verified the changed synthetic original under the existing source policy. All six authenticated notifications delivered on the first attempt. The cold manifests reproduced exactly across the three pairs and the pilot.

| Workflow completion (seconds) | Trial 1 | Trial 2 | Trial 3 | p50 | p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Cold through MCP read | 1,364.022 | 1,313.921 | 1,339.594 | 1,339.594 | 1,364.022 |
| Incremental through changed-original verification | 584.257 | 462.585 | 460.715 | 462.585 | 584.257 |

The p95 is the nearest-rank estimate, which equals the maximum with three samples. At the median, the workflows processed 7.361 RFCs/s cold and 21.317 RFCs/s incrementally. Cold collector wall time ranged from 1,283.691 to 1,333.668 s. The candidate-to-publication log interval ranged from 15.919 to 18.789 s. The cold medians for rsync, blob installation, database work and XML requests were 117.126, 587.070, 580.527 and 142.287 s respectively. These cumulative stage spans overlap. Blob installation and database work accounted for the largest measured service times as the three-slot queue filled. The median incremental collector took 460.005 s, including 1.308 s for rsync, 342.383 s for blob installation, and 104.010 s for database work.

Each leg attempted 9,891 XML requests and sent 71,978,002 XML response body bytes. Each recorded 3,313 valid captures, including ten recovered retries, alongside 6,477 HTTP 404s, 51 HTTP 410s, ten malformed captures and ten exhausted retries. The median observed XML arrival rate was 7.537 starts/s cold and 21.568 starts/s incremental. Queue occupancy peaked at three documents and 48 MiB of reserved raw buffers. Median cumulative queue waits were 2,188.789 s cold and 675.354 s incremental.

Cold Sync used 44.163–45.005 process and child CPU s, with a maximum process RSS of 24.281 MiB and a maximum container memory peak of 1,145.867 MiB. Sync's cgroup consumed 35.262–38.217 additional CPU s during each incremental workflow. From cold start through incremental completion the process and container peaks reached 40.504 and 1,163.309 MiB. Cold sampled disk peaks reached 502.71 MiB for PostgreSQL, 407.11 MiB for the canonical mirror, and 323.56 MiB for bulk staging. The incremental peaks were 519.54, 407.49, and 323.60 MiB. Each cold verifier checked 13,185 blobs and 4,919,686 ranges and line starts. Each incremental verifier checked 13,195 blobs, 4,920,976 ranges and line starts, and both readable manifests.

### Paced 96-RFC comparison

Both current profiles used identical fixture bytes, the one-second HTTPS start interval, and fresh data. The strict batched profile made 194 HTTPS starts per trial. Bulk bootstrap made 98 by using rsync-only TXT evidence at sequence zero. The shortest observed spacing was 1,000,257 µs. Each run delivered the publication notification and each profile reproduced its manifest across its three trials.

| Current profile | Cold through MCP read (seconds) | p50 | p95 | Median collector wall (seconds) |
| --- | --- | ---: | ---: | ---: |
| Strict batched | 221.123, 207.513, 213.095 | 213.095 | 221.123 | 196.307 |
| Persistent bulk bootstrap | 119.504, 116.681, 119.914 | 119.504 | 119.914 | 100.960 |

The separate `scripts/phase2/integration.py --benchmark 96 --repeats 3 --serial-image-prefix rfc-p7-e2e5a41` comparison timed the historical and current collectors through candidate validation. The historical build used schema 6 and the pinned Rust 1.99.1 toolchain. The current profiles used schema 9. All nine runs made 194 HTTPS starts, read 2,935,483 HTTPS payload bytes, and passed the content and manifest verification. The minimum start spacing was 1,000,239 µs.

| Candidate collector | Collector wall trials (seconds) | p50 | p95 |
| --- | --- | ---: | ---: |
| Historical serial | 260.330, 254.870, 269.679 | 260.330 | 269.679 |
| Current one-slot | 249.622, 250.827, 242.348 | 249.622 | 250.827 |
| Current pipeline | 196.199, 195.754, 197.194 | 196.199 | 197.194 |

### Production feasibility

For the 9,861-RFC planning case, persistent bulk TXT still leaves 9,863 HTTPS starts for RFCXML and the two catalog captures. The one-second production interval imposes a 9,862-second floor from the first to the last start, or 2 h 44 min 22 s. Strict cold TXT verification takes 19,724 starts with a 19,723-second floor, or 5 h 28 min 43 s. Reserving 90 seconds each for initialization and publication leaves 720 seconds and requires approximately 13.7 or 27.4 starts per second, respectively, before retries. The production objective is infeasible at current pacing. [Timing contract](decisions/0009-cold-rfc-bootstrap.md)

### Observed checks

- The six-RFC paced quick profile reached sequence 1 and a byte-exact HTTPS MCP read at 30.809 s. It made 14 HTTPS starts, with minimum start spacing of 1,000,649 µs. Its six XML attempts delivered 662 response body bytes and the publication notification delivered on the first attempt. A local invocation of the `bootstrap-quick` case through the CI runner also passed and wrote the summary that the workflow uploads.
- The full-size pilot published and passed cold verification in 1,364.218 s. Its incremental pass published sequence 2, then the probe requested public original bytes from a metadata-only synthetic RFC and received `source_policy_restricted`. The definitive suite used the corrected policy-aware probe above.
- The strict rollback rehearsal preserved sequence 1, the incumbent MCP read and one delivered outbox entry through a deliberate TXT disagreement. After the fixture sources agreed, the retry obtained six matching HTTPS proofs and published sequence 2 with a new delivered outbox entry. The verifier checked both readable manifests and the unchanged historical proof IDs.
- The cold image-cache probe exported 174,190,592 bytes in 4.981 s and imported the checksum-verified archive into an empty image store in 20.072 s. Isolated backend and daemon startup took 0.356 s and warm image-ID inspection took 0.081 s. An early run exposed Docker auto-detecting the host containerd socket. The successful run used a dedicated temporary containerd backend. Registry pulls remain unmeasured.

### Offline verification

- `cargo fetch --locked`, `scripts/phase0/check-rust.sh`, and frozen all-feature workspace Clippy and tests passed with Cargo artifacts under `/tmp/rust/target`. The HTTP smoke passed 258 seeded mutations. Workflow lint and the bind-backed, bulk-stage, and Docker-managed mirror Compose renders passed. The Docker-managed render retained the service-specific mirror access modes.
- `python3 -B scripts/phase0/integration.py --context CONTEXT --project rfc-dual-phase7-rebuilt --skip-build` and the Phase 7 integration script passed in both `default` and `rootless`. Phases 1–5 passed on `default` using `python3 -B scripts/phaseN/integration.py --context default --image-prefix rfc-dual-phase7-rebuilt`. A build of the Phase 4 fixture hit an empty BuildKit dependency cache. The probe passed with the existing schema 9 search fixture, image `sha256:2245c322aea18a6646bd96223890bc5d7bc170a23fd5bfe7489df88f344dc4e9`.
- The standard rootful Phase 6 run timed out waiting for its post-restart outbox to drain. The same suite passed on `rootless`, covering authenticated control, crash recovery, and scheduled reconciliation. The rootful Phase 2 and Phase 6 `--bulk-bootstrap` runs passed, including fault cases and authenticated first-publication delivery.
- `python3 -B scripts/phase8/integration.py --context default --image-prefix rfc-dual-phase7-rebuilt --evidence "$evidence/restore"` passed the destructive restore. The restored pointer was `2|2` and both published and retained generations were readable. The verifier checked 16 canonical blobs, 794 ranges and line starts, and three manifests. Public compatibility checks passed over HTTPS at MCP revision `2026-07-28`.

### Files and evidence

- `scripts/bootstrap/` contains the added benchmark profiles, image-cache timing, and shared initialization. `scripts/phase2/endpoint.py` generates private per-RFC HTTP timing and outcome receipts. The Docker CI workflows and runner add the paced quick case to native amd64.
- `deploy/` and the README, ingestion, deployment and storage guides document the recognized configurations, first-publication checks, and backup or rollback procedures. The offline evidence directory is `/tmp/rfc-dual-phase8.kNsyYHym` on the qualification host. It contains `full-final/summary.json`, `paced/summary.json`, `serial.json`, `rollback-final/summary.json`, `image-cache-final/image-cache.json`, `restore/restore.json`, and the individual command logs and exit statuses.

## Contributor and security guidance

- On 2026-11-24, `scripts/phase0/check-rust.sh` passed with the pinned Rust toolchain and the existing locked dependency cache. The gate covered formatting, the frozen build, Clippy, workspace and documentation tests, documentation warnings, and the Phase 0 MCP wire probe. Cargo artifacts used `/tmp/rust/target`.
- Checked the guide links and anchors, shell example syntax, and referenced repository paths. The Codex Security resolver discovered the root policy and applied it to the repository root, `apps/`, and `crates/`.
- This documentation change used the offline gate. Runtime Compose probes apply when runtime dependencies, images, or isolation change.

## HTTPS-first RFC synchronization Phase 0

The baseline is `376fdc65c37c331ea433ebdb57ef70e7afbfdfbe` with PostgreSQL
schema 9 and ingestion TOML schema 1. The future collector uses HTTPS for
normal acquisition and mandatory rsync checksum audits for required TXT.
The first publication under that policy needs eligible HTTPS and audit
evidence for every required TXT. The new ADR records how to handle old
proofs, checkpoints, configuration and schema rollback.
[HTTPS-first decision](decisions/0010-https-first-rfc-synchronization.md)

<a id="current-execution-paths"></a>

### Baseline execution paths

| Area | Baseline behavior and source |
| --- | --- |
| Entry points and coordination | Sync without arguments loads config once, takes scheduler leadership (advisory lock `-3`), and queues startup work. The daemon schedules a daily full reconcile and an hourly catalog change check. One-shot `--phase2-reconcile --full\|--sample` calls the same collector. The daemon, manual execution, promotion and recovery share the corpus coordinator lock (`-1`). [CLI](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/crates/sync/src/main.rs) · [Daemon](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/crates/sync/src/daemon.rs) · [Coordinator](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/crates/sync/src/lib.rs) |
| Feed hints and notifications | Feed polls RSS or Atom with conditional validators and a nominal 900 s interval, using its own HTTPS client and backoff. Private HMAC control messages carry stable event identity, observation digest, time and reason. Sync records event IDs and coalesces jobs under the queue transaction lock (`-4`). Serve receives generation, sequence and manifest hints via a separate authenticated link. [Feed](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/apps/src/feed.rs) · [Schemas](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/apps/src/control/mod.rs) · [Wire and authentication](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/apps/src/control/wire.rs) |
| Selection and acquisition | Sync selects from its starting HTTPS catalog, stages TXT through rsync, and starts bounded RFCXML lookahead. Config v1 selects batched or persistent staging and eligible TXT proof. The Sync start gate covers catalog, TXT, RFCXML and retries. Parse and durable installation precede TXT sealing, and classified RFCXML is joined by RFC identity for membership. [Config](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/crates/sync/src/config.rs) · [Upstream](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/crates/sync/src/upstream.rs) · [Bulk](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/crates/sync/src/bulk.rs) · [Pipeline](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/crates/sync/src/pipeline.rs) · [Ingest](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/crates/sync/src/ingest.rs) |
| Bytes, checkpoints and recovery | TXT parsing preserves original bytes and indexes byte ranges, including bytes mode for NUL-bearing originals. Catalog and RFCXML parsing apply separate outcome and coverage rules. Bounded restart checkpoints pin original observations and bind to catalog digest, scope, policy, sequence and parser, index and registry versions. Recovery reclaims abandoned candidate work and honors retained readers. [TXT](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/crates/sync/src/text.rs) · [XML](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/crates/sync/src/xml.rs) · [Checkpoints](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/crates/sync/src/checkpoint.rs) · [Recovery](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/crates/sync/src/recovery.rs) |
| Readiness and publication | Ending catalog equality and candidate validation precede manifest freeze. Manual full reconcile stops at `ready`. Explicit publish or daemon promotion verifies the sequence and commits the active pointer and outbox together. Serve checks the active generation on `/ready` and reads through generation guards. [Publication](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/crates/sync/src/publication.rs) · [Serve routes](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/apps/src/public.rs) |

The [migration runner](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/migrations/migrate.sql) holds advisory lock
`-2` and executes as the schema owner. Migrations 0001–0006 cover storage,
ingestion, publication, search, reviewed pagination and control. Migration
0007 records rsync provenance and guards promotion of rsync-only proofs.
Migration 0008 guards the pairing of byte-matched HTTPS and rsync
observations. Migration 0009 adds bounded ingestion checkpoints and their
blob references. [Migration inventory](https://github.com/PublicData-stream/rfc-mcp-docker/tree/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/migrations) ·
[Storage schema check](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/crates/storage/src/postgres.rs)

[Production Compose](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/compose.yml) requires a read-only Sync config file
mount. The [schema 9 bulk overlay](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/deploy/compose.bulk-rsync.yml) adds a private
writable staging bind to Sync. The [runtime image targets](https://github.com/PublicData-stream/rfc-mcp-docker/blob/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/Dockerfile)
use the default Rust features. The `phase6-fixture` target builds separate
Sync and Feed binaries with fixture features. Sync's fixture features
include the private origin and pacing controls used by the benchmark.
The [deployment examples](https://github.com/PublicData-stream/rfc-mcp-docker/tree/376fdc65c37c331ea433ebdb57ef70e7afbfdfbe/deploy) describe the baseline v1 config and
service-scoped secrets.

### Paced private baseline on 2026-11-24

Six cold trials ran serially on an amd64 KVM guest with 18 vCPUs and
34.2 GiB RAM, Linux `7.0.0-44-generic`, rootful Docker `29.10.0`, Compose
`5.8.0`, and PostgreSQL `19.0`. Sync used 2 CPUs, 2 GiB RAM, and 512 MiB
scratch. The preloaded stock Sync image was
`sha256:4aad68653aec90a555cea17b17af285bbda621a23f340bc4fdfe76975db956c6`.
The control fixture image was
`sha256:c2990a19b6d5c0ea0909a84f718e71eb5bb46619b4a3e7d794da61c4c83497b6`.
The runtime source inputs matched `35c6523` by Git diff, and the image
IDs matched the original build and qualification receipts. Image checks
and fixture binary extraction took 3.734 s outside T0–T1. Legacy bulk
staging setup took 0.308, 0.327 and 2.874 s before T0.

The fixture used the same 96 RFCs and source bytes across all six trials.
`--check-config` reported v1 defaults for strict batched `dual_source` and
a v1 file for persistent bulk `rsync_bootstrap`. Both reported two
in-flight HTTPS permits, 1,000 ms start spacing, three pending documents,
one parser worker, a 30 s HTTPS timeout and up to three RFCXML attempts.
Strict batched required 136 MiB of scratch and 1,080 MiB of memory in
preflight. Legacy bulk required 8 MiB of scratch and 952 MiB of memory,
plus a separate capped staging filesystem.

| Profile | Trial | Collector (s) | Published observed (s) | Ready observed (s) | T1 MCP read (s) | Outbox delivered (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Strict batched | 1 | 196.699 | 213.537 | 213.635 | 213.675 | 213.751 |
| Strict batched | 2 | 201.268 | 224.495 | 224.591 | 224.637 | 225.053 |
| Strict batched | 3 | 197.299 | 218.911 | 219.026 | 219.066 | 219.806 |
| Legacy bulk | 1 | 103.795 | 115.732 | 115.832 | 115.870 | 115.949 |
| Legacy bulk | 2 | 103.527 | 119.752 | 119.925 | 120.035 | 120.236 |
| Legacy bulk | 3 | 100.450 | 120.225 | 120.323 | 120.362 | 120.441 |

The collector column measures reconciliation wall time. The other columns
measure from fresh-volume initialization. Each trial published all 96 RFCs
at sequence 1, passed loopback `/ready`, served the exact RFC 2119 bytes
over HTTPS at MCP revision `2026-07-28`, and delivered its authenticated
outbox event. The database publication timestamps and observed milestones
are in the receipts. Manifests reproduced within each policy. Strict's
T1 median and worst were 219.066 and 224.637 s. Legacy bulk's were 120.035
and 120.362 s.

| Measurement | Strict batched | Legacy bulk |
| --- | ---: | ---: |
| HTTPS starts per trial (catalog / TXT / RFCXML) | 194 (2 / 96 / 96) | 98 (2 / 0 / 96) |
| Minimum HTTPS start spacing (µs) | 1,000,243 | 1,000,284 |
| Peak in-flight HTTPS | 2 | 2 |
| HTTPS payload bytes per trial | 2,935,483 | 48,928 |
| Rsync sessions per trial | 3 | 1 |
| Rsync transferred TXT files and payload bytes per trial | 96 / 2,886,555 | 96 / 2,886,555 |
| Peak validated staging inventory bytes | 1,127,680 | 2,886,555 |
| Median durably sealed TXT per collector second | 0.487 | 0.927 |
| Median cumulative catalog / TXT HTTPS / RFCXML HTTPS spans (s) | 2.406 / 63.632 / 115.316 | 2.406 / 0.000 / 115.318 |
| Median cumulative rsync / parse / CAS install spans (s) | 0.935 / 0.021 / 27.379 | 1.251 / 0.020 / 26.389 |
| Median cumulative database / candidate validation / queue spans (s) | 5.557 / 0.007 / 607.220 | 9.491 / 0.009 / 152.491 |
| Mean DB span latency by trial (ms) | 24.163 / 60.814 / 19.034 | 31.569 / 73.362 / 41.267 |
| Peak Sync process and child CPU (s) / RSS (MiB) | 0.733 / 12.414 | 0.633 / 12.242 |
| Peak Sync cgroup CPU (s) / memory (MiB) | 1.707 / 15.668 | 0.669 / 17.277 |
| Peak scratch / bulk staging allocation (MiB) | 1.098 / inapplicable | unreported / 2.980 |
| Sampled mirror / PostgreSQL allocation peaks (MiB) | 3.402 / 67.188 | 3.402 / 66.898 |

Each trial classified 33 RFCXML captures, 62 HTTP 404s and one HTTP 410.
Admission and XML lookahead both peaked at three, with 48 MiB reserved
for raw bodies. The paced strict case spent about 196–201 s in the
collector, consistent with its 194 starts at the one-second floor. Stage
spans can overlap. The DB latency is mean elapsed time across 230
instrumented application operations per trial. PostgreSQL-only commit
timing is outside this baseline. The receipts include individual setup
phases, fixture and manifest digests, and per-service cgroup maxima.

### Archived full-size capacity

The archived receipt records source base
`eb8cdd96de6178502eac40459f5a6df5c80c8bd5` with a working-tree probe
correction. It used the same preloaded image IDs on rootful Docker with
fixture-only acceleration. Its three 9,861-RFC legacy bulk cold trials reached
sequence 1 and a byte-exact MCP read in 1,364.022, 1,313.921 and 1,339.594 s.
The median was 1,339.594 s and the worst was 1,364.022 s. The corresponding
incremental trials changed ten RFCs, verified sequence 2, and completed
in 584.257, 462.585 and 460.715 s. Their median was 462.585 s and the worst
was 584.257 s. These are historical capacity measurements for the legacy
policy. Phase 8 of the HTTPS-first plan owns full-size qualification of
the replacement. [Archived dual-queue results](#full-size-private-fixture)

### Other Phase 0 observations

- A one-shot stock Sync service ran `--check-config` with the example
  file mounted read-only by Compose and networking disabled. It
  reported source `file`, the same strict v1 values as the timed
  default profile, and the 2 GiB cgroup limit.
- Host rsync was `3.4.1` (protocol 32). The packaged Alpine client was
  `3.5.2` (protocol 33), with checksum choices xxh128, xxh3, xxh64, MD5
  and MD4 plus `none`. Both advertised `--list-only`, `--checksum` and
  `--checksum-choice`. The packaged binary listed both files in a private
  daemon module. The first dry run skipped the module directory. With an
  explicit two-file list, `--dry-run --checksum --checksum-choice=auto`
  reported only the changed RFC despite matching sizes and mtimes, and
  preserved both local files. The trial establishes local compatibility.
  RFC Editor's rsync version, negotiated checksum, and availability of an
  equivalent RFCXML module remain unverified. All RFC acquisition in
  Phase 0 used private fixtures.
- The six-RFC manual and daemon rehearsal produced identical manifest
  bytes. The daemon reached T1 at 21.113 s and delivered the notification at
  21.524 s. Manual reconciliation reached a ready candidate at 35.307 s
  with sequence zero, `/ready` 503, and an empty outbox. Explicit promotion
  reached T1 at 36.586 s with one pending notification. The strict
  disagreement control failed at sequence zero without an outbox entry.
- The schema 9 strict rollback rehearsal kept sequence 1 ready and
  byte-readable through a deliberate TXT disagreement. After the
  fixture sources agreed, the daemon verified all six HTTPS TXT matches,
  published sequence 2, and delivered a new notification. Both manifests
  remained readable and the historical TXT observation IDs matched the
  pre-rollback snapshot.
- The Phase 0 Compose probes passed on rootful and rootless Docker. They
  exercised the packaged runtime images, MCP wire behavior, exact rsync
  transfer, TLS and PostgreSQL roles, and ripgrep with Landlock and
  seccomp. The cached locked dependency check and offline Rust gate
  passed, including formatting, frozen builds, Clippy, workspace and
  documentation tests, and the local MCP wire probe.

The host-local receipts and logs are under
`/tmp/rfc-https-first-phase0.Rd25Kx0h`. The paced summary, parity and
rollback summaries, image identities, stock config check, and both
rsync attempts are saved there.

### Reproduce the private checks

Use a verified native image set and a host that supports disposable ext4
staging. Run the timed trials serially. The existing harness names refer
to phases of the dual-queue implementation.

```sh
export TMPDIR=/tmp CARGO_TARGET_DIR=/tmp/rust/target RFC_E2E_PRELOADED=1
evidence=$(mktemp -d /tmp/rfc-https-first-phase0.XXXXXXXX)
image_prefix=rfc-dual-phase7-rebuilt

python3 -B scripts/bootstrap/baseline.py --phase8 paced --context default \
    --image-prefix "$image_prefix" --evidence "$evidence/paced"
python3 -B scripts/bootstrap/baseline.py --phase6 --context default \
    --image-prefix "$image_prefix" --evidence "$evidence/parity"
python3 -B scripts/bootstrap/baseline.py --phase8 rollback --context default \
    --image-prefix "$image_prefix" --evidence "$evidence/rollback"
for context in default rootless; do
    python3 -B scripts/phase0/integration.py --context "$context" \
        --project "$image_prefix" --skip-build
done
cargo fetch --locked --offline
scripts/phase0/check-rust.sh
```

## HTTPS-first RFC synchronization Phase 1

The Sync runtime accepts ingestion TOML schema 2 and runs shared
discovery for manual reconciliation, daemon startup, scheduled work,
and Feed hints. It keeps PostgreSQL schema 9 and the incumbent
publication. A sealed selection can supply the later HTTPS queues.
New candidate publication stays gated. [Configuration and discovery](ingestion.md) ·
[Rollout decision](decisions/0010-https-first-rfc-synchronization.md#phase-1-rollout)

Discovery uses the original opening and ending HTTPS catalog captures,
a bounded list-only inventory from packaged rsync 3.5.2, and streamed
BLAKE3 verification of selected canonical TXT. The Feed control
payload retains its existing event identity and digest. Audit and
publication evidence are delivered in later phases.

### Verification on 2026-11-24

- The offline Rust gate passed, including the MCP wire probe. All-feature
  Clippy and tests passed. The separate Phase 2 and Phase 3 fixture-feature
  Clippy passes also passed.
- The Phase 0 Compose runtime probes passed serially on the rootful and
  rootless engines. They exercised rsync, TLS verification, PostgreSQL
  authorization, and the Landlock and seccomp restrictions. The checked
  images were built on rootless Docker and copied to the rootful engine.
- The disposable minikube test passed on Kubernetes 1.37.0 with the
  rootless Docker driver and containerd. The stock Sync image ran as UID
  10002 and rejected a write to its ConfigMap. The mounted file supplied
  schema 2, and `--check-config` observed a 2 GiB cgroup limit and
  512 MiB scratch. The profile and its temporary files were removed.
  Rootful image building and the first minikube start encountered a
  missing default `docker0` bridge. The rootless setup resolved both.
- The private discovery suite passed on both Compose engines. Manual and
  daemon reports sealed the same cold selection. Completed cold and warm
  runs recorded two catalog HTTPS starts with minimum spacing above
  one second and zero HTTPS TXT or RFCXML requests. Tests covered missing
  sources, Feed hints before catalog and mirror, duplicate hints, a
  frozen startup snapshot, catalog drift, malformed inventory, deadline
  and SIGTERM cleanup, and corrupt canonical TXT. The same-size,
  same-mtime change left the inventory digest unchanged and the
  separate checksum dry run detected the changed bytes.
- The populated fixture kept its candidate count, active sequence, source
  observations, and outbox through discovery. The stock CLI rejected
  promotion of an old ready candidate. The incumbent stayed ready and
  served exact RFC 2119 bytes. Explicit rollback then reactivated the
  retained generation and served the same bytes at the next sequence.
  The initial rootless probe collided with the daemon's fixed IP when
  testing invalid config. Executing the extra process inside the daemon
  container resolved it. The first rootful run timed out polling for the
  rsync child. The isolated rerun passed with a fixture-side signal.
- The targeted Phase 7 config-only probes passed on both engines.
  They verified v2 defaults and migration errors, denied undersized
  resources, and confirmed the mandatory Sync-only read-only bind in
  the production Compose configuration and a one-shot container.
  A broader rootless Phase 7 attempt timed out in the historical
  fixture digest helper. The broader rootful attempt passed its
  isolated preflight before reaching a stale v1 assertion, which
  was corrected along with the targeted probe.

All RFC requests in these checks used private fixtures. The production
upstream inventory and the cold-start timing target remain to be
qualified in the later phases.

To repeat the targeted Compose checks with matching local test images,
set `RFC_E2E_PRELOADED=1` and use their common image prefix.

```sh
python3 -B scripts/phase0/integration.py --context rootless --project "$prefix" --skip-build
python3 -B scripts/https-discovery/integration.py --context rootless --image-prefix "$prefix"
python3 -B scripts/phase7/integration.py --config-only --context rootless --image-prefix "$prefix"
```

Run the same commands with context `default` on a rootful engine.

## HTTPS-first RFC synchronization Phase 2

Manual and daemon reconciliation run independent bounded HTTPS TXT and
RFCXML acquisition through one deployment lease. Feed polls through
Sync's authenticated broker. Completed runs seal originals and
classifications in a private disk spool and confirm the ending catalog.
The spool is removed after each run. PostgreSQL stays at schema 9 and
new publication remains gated. [Acquisition](ingestion.md#run-acquisition) ·
[Shadow runbook](deployment.md#https-first-phase-3-shadow-runbook)

### Offline verification on 2026-11-25

- The frozen workspace gate passed, including the MCP wire probe. Frozen
  all-feature Clippy and tests passed. The scheduler test exercised lane
  rotation and cancellation, and the operator test exercised attachment
  and a single queued different scope.
- Phase 0 Compose passed on both Docker engines. It exercised PostgreSQL
  authorization, exact rsync, checked TLS, MCP, and Landlock and seccomp
  confinement. The config-only probes passed spool ownership and
  preflight, the Sync-only read-only config bind, and Feed's
  internal-only network on both engines.
- The rootless acquisition suite passed. Its cold six-RFC run made 14
  HTTPS starts and staged 28,097 artifact bytes with a peak of three
  active artifact jobs. Its minimum start intervals were 1,000,861 µs
  on the cold run and 1,001,080 µs on the warm run. The warm run reused
  incumbent HTTPS TXT and eligible RFCXML. Tests verified exact staged
  bytes while a response in the other queue was held, one-slot
  backpressure, spool and accepted-byte limits, differing XML outcomes,
  deterministic content summaries, and a parser panic. Both
  `Retry-After` forms held across a forced restart. The fixture also
  checked Feed pacing and hint convergence, manual routing, the
  promotion gate, incumbent reads, and retained rollback.
- The rootful acquisition run passed the cold, fault, pacing, Feed, and
  operator cases. Its warm run reused all six TXT and three RFCXML
  originals and made five HTTPS starts. The idle-catalog assertion
  timed out because the fixture passed the container variable where
  Compose expected its host setting. After correcting the setting, the
  focused rootful rerun passed the idle probe and retained rollback at
  a warm minimum start interval of 1,000,655 µs. The same focused
  rerun passed rootlessly at 1,000,570 µs. An earlier rootless fault
  probe was corrected to target an RFC with an XML response so that
  it reached the parser.
- A disposable minikube profile used the rootless Docker driver,
  Kubernetes 1.37.0, and containerd. The stock images passed the
  preflight pod. Sync ran as UID 10002, used the read-only v2 ConfigMap
  and its private spool, and reported a 2 GiB cgroup limit and 512 MiB
  scratch. Feed had neither mount. A second profile verified that the
  stock CLI reached a same-UID Unix socket peer across containers and
  returned its sample report. The Compose fixture exercised the actual
  daemon and denied an invocation using UID 10003. Both profiles and
  their files were removed.

All acquisition requests in the qualification use private upstream
fixtures. Official-source performance and production rollout remain
separate from this evidence.

With the matching local images loaded, run these probes in each engine
context. Use `default` for the rootful engine and `rootless` for the
rootless engine.

~~~sh
export RFC_E2E_PRELOADED=1
python3 -B scripts/phase0/integration.py --context "$context" --project "$prefix" --skip-build
python3 -B scripts/https-discovery/integration.py --context "$context" --image-prefix "$prefix"
python3 -B scripts/phase7/integration.py --config-only --context "$context" --image-prefix "$prefix"
~~~

Add `--incumbent-only` to the acquisition command to repeat the warm
reuse, idle catalog, and rollback cases in a fresh fixture.

## HTTPS-first RFC synchronization Phase 3

Manual and daemon reconciliation install original HTTPS TXT and RFCXML
in BLAKE3 CAS and seal TXT indexes in PostgreSQL schema 10. Bounded
checkpoints preserve observations and TXT indexes across failures. The
coordinator joins by exact selection and RFC and confirms the ending
catalog. TXT awaits audit. The active generation and outbox stay on
their existing publication path.
[Processing and restart](ingestion.md#restart-durable-processing) ·
[Shadow runbook](deployment.md#https-first-phase-3-shadow-runbook)

### Offline verification on 2026-11-25

- The frozen Rust gate passed, including the MCP wire probe, and frozen
  all-feature Clippy and tests passed. The keyed-join regression checked
  stale selections, duplicates, incomplete joins, and digest equality
  across result orders.
- Phase 0 and the production config-mount probes passed on Docker Engine
  29.10.0 (rootless) and 29.10.1 (rootful). The rebuilt stock Sync image
  was `sha256:8bdd218ff0f3704ab906ad5c8e6550f38d0cfc842b7a70a1fa57b1938fbaabee`.
  Phase 0 exercised rsync, TLS, PostgreSQL authorization, and Landlock and
  seccomp confinement.
- The populated schema 9 copy migrated twice on rootless Docker. Historical
  source identities, methods, timestamps, and manifest bytes matched
  exactly. The incumbent served exact RFC 2119 bytes, the audit gate
  rejected capture-only membership, and retained rollback served those
  bytes at the next sequence. Warm minimum request-start spacing was
  1,000,904 µs.
- Minikube 1.39.0 with Kubernetes 1.37.0, Docker rootless, and containerd
  passed stock Sync and Feed preflight and a fixture Sync pod replacement.
  The replacement reused six TXT and three RFCXML checkpoints. The requests
  fell from 14 to five and the processing digest and checkpoint identities
  and expiries matched. Publication sequence stayed zero.
- The processing fixtures on both Docker engines verified 28,097 staged
  bytes across six RFCs, with at most three active artifact jobs. They
  checked exact CAS bytes, NUL and invalid UTF-8 bytes mode, crash recovery
  on both sides of CAS installation, checkpoint commit and catalog
  validation, corruption rejection, expiry, and garbage collection.
  Unchanged repeat runs made five HTTPS starts against 14 on cold runs.
- Both engines passed the held-lane and acquisition fault cases. Focused
  scheduler runs verified an unrelated HTTPS request during a delayed
  checkpoint write, one-slot and filesystem bounds, both `Retry-After`
  forms across restart, daemon operator routing, Feed convergence, and
  retained rollback. The cold and warm minimum start spacing was
  1,000,334 µs and 1,000,645 µs on rootless Docker and 1,000,516 µs and
  1,000,935 µs on rootful Docker. The scheduler runs used separate
  disposable projects from the crash and acquisition faults.
- Production-profile confinement passed on both engines, including
  concurrent worker limits, disconnect and deadline reaping, and
  corpus-fence release. The publication suites on both engines passed
  accepted reader fencing, retirement and unlink interruption, matched
  backup restore, and checkpoint recovery.

Early qualification found a missing checkpoint function in Sync's
privilege allowlist and a rootful PostgreSQL startup timeout. The final
images include the privilege correction, and the rootful Phase 0 rerun
passed. A rootless CAS byte-check attempt timed out starting an extra
container. The fixture now reads the test mirror directly. The rootless
crash fixture uses one active slot so it reaches a TXT checkpoint before
a bodyless XML result. The first timing probes missed the delayed write.
The focused reruns use timestamps from PostgreSQL and the HTTPS fixture.
The rootless publication suite passed after the harness targeted the
accepted reader by its held advisory lock and terminated the session
before starting GC. The Minikube setup needed a local tag for the pinned
PostgreSQL image and a writable socket directory. It also retried
transient API write timeouts.

Use matching local stock and fixture images with a common prefix to repeat
the Compose probes. Add `--scheduler-only` for the focused timing and
routing run. The upgrade case also takes the matching schema 9 publication
fixture prefix.

~~~sh
export TMPDIR=/tmp RFC_E2E_PRELOADED=1
python3 -B scripts/phase0/integration.py --context "$context" --project "$prefix" --skip-build
python3 -B scripts/phase7/integration.py --context "$context" --image-prefix "$prefix" --config-only
python3 -B scripts/https-discovery/integration.py --context "$context" --image-prefix "$prefix"
python3 -B scripts/https-discovery/integration.py --context "$context" --image-prefix "$prefix" \
  --upgrade-from-schema9 "$schema9_prefix"
python3 -B scripts/phase3/integration.py --context "$context" --image-prefix "$prefix"
python3 -B scripts/phase7/integration.py --context "$context" --image-prefix "$prefix"
~~~

For the Phase 3 pod replacement check, use the Phase 3 checkout, a dedicated
rootless Docker Minikube profile, and preloaded pinned PostgreSQL and
matching fixture images.

~~~sh
probe_root=$(mktemp -d /tmp/rfc-processing-kube.XXXXXXXX)
export MINIKUBE_HOME="$probe_root" KUBECONFIG="$probe_root/kubeconfig" TMPDIR="$probe_root"
export DOCKER_CONTEXT=rootless
minikube config set rootless true
minikube start -p rfc-processing --driver=docker --container-runtime=containerd \
  --kubernetes-version=v1.37.0 --cpus=2 --memory=4096 --disable-driver-mounts
python3 -B scripts/https-discovery/minikube.py --profile rfc-processing --image-prefix "$prefix"
minikube delete -p rfc-processing
rm -r -- "$probe_root"
~~~

All acquisition requests were to private fixture services. The full
official corpus startup target remains unmeasured.

## HTTPS-first RFC synchronization Phase 4

Implementation `aa2ce14` audits required HTTPS TXT with the packaged rsync
checksum dry run. A mismatch requires fresh HTTPS and rsync originals with
exact byte equality before Sync reseals the HTTPS checkpoint. The
Sync-only audit filesystem retains bounded receipts, attempts, and
quarantined pairs. Schema 10, the promotion gate, incumbent MCP reads, and
explicit rollback retain their earlier behavior.
[Audit and repair](ingestion.md#audit-and-repair) ·
[Shadow deployment and rollback](deployment.md#https-first-phase-4-shadow-runbook)

### Offline verification on 2026-11-25

- The frozen Rust gate passed, including the MCP wire probe. Frozen
  all-feature Clippy and tests also passed. The first Rust run exposed an
  outdated positive assertion for the smaller container profile. The
  updated assertion allows for the audit memory reservation. The parser
  regressions also reject wrong kinds, unexpected and duplicate names,
  incomplete receipts, disabled checksums, and oversized output.
- Phase 0 passed on rootful Docker 29.10.1 and rootless Docker 29.10.0.
  The shadow Compose config checks passed on both engines and verified the
  Sync-only audit and spool mounts, rejection of a missing or RAM-backed
  audit mount, config ownership, and resource preflight. One concurrent
  rootless Phase 0 launch reported an unhealthy PostgreSQL container.
  The isolated rerun of the committed image set passed.
- The packaged rsync 3.5.2 loopback check emitted explicit unchanged rows
  with XXH128 on protocol 33 and with MD4 when forced to protocol 29.
  A daemon offering only `none` failed negotiation with exit 4. The
  independently checked one-file rsync repair receipt described an exact
  four-byte fixture transfer.
- The final Sync image was
  `sha256:3a641f150b6a5acfccd8eb55d07cb225287576b10e981b4e0cc7de5c03990fdb`.
  The six-RFC cold fixture made 14 HTTPS starts and staged 28,097
  artifact bytes with at most three active artifact jobs. Both Docker
  engines recorded six explicit checksum matches using a 27,435-byte
  snapshot and zero rsync payload transfers. Each checksum session took
  109 ms in these runs.
- The audit suite passed on both Docker engines. The probes exercised
  held-audit overlap, missing and truncated sessions, timeout recovery,
  local snapshot mutation, metadata-only and
  content changes, exact repaired CAS, and restart across persisted receipts
  and repair attempts. It checked shared HTTP cooldown, transient convergence,
  persistent divergence, retry exhaustion, and the quarantine item cap.
  A preliminary run stopped at the quota probe because the earlier image
  charged each stored pair at its maximum possible size. The committed
  image accounts for the stored pair sizes. An earlier rootful convergence
  fixture supplied identical source bodies. The corrected fixture waits
  for a quarantined divergent pair before updating HTTPS.
- The populated rootless Compose fixture exercised persistent same-size
  disagreement, corrupt CAS, missing incumbent files, startup audit and
  checkpoint reuse, the promotion gate, and explicit retained rollback.
  The incumbent remained ready and served exact RFC 2119 bytes. The warm
  daemon run had a minimum HTTPS start spacing of 1,000,680 µs.
- The rootless scheduling probe passed. It observed HTTPS progress during
  a delayed checkpoint, verified the one-slot resource bounds, and exercised both
  forms of `Retry-After` across SIGKILL. It also checked daemon attachment
  and queuing for manual requests, plus Feed hint coalescing and source
  convergence.
- A disposable rootless Minikube 1.39.0 cluster ran Kubernetes 1.37.0 with
  containerd. Stock preflight and Feed isolation passed. Replacing a crashed
  Sync pod sealed its durable repair pair without another repair request.
  Cold and warm runs made 14 and five HTTPS starts, respectively. The
  replacement reused the other audit receipts and left publication sequence
  zero. The first pod correctly rejected the node's RAM-backed `/tmp`.
  The built-in 9p mount could not attach in the rootless node, so the
  rerun used a private 1 GiB ext4 image from the host's `/tmp` mounted
  at a node path under `/tmp`. The profile and mount were removed after
  qualification.

### Reproduce the private checks

Use matching stock and fixture images with a common prefix on each
engine. Run Compose timing probes serially for each engine. The
qualification used the pinned PostgreSQL 19.0 image and disposable
ext4 staging.

~~~sh
export TMPDIR=/tmp CARGO_TARGET_DIR=/tmp/rust/target RFC_E2E_PRELOADED=1
cargo fetch --locked --offline
scripts/phase0/check-rust.sh
cargo clippy --workspace --all-targets --all-features --frozen -- -D warnings
cargo test --workspace --all-features --frozen
python3 -B scripts/phase0/integration.py --context "$context" --project "$prefix" --skip-build
python3 -B scripts/phase7/integration.py --context "$context" --image-prefix "$prefix" --config-only
python3 -B scripts/https-discovery/integration.py --context "$context" --image-prefix "$prefix" --audit-only
python3 -B scripts/https-discovery/integration.py --context "$context" --image-prefix "$prefix" --incumbent-only
python3 -B scripts/https-discovery/integration.py --context "$context" --image-prefix "$prefix" --scheduler-only
~~~

For Minikube, use a disposable profile with `MINIKUBE_HOME`, `KUBECONFIG`,
and `TMPDIR` under `/tmp`. Attach a disk-backed audit directory beneath
the node's `/tmp` and make it writable by UID/GID 10002. The probe creates
and removes its own subdirectory there.

~~~sh
python3 -B scripts/https-discovery/minikube.py --profile "$profile" \
  --image-prefix "$prefix" --audit-node-dir /tmp/rfc-audit-disk
~~~

Logs, image IDs, exit statuses, and the host mount helper are under
`/tmp/rfc-audit-qual.uQ1SHxN9` on the qualification host.

All RFC requests used private fixtures. Official rsync compatibility,
official corpus timing, and new-policy publication are later gates.

## Phase 8 Compose restore regression

The AMD64 restore job failed when Phase 8 called the Phase 7 deployment
constructor without the HTTPS spool. The shared deployment fixture now
provisions separate disk-backed spool and rsync audit mounts and releases
them after Compose teardown.
[Failed CI job](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/45551939950/job/138998232001)

On 2026-11-25, the frozen Phase 0 Rust gate passed, including the MCP wire
probe. An injected probe exception confirmed that the shared fixture
closes the stack before releasing the two mounts.

Phase 0 Compose passed on both engines. The full Phase 7 probe passed on
rootful Docker, including service recreation and worker confinement. The
config-only probe passed on rootless Docker and verified the spool and
audit mount preflight.

The Phase 8 CI runner passed on native AMD64 with rootful Docker Engine
29.10.1 and rootless Docker Engine 29.10.0, both with Compose 5.8.0. Both
reports restored generation 2 at publication sequence 2, with generation
1 retained and generation 3 ready. Each verified 16 canonical blobs, 794
persisted ranges and line starts, and three manifests. Each rejected a
missing blob and a same-length corrupted blob before opening the restored
proxy and replaying all five MCP reads over HTTPS.

The rootless capacity probe passed for 1,000 and 10,000 synthetic RFCs.
Both profiles completed at concurrency 1, 4, 16, and 32, exercised
admission limits, and returned to zero active readers, requests, and
ripgrep workers. The disposable Compose resources, mounts, and loop
devices were released after the probes.

## HTTPS-first RFC synchronization Phase 5

Schema 11 seals the selected RFCs, ending catalog fence, RFCXML outcomes,
and TXT audit receipts in manifest format 3. Sync checks the audit window,
published sequence, canonical blobs, and manifest before promotion.
Manual reconciliation creates a candidate. Automatic promotion completes
the job and associated control hints in the pointer and outbox transaction.
Schema 9 remains the qualified production deployment.
[Shadow runbook](deployment.md#https-first-phase-5-shadow-runbook) ·
[Publication](publication.md#operator-commands)

### Private verification on 2026-11-25

- The frozen Rust gate, all-feature Clippy and tests, GitHub workflow
  lint, exported output schema validation, and local MCP wire checks
  passed. The HTTP mutation probe replayed 258 fixed-seed cases.
- Phase 0 Compose passed on rootful Docker 29.10.1 and rootless Docker
  29.10.0. The six-RFC rootless publication fixture made 14 HTTPS starts
  and recorded six checksum matches without rsync payload transfers. It
  passed manual publication, MCP source verification, repair replay,
  retained rollback, and automatic promotion after restart at readiness.
- The rootless scheduler probe passed at the normal HTTPS pace. It covered
  checkpoint backpressure, cooldown across SIGKILL, daemon attachment,
  manual scope queuing, and publication after Feed hints converged with the
  catalog and mirror. The rootful configuration probe verified the Sync-only
  spool and audit mounts and resource preflight.
- The rootless audit probe passed receipt replay, snapshot mutation,
  missing and truncated sessions, timeout recovery, exact-byte repair,
  divergence, cooldown, and quarantine bounds. The rootful storage probe
  restored two identical format 3 manifests into fresh volumes and verified
  the original ranges, role isolation, and readiness immutability.
- The final rootful publication probe rejected sample promotion, blocked a
  competing writer under the corpus lock, and promoted exactly once.
  PostgreSQL rejected missing, cross-selection, wrong-original, expired,
  and stale-sequence evidence. The daemon resumed a ready generation and
  delivered one outbox event for its sequence.
- The populated schema 10 migration ran twice with identical historical
  observations and manifests. The first schema 11 candidate downloaded
  all six HTTPS TXT originals and audited them. It refetched malformed
  historical RFCXML and preserved byte-exact retained rollback with the
  original rsync-only provenance. The pinned schema 10 acquisition and
  quick bootstrap cases passed on rootful Docker.
- The rootful search probe checked 124 queries against its independent
  graph evaluator. Its 10,000-RFC plans resolved proof metadata with
  one indexed row per evaluated RFC. The rootless isolation probe passed
  the production confinement, worker saturation, cancellation, and reaping
  checks.
- The final rootless MCP probe verified all five tools, original-byte
  ranges, and authenticated continuations across publication, rollback,
  and retirement. The rootful and rootless restore probes each verified
  16 canonical blobs, 794 byte ranges and line starts, three manifests,
  and the published pointer at sequence 2. They replayed all five tools
  through a restored HTTPS proxy and rejected missing and corrupted originals
  before startup. Discarding a sample removed its evidence, while recovery
  preserved the separate rsync observation for a retained repair.
- The isolated rootless checkpoint retry passed interrupted commits, quota
  eviction, expiry, corrupt-original rejection, and garbage collection.
  The first rootless publication lifecycle run timed out waiting for its
  fixture reader to queue on an advisory lock. The full rootful rerun
  passed publication, accepted-reader and post-lock tombstone checks,
  retirement and unlink recovery, backup and restore, and checkpoint
  recovery.
- Minikube 1.39.0 with Kubernetes 1.37.0 and containerd published the cold
  candidate and a repaired replacement. The replacement pod reused the
  durable pair without a new repair request. The warm run reused six TXT
  and three RFCXML observations, with five HTTPS starts versus 14 cold.
  A later namespace deletion timed out after the assertions had passed.
  The disposable profile and external mount were removed afterward.

### Repeat the checks

Use a private image prefix and run timing-sensitive Compose probes
serially. Use the schema 10 fixture driver from the pinned pre-upgrade
revision `29896b51f048e319ddadebc36ff0fe24ab85c7bf` for the populated
upgrade. The older acquisition and bootstrap policy cases in the Compose
matrix use matching images and scripts from that revision. Storage and
graph probes use synthetic records to exercise schema 11 constraints and
byte ranges independently of transport. The publication probe uses actual
private HTTPS and rsync observations.

~~~sh
export TMPDIR=/tmp CARGO_TARGET_DIR=/tmp/rust/target RFC_E2E_PRELOADED=1
scripts/phase0/check-rust.sh
cargo clippy --workspace --all-targets --all-features --frozen -- -D warnings
cargo test --workspace --all-features --frozen
python3 -B scripts/phase0/integration.py --context "$context" --project "$prefix" --skip-build
python3 -B scripts/https-discovery/integration.py --context "$context" --image-prefix "$prefix" --publication-only
python3 -B scripts/https-discovery/integration.py --context "$context" --image-prefix "$prefix" --upgrade-from-schema10 "$schema10_prefix"
~~~

Use a disposable Minikube profile with `MINIKUBE_HOME`, `KUBECONFIG`, and
`TMPDIR` under `/tmp`. Attach a private disk-backed audit directory under
`/tmp` on the node and run `scripts/https-discovery/minikube.py` with that
directory and the same image prefix. All upstream traffic in these checks
used fixture services. Official-corpus timing and production cutover remain
separate gates.

## HTTPS-first RFC synchronization Phase 6

Base Compose uses schema 11 and requires the read-only v2 Sync TOML and two
private disk-backed staging mounts. The Sync daemon and one-shot commands
share the audited HTTPS-first engine. Feed polls through Sync's authenticated
broker and uses only the internal control network. The retired collector and
its compatibility probes run from pinned source. [Deployment and upgrade](deployment.md) ·
[Acquisition policy](ingestion.md)

### Private verification on 2026-11-25

- The frozen Rust gate, all-feature Clippy and tests, and `actionlint`
  passed. The HTTP boundary probe replayed 258 fixed-seed mutations.
- Base Compose rendered on rootful Docker 29.10.1 and rootless Docker 29.10.0.
  Phase 0 passed with identical image IDs on both engines, including PostgreSQL
  TLS and grants, the pinned MCP wire contract, rsync byte equality, and worker
  confinement. The isolated rootless run passed after the concurrent startup
  timeout.
- Base Compose configuration preflight passed on both engines after
  isolated retries. It verified the read-only v2 file, Sync-only staging,
  effective resource limits, missing and invalid staging rejection, and
  Feed isolation. The first two preflight runs hit Docker command timeouts.
- The cold rootless daemon rejected v1 configuration and invalid audit
  ownership before queuing work. On startup it swept an abandoned 1 GiB
  acquisition directory and published the complete fixture at sequence 1.
  It rejected invalid notification replies and delivered the original outbox
  event after restart. A scheduled run published again with Feed stopped.
- The isolated rootless scheduler probe passed delayed-checkpoint overlap,
  one-slot backpressure, both forms of `Retry-After` across SIGKILL,
  daemon attachment, and different-scope queuing. Authenticated hints
  coalesced and waited for catalog and mirror convergence. Replay and queue
  lock probes preserved the original job. The cold run's minimum start
  spacing was 1,000,632 µs. The first run missed the delayed-checkpoint
  overlap assertion.
- The rootful manual publication probe audited all six required TXT
  originals after 14 HTTPS starts. It fenced competing writers, rejected
  sample promotion, and verified readiness, exact MCP bytes, and evidence
  metadata. The NUL and invalid UTF-8 fixtures retained their exact
  canonical bytes. The daemon recovered a ready candidate after restart
  and delivered the outstanding manual and automatic outbox events.
- The rootful incumbent probe passed warm reuse, idle catalog checks,
  failure on missing incumbent TXT and damaged canonical content, and
  retained rollback with the incumbent readable through failures.
- The rootless confinement probe passed on the base deployment before and
  after container recreation. It verified read-only access, service and
  network isolation, Landlock and seccomp, worker saturation, cancellation,
  reaping, and reader-fence release.
- The rootful destructive restore verified 16 canonical blobs, 794 byte
  ranges and line starts, three manifests, and the active pointer at
  sequence 2. It replayed the five MCP tools through the restored proxy
  and rejected damaged or missing originals. The retry used an existing
  private evidence directory as required by the harness.
- The populated schema 9 and 10 fixtures each migrated twice to schema 11
  and preserved their manifests, historical observations, and original
  provenance. Both verified the first audited HTTPS publication and
  byte-exact retained rollback. The initial schema 9 stack timed out while
  PostgreSQL was syncing its initialized data. The isolated retry passed.
- The local `bootstrap-quick` CI case passed using the pinned historical
  checkout and matching schema 10 images.
- Rootless Minikube 1.39.0 with Kubernetes 1.37.0 and containerd passed both
  fresh-stack publication paths, a brokered Feed-triggered publication, and
  authenticated outbox delivery. Both paths served an exact RFC 2119 MCP
  read at the observed sequence. The manual path reused six TXT and three
  RFCXML originals on a warm run, with 14 HTTPS starts cold and five warm.
  Replacing the interrupted pod reused the recorded repair pair. Stock
  preflight verified the independent capped ext4 mounts, CPU and memory
  limits, scratch capacity, and isolation from Serve and Feed. The first
  attempt exposed an invalid wildcard control bind in the harness. A later
  attempt hit the pod status timeout. The passing probe used specific pod IPs
  and a longer bounded wait. The disposable profile and staging mounts
  were removed.

### Repeat the checks

Use preloaded stock and fixture images from the same source revision.
Run timing-sensitive probes serially in disposable projects and keep
temporary data under `/tmp`.

~~~sh
export TMPDIR=/tmp CARGO_TARGET_DIR=/tmp/rust/target RFC_E2E_PRELOADED=1
scripts/phase0/check-rust.sh
cargo clippy --workspace --all-targets --all-features --frozen -- -D warnings
cargo test --workspace --all-features --frozen
python3 -B scripts/phase0/integration.py --context "$context" --project "$prefix" --skip-build
python3 -B scripts/phase7/integration.py --context "$context" --image-prefix "$prefix" --config-only
python3 -B scripts/phase6/integration.py --context "$context" --image-prefix "$prefix"
python3 -B scripts/https-discovery/integration.py --context "$context" --image-prefix "$prefix" --publication-only
python3 -B scripts/https-discovery/integration.py --context "$context" --image-prefix "$prefix" --upgrade-from-schema9 "$schema9_prefix"
python3 -B scripts/https-discovery/integration.py --context "$context" --image-prefix "$prefix" --upgrade-from-schema10 "$schema10_prefix"
python3 -B scripts/phase7/integration.py --context "$context" --image-prefix "$prefix"
restore_evidence=$(mktemp -d /tmp/rfc-phase6-restore.XXXXXXXX)
python3 -B scripts/phase8/integration.py --context "$context" --image-prefix "$prefix" --evidence "$restore_evidence"
~~~

Build the historical `phase3-fixture` target from `376fdc6` (schema 9)
and `29896b5` (schema 10) under the corresponding image prefixes.
Set `MINIKUBE_HOME`, `KUBECONFIG`, and `TMPDIR` under `/tmp` for a disposable
rootless Docker profile with containerd. Attach the two capped ext4
filesystems at separate node paths under `/tmp`, writable by the mapped
Sync UID/GID. Pass the two node paths to the probe.

~~~sh
python3 -B scripts/https-discovery/minikube.py --profile "$profile" --image-prefix "$prefix" \
    --spool-node-dir "$spool_node_dir" --audit-node-dir "$audit_node_dir"
~~~

Logs, exit statuses, image IDs, and the restore receipt are under
`/tmp/rfc-https-phase6.jy3N5U89` on the qualification host. The initial
Docker build hit an Alpine DNS failure. The final stock images were built
on rootless Docker and transferred to rootful Docker. The disposable
Compose projects, Minikube resources, staging images, and test image tags
were removed.

The private probes use packaged rsync and local HTTPS stand-ins. Official
corpus timing and public activation have their own qualification gates.

## HTTPS-first RFC synchronization Phase 7

The Compose `https-faults` case uses the stock Sync image and private
fixtures to check that acceleration stays in the fixture build. It also
exercises a required TXT timeout, an audit filesystem that fills after
preflight, and a database disconnect before publication commit. In each
fault case the incumbent remains readable and the active pointer and
outbox stay at their prior state. Retrying after the faults produces one
new publication.

The full local gate adds alternate rsync checksum negotiation, explicit
RFCXML evidence and coverage checks, independent XML freshness, and
byte-exact MCP reads for synthetic NUL and invalid UTF-8 inputs. The NUL
fixture uses RFC number 542 with synthetic content. The full gate reuses
the paced pipeline, recovery, migration, and confinement probes.

### Local qualification on 2026-11-25

The native Linux amd64 images were built from `b92e67f`. The probes used
Docker Engine 29.10.0 rootless and 29.10.1 rootful, Compose 5.8.0,
PostgreSQL 19.0, packaged rsync 3.5.2, and Rust 1.100.0. The verified image
bundle identified stock Sync as
`sha256:d8f2de005f3369a44a83a2a4d2a08292cf32f0659ff86b165671bc5ffc20e15a`.

- The locked fetch, frozen Rust gate, all-feature Clippy and tests, stock
  feature resolution, `actionlint`, and the HTTP boundary smoke exited 0.
  The CI image loader accepted the native amd64 bundle for `https-faults`.
- The Phase 0 Compose and Phase 7 deployment probes both exited 0 on
  each Docker engine. They checked service and cgroup isolation, verified
  TLS, Landlock and seccomp, worker cancellation and reaping, and reader
  fence release.
- The `https-faults` CI runner exited 0 on both engines. Stock Sync sent
  zero requests to the fixture with the acceleration switches set, and
  the fixture build rejected a redirect. The required TXT timed out
  within its retry budget. Real `ENOSPC` after preflight and a terminated
  PostgreSQL session preserved the incumbent until a successful retry.
- The rootless full HTTPS-first, audit, and incumbent cases exited 0.
  The cold fixture made 14 HTTPS starts, with a minimum observed start
  interval of 1,000,424 µs. A checkpoint recovery made five starts with
  the same processing digest. An expired RFCXML capture refreshed while
  all six TXT originals were reused and audited. The restricted rsync
  peer negotiated `md5` through `auto` with zero payload-transfer bytes.
- The publication cases exited 0 on both engines, including byte-exact MCP
  reads for both synthetic binary inputs, the sequence race, retained
  rollback, and daemon recovery of the ready candidate and outbox.
- The rootless cold-daemon and both populated upgrade cases exited 0.
  The daemon retried the same authenticated outbox event and reconciled
  again on schedule with Feed stopped. Schema 9 and 10 each migrated
  twice, retaining historical observations and manifests, then published
  an audited candidate and rolled back to byte-exact retained reads.
- The rootless destructive restore exited 0. It verified 16 canonical
  blobs, 794 byte ranges and line starts, three manifests, and the active
  pointer at sequence 2. The restored proxy served the retained and
  active generations over MCP `2026-07-28`.
- Rootless Minikube 1.39.0 with Kubernetes 1.37.0 and containerd exited 0.
  Both paths passed stock preflight, byte-exact reads, and authenticated
  delivery. The manual path recovered its repair pair after pod
  replacement, and the daemon handled a brokered Feed publication. The
  warm run reused six TXT and three RFCXML originals with five HTTPS
  starts. The profile and capped mounts were removed.

The first fault and publication attempts exited 1 because of assertions
about the warm selection ID and the MCP wire encoding. The first expanded
Rust check exited 101 because the new receipt assertion reused a moved
map. The corrected runs passed. The qualification uses private fixtures
on Linux amd64. Hosted ARM64 verification and official corpus timing are
separate gates.

The command logs, exit statuses, image manifest, and restore receipt are
under `/tmp/rfc-https-phase7.ZCoy6eeA` on the qualification host. The run
removed its disposable Compose resources, test image tags, and Minikube
profile and mounts.

### Repeat the checks

Use matching stock and fixture images from the native Compose bundle and
run timing-sensitive probes serially. Use `rfc-https-phase7-schema9` and
`rfc-https-phase7-schema10` as example prefixes for historical
`phase3-fixture` builds from `376fdc6` and `29896b5` respectively.

~~~sh
export TMPDIR=/tmp CARGO_TARGET_DIR=/tmp/rust/target RFC_E2E_PRELOADED=1
cargo fetch --locked
scripts/phase0/check-rust.sh
cargo clippy --workspace --all-targets --all-features --frozen -- -D warnings
cargo test --workspace --all-features --frozen
cargo tree --workspace --frozen -e features
actionlint
python3 -B scripts/phase8/http-smoke.py

evidence=$(mktemp -d /tmp/rfc-phase7.XXXXXXXX)
for context in rootless default; do
    python3 -B scripts/phase0/integration.py --context "$context" --project "$prefix" --skip-build
    python3 -B scripts/phase7/integration.py --context "$context" --image-prefix "$prefix"
    python3 -B scripts/ci/docker-e2e.py --context "$context" --image-prefix "$prefix" \
        run https-faults "$evidence/faults-$context"
done

python3 -B scripts/https-discovery/integration.py --context rootless --image-prefix "$prefix"
for mode in --publication-only --audit-only --incumbent-only --cold-daemon-only; do
    python3 -B scripts/https-discovery/integration.py --context rootless --image-prefix "$prefix" "$mode"
done
for schema in 9 10; do
    python3 -B scripts/https-discovery/integration.py --context rootless --image-prefix "$prefix" \
        "--upgrade-from-schema$schema" "rfc-https-phase7-schema$schema"
done

mkdir "$evidence/restore"
python3 -B scripts/phase8/integration.py --context rootless --image-prefix "$prefix" \
    --evidence "$evidence/restore"
~~~

Use the disposable rootless Minikube setup described in Phase 6 for its
separate runtime smoke. Pass the two capped ext4 mount paths under the
node's `/tmp` to `scripts/https-discovery/minikube.py`. Keep the host
profile, kubeconfig, and evidence under `/tmp`.

## RFC Editor inventory compatibility

- The unchanged 2026-11-25 list-only capture contains 9,880 rows. The
  offline regression selected 9,862 canonical RFC TXT entries and compared
  each entry's size and timestamp with the capture. Negative tests covered
  unsafe paths and file kinds, unexpected links, ambiguous and duplicate
  names, malformed metadata, limits, and diagnostic escaping.
  [Fixture and provenance](../fixtures/rfc/README.md#rfc-editor-inventory)
- The frozen Rust gate and all-feature Clippy and tests passed. The
  rootless Phase 0 Compose probe passed with packaged rsync 3.5.2.
- The rootless `scripts/https-discovery/integration.py --cold-daemon-only`
  probe verified five- and fifteen-minute persisted retry deadlines and
  terminal failure after three rejected listings. Each failed attempt
  requested only the opening catalog over HTTPS and stopped before
  downloading TXT, auditing originals, or publishing. The probe advanced
  only the test job's retry timestamp to exercise both delays. After removing
  the unexpected link, the same initialized deployment published all six
  fixture TXT originals with audit evidence and byte-exact MCP reads. The
  database, schema, volumes, and deployment configuration were reused.
- One stock `--phase2-reconcile --sample` against official sources in a
  fresh rootless production Compose project exited 0 with a ready
  candidate. Discovery found 9,862 canonical files. Sync downloaded and
  audited all three sample TXT files, with three checksum matches and zero
  rsync payload bytes. Eight HTTPS starts had a minimum spacing of
  1,000,557 µs. The active generation remained empty at sequence 0. The
  temporary result checker initially treated the omitted publication
  field as required. Rechecking the captured report confirmed the sample
  without making a second upstream run.
- The rootless Minikube smoke passed manual publication, pod-replacement
  recovery, automatic publication, and brokered Feed publication, with
  byte-exact MCP reads and authenticated outbox delivery. The initial
  invocation stopped while its fixture image was still building. The
  rerun used the complete matching image set.

The disposable Compose projects, Minikube profile, staging mounts, and
test image tags were removed after verification.

## Sync monitoring and diagnosis

Local qualification on 2026-11-25 used Linux amd64, rootless Docker and
private HTTPS-first fixtures. The offline Rust gate, frozen all-feature
Clippy, and frozen all-feature tests passed. The Rust tests cover
serialization of safe diagnostic evidence and repair failure classification
inside the audit task.

- The Phase 0 Compose gate passed against rebuilt stock images. The
  publication and fault probes passed, including byte-exact reads, guarded
  rollback, required HTTPS timeout, audit ENOSPC, and a database disconnect
  before publication commit.
- The cold-daemon Compose probe exercised status with Sync stopped and
  PostgreSQL unavailable, a watcher reconnecting across daemon startup,
  three concurrent watchers during a manual sample, and person-readable
  and JSON output. Monitoring made no upstream requests or changes to the
  active pointer or notification outbox during inspection.
- The same probe observed the 300- and 900-second invalid-inventory retry
  deadlines, retained a typed audit diagnostic across restart, and verified
  that successful publication cleared the diagnostic on the same job. An
  undelivered authenticated notification appeared in diagnosis with its
  publication sequence and retry metadata.
- Rootless Minikube 1.39.0 with Kubernetes 1.37.0 verified all three commands
  through `kubectl exec` as Sync. Manual publication, repair replay,
  automatic publication, and brokered Feed publication passed with
  byte-exact MCP reads and authenticated outbox delivery.

An initial Minikube attempt mistook a structured log event for a one-off
command result because the pod log merges both streams. The probe now
identifies command results before asserting their payload. A subsequent
attempt completed its assertions and was interrupted during namespace
cleanup. The final run completed its assertions and namespace cleanup before
the disposable profile was removed.

The hosted arm64 Phase 7 Compose job failed after `87bfe89` updated the
Sync usage text. Sync rejected `--check-config --full`, and the probe
failed because it expected the previous option order. The probe now
checks for a nonzero exit and the `--check-config` option in stderr.
[Failed Phase 7 job](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/45642824861/job/139310609462)

On 2026-11-25, the offline Rust gate and the Phase 7 `--config-only`
probe passed locally. The Docker E2E helper built fresh Linux amd64
images and ran the full Phase 7 and Phase 0 cases on rootful Docker.
Both passed. The config probe also verified that `--check-config`
returns valid JSON for the default and mounted configurations.

[Sync monitoring commands and log levels](ingestion.md#monitor-sync)

## Serve client IP header configuration

Local verification on 2026-11-26 used Rust 1.100.0, rootless Docker
29.10.1 and Compose 5.8.0 on Linux amd64.

- The offline Rust gate, frozen all-feature Clippy and tests, and Phase 8
  HTTP smoke passed. Focused tests covered header selection, address
  normalization, and validation of trusted chains. The real Serve process
  rejected 11 invalid startup configurations before binding, including
  malformed and oversized TOML.
- Phase 0 Compose passed against rebuilt service images. Compose rendering
  verified the default proxy address, environment overrides, and the
  optional read-only TOML mount scoped to Serve.
- Phase 5 Compose passed with the default TLS proxy and after recreating
  Serve with `X-Forwarded-For` in chain mode. Requests from the trusted
  proxy with changing chain prefixes shared the resolved client's bucket.
  Distinct clients received separate buckets. Direct callers remained
  limited by their socket peer.
- Rootless Minikube 1.39.0 with Kubernetes 1.37.0 loaded the same Serve
  image and a TOML ConfigMap. Separate trusted and untrusted client pods
  verified acceptance of valid chains, HTTP 400 for invalid requests from
  the trusted peer, per-client buckets, and socket-peer limits for
  untrusted peers. The first run passed its wire assertions and timed out
  waiting for namespace deletion. The rerun passed and removed the
  disposable profile and namespace together.

[Client IP settings](mcp.md#serving-in-docker-compose) ·
[Proxy configuration and rollout](deployment.md#proxy-and-network-boundaries)

## Serve PostgreSQL connection pool

Serve shares one process-local pool among the five database-backed MCP
tools, readiness, and authenticated publication notifications. The
default capacity is eight physical connections. Readiness and
notifications each have one reserved slot. A reused lease receives full
identity, schema, TLS and privilege verification before use. Cancelled
or uncertain sessions are discarded, and clean sessions receive bounded
PostgreSQL and TLS shutdown on retirement. [Pool settings and rollback](deployment.md#size-and-operate-the-serve-database-pool)

### Local verification on 2026-11-26

- The frozen workspace gate, all-feature Clippy and tests, and 258-case
  HTTP mutation smoke passed with Rust 1.100.0. Cargo used
  `/tmp/rust/target`. The default Compose configuration rendered.
- A disposable rootless Minikube profile on Kubernetes 1.37.0 reused a
  Serve backend across MCP calls, recovered readiness and exact original
  reads after replacing the PostgreSQL pod, and exited successfully on
  SIGTERM with no Serve database sessions remaining. Manual publication,
  repair replay, and authenticated outbox delivery also passed.
- The rootful PostgreSQL 19 wire probe observed the same backend across
  successive Gets. It exercised acquisition exhaustion, cancellation
  during wait, TLS, verification and COMMIT, and live role, schema, grant,
  password and CA changes. It also exercised a severed database transport,
  a terminated backend, idle eviction, lease lifetime expiration, and
  SIGTERM while a Get was blocked. Clean retirements emitted a PostgreSQL
  `Terminate` message followed by TLS `close_notify`.
- The dedicated baseline at `2b769d5` closed its socket abruptly after a
  successful Get in the controlled wire fixture. PostgreSQL produced
  both unexpected SSL EOF and connection-reset reports during forced
  disconnects. Unrelated fixture clients had separate connection events.
  These observations leave attribution of the reported production lines
  open.
- The same wire probe passed on rootless Docker. In one cancellation trial
  per variant on each engine, the observed time from initiating the
  fixture disconnect to confirming the backend disappeared was 407 ms
  pooled and 153 ms dedicated on rootful Docker, and 151 ms pooled and
  159 ms dedicated on rootless Docker. These are upper bounds that include
  Docker and PostgreSQL observation overhead.
- The Phase 5 rootless replay exercised cold Serve startup during a
  PostgreSQL outage, database-independent discovery, recovery after
  PostgreSQL restarted, original bytes, cursor consistency, and
  cancellation by backend PID. The initial rootful run observed a capacity
  timeout behind a background connection attempt while PostgreSQL was
  down. The replay asserted that the read failed within its admission
  budget and verified recovery.
- Phases 1, 3, and 4 passed on rootful Docker. The checks covered storage
  roles and TLS, exact restore data, generation publication, retirement,
  garbage collection, and search deadlines. Phase 7 passed on rootless
  Docker after the fixture preserved its MCP client across the pool
  reconfiguration. Readiness and authenticated publication completed
  while the public pool was full, and cancelled ripgrep workers were
  killed and reaped with their generation fences retained.
- The final image passed Phase 0, Phase 6, current-schema HTTPS publication,
  and Phase 8 destructive restore on rootful Docker 29.10.1. Restore used
  the same read-only MCP endpoint to verify original bytes and pinned
  reads in the restored mirror. The final Serve image ID matched between
  rootful and rootless Docker.
- Phase 8 capacity passed with 1,000 and 10,000 synthetic RFCs and up to
  32 clients. Both profiles peaked at eight Serve backends. In each
  locked 32-request burst, 16 received HTTP 429, six reached the
  PostgreSQL lock deadline, and ten exhausted the pool wait.
  Quiescent samples had no open Serve transactions or advisory locks.

### Dedicated-session comparison

Three paired rootful amd64 trials used the same restored 1,000-RFC
fixture, the same pinned PostgreSQL image and Compose resource limits,
and 15 seconds of mixed tool traffic per concurrency level. Sync was
stopped for the measured intervals. PostgreSQL authorization logs identified
Serve's TLS connections and attributed disconnect diagnostics by role.

Across the trials the dedicated image opened 3,090 TLS connections and
logged 6,180 Serve disconnect diagnostics. The pooled image opened 21
TLS connections and logged zero Serve disconnect diagnostics during
ordinary workload and retirement. The separate forced-disconnect probe
retained its expected diagnostics.

The table shows medians across trials. Get latency includes successful
requests. Connections per request includes admission and tool errors in
the request count.

| Clients | Connections/request dedicated → pooled | Successful requests/s dedicated → pooled | Get p50 / p95 / p99 ms dedicated → pooled |
| ---: | --- | --- | --- |
| 1 | 1.0000 → 0.0179 | 3.73 → 3.73 | 41.05 / 44.95 / 44.95 → 11.90 / 14.47 / 14.47 |
| 4 | 1.0000 → 0.0134 | 14.93 → 14.93 | 40.74 / 51.14 / 54.37 → 12.23 / 15.46 / 21.18 |
| 16 | 0.8791 → 0.0014 | 23.60 → 46.60 | 127.21 / 288.61 / 333.05 → 33.04 / 278.24 / 413.10 |
| 32 | 0.3356 → 0.0000 | 26.53 → 46.00 | 95.45 / 287.37 / 368.87 → 102.20 / 644.34 / 758.12 |

At 32 clients, median Serve CPU time rose from 9.14 s to 14.02 s and
PostgreSQL CPU time fell from 30.78 s to 26.42 s. The median sampled peak
memory was 12.1 MiB versus 11.4 MiB for Serve and 217.7 MiB versus 166.2 MiB
for PostgreSQL. Mean pooled acquisition wait was 181 ms at 32 clients
and 60 ms at 16 clients. The raw trials contain per-tool latencies and
outcomes, CPU and memory samples, pool wait histograms, and PostgreSQL
log counts for every profile.

These results cover the local synthetic workload. The receipts
`pool-comparison.json`, `capacity.json`, `restore.json`, cancellation
timings, and wire logs are under `/tmp/rfc-pool-evidence.rUADb2vb` on
the qualification host.

The wire fixture and paired comparison commands use an existing
directory under `/tmp` and a baseline Serve image built from
`2b769d5956479c2e86ef7873d679af680e5630de`.

~~~sh
python3 -B scripts/phase5/pool.py --context "$context" --image-prefix "$prefix" \
  --baseline-image "$baseline_serve_image" --evidence "$evidence"
python3 -B scripts/phase8/capacity.py --context "$context" --image-prefix "$prefix" \
  --baseline-serve-image "$baseline_serve_image" --evidence "$evidence"
~~~

## Automated source policy

Sync records immutable source-policy receipts in schema 12 and binds the
registry to format-4 manifests. Serve requires receipt-backed excerpt
rights and checks the database rights epoch before releasing buffered MCP
tool responses. Private Sync commands audit a generation, explain an RFC,
pin an approved registry, or tighten an RFC's rights ceiling.

### Official sample check

The fixture driver read the official RFC Index and exact original TXT
over a local path. It classified the following samples prospectively,
before any registry pin. The table records the classifier output for
these samples.

| RFCs | Proposed decision | Evidence |
| --- | --- | --- |
| 2119 | `whole_only` | Exact-digest manual whole-document review |
| 7540, 8174, 9000 | `excerpt_allowed` | IETF TLP 5.0 template, verified bylines and original notice ranges |
| 6749 | `metadata_only` | TLP 4.0 template review pending |
| 8446, 9110 | `metadata_only` | Unresolved pre-5378 material |
| 5743, 5744, 5745 | `metadata_only` | Conflicting legal terms detected by the conservative scanner |
| 8720, 8726, 8763 | `metadata_only` | IAB, Independent, and IRTF rule review pending |

The sample index and originals were fetched over paced HTTPS. The
sample classification exercises the policy engine. Production eligibility
requires a complete private corpus audit with audited source proofs,
maintainer review, and the exact approved pin. The full audit is pending
a supplied verified corpus snapshot.

### Local verification

The frozen Rust gate, all-feature Clippy and tests, and Phase 8 HTTP smoke
passed on native Linux amd64. The policy tests cover RFC 8174's manual
fallback and automatic candidate receipt, exact CRLF contributor and
authorship ranges, and unsupported or conflicting evidence. PostgreSQL
19 applied schema 12 twice in a disposable cluster.

- Rootless Compose Phase 0 passed the stock wire, database role, TLS,
  and confinement checks. Phase 4 passed the generated graph oracle,
  the 10,000-RFC search probe and receipt-backed snippet checks.
- Phase 5 passed all five MCP tools. An isolated fixture pin enabled
  RFC 8174 exact-byte excerpts with complete notices. The production
  approval command rejected the fixture audit. A pending response
  blocked at the rights fence was discarded after revocation. Earlier
  cursors expired and rollback to the affected retained generation
  was rejected.
- The populated schema 11 fixture from `fb14073` migrated twice.
  The original format-3 manifest, sequence, and whole-document reads
  survived. Sync refused to publish a ready pre-upgrade candidate,
  reused verified TXT for the format-4 replacement, and rolled back
  to the retained generation with exact originals.
- The HTTPS publication probe passed audit, sequence, rollback,
  exact read, and recovery checks. The fault probe passed the stock
  fixture guard, required HTTPS timeout, audit filesystem exhaustion,
  and database disconnect cases.
- Phase 7 passed production confinement, pool-lane isolation, worker
  cancellation and fence release, and simulated Landlock refusal.
  The worker count initially included an unrelated transaction.
  The corrected probe selects the notice query held by the stalled
  worker and still requires both sessions to release their fences.
- The Phase 8 destructive restore verified 16 blobs, 773 byte ranges
  and line starts, and three manifests. It preserved the active
  sequence and enforced the restored restriction at rights epoch 1.
- Rootless Minikube passed manual and Feed-triggered audited
  publication. Two Serve pods observed the same committed rights
  restriction, an older cursor expired on the second pod, and the
  restriction survived replacing that pod. The disposable cluster
  and staging mounts were removed after the check. The first attempt
  briefly refused the connection to a new Service endpoint. The
  corrected probe waits for application readiness and addresses the
  replica directly.

See the [source-policy operator guide](source-policy.md) for the
review, activation, restriction, and recovery procedure.

### Repeat the focused checks

Use native images from the current checkout, a historical
`phase3-fixture` image from `fb14073` for the populated upgrade,
and private evidence and staging paths under `/tmp`. Isolate the
historical and current BuildKit Cargo caches.

~~~sh
export TMPDIR=/tmp CARGO_TARGET_DIR=/tmp/rust/target RFC_E2E_PRELOADED=1
scripts/phase0/check-rust.sh
cargo clippy --workspace --all-targets --all-features --frozen -- -D warnings
cargo test --workspace --all-features --frozen
python3 -B scripts/phase8/http-smoke.py
python3 -B scripts/phase0/integration.py --context rootless --project "$prefix" --skip-build
python3 -B scripts/phase4/integration.py --context rootless --image-prefix "$prefix" --skip-fixture-build
python3 -B scripts/phase5/integration.py --context rootless --image-prefix "$prefix"
python3 -B scripts/https-discovery/integration.py --context rootless --image-prefix "$prefix" \
  --upgrade-from-schema11 "$schema11_prefix"
python3 -B scripts/phase7/integration.py --context rootless --image-prefix "$prefix"
python3 -B scripts/https-discovery/integration.py --context rootless --image-prefix "$prefix" --publication-only
python3 -B scripts/https-discovery/integration.py --context rootless --image-prefix "$prefix" --faults-only
python3 -B scripts/phase8/integration.py --context rootless --image-prefix "$prefix" --evidence "$restore_dir"
~~~

Run `scripts/https-discovery/minikube.py` with a disposable rootless
Docker profile, `--image-prefix "$prefix"`, and the disk-backed spool
and audit node paths. Use the `policy-check-sample` fixture command
with the RFC Index, original TXT file, and RFC number to repeat a
prospective official sample decision.

## Compose schema upgrade and recovery

Compose now runs two read-only database preflights before starting Serve
and Sync. The host upgrade command compares a private database and mirror
backup with the quiescent deployment before applying migrations. It checks
the resulting schema and incumbent pointer in the transaction and leaves
the application restart to the operator. [Upgrade and recovery](deployment.md#upgrade-existing-volumes)

- Native Linux amd64 passed the frozen Rust gate, all-feature Clippy and
  tests, and rootless Phase 0. Rootless Phase 7 passed startup and forced
  recreation, production confinement, readiness under pool saturation,
  and worker cancellation and reader-fence release. These probes used
  Docker Engine 29.10.1, Compose 5.8.0, and PostgreSQL 19.0.
- Rootless Phase 8 restored into fresh volumes with generation 2 at
  sequence 2, generation 1 retained, and rights epoch 1. It verified
  16 canonical blobs, 773 byte ranges and line starts, three manifests,
  and the public MCP read path.
- Populated Compose upgrades from schemas 9, 10, and 11 to 12 passed.
  Each preserved the active pointer, verified the incumbent's
  byte-exact MCP read and pinned reads of the readable generations, and
  passed a second run at schema 12. The schema 11 rehearsal rejected
  a held coordinator lock, an uninitialized catalog, a
  malformed history, a stale or corrupt archive, a mismatched pointer,
  and a same-length corrupted blob. A forced SQL error rolled back the
  migration. Forced recreation with mixed images and ordinary startup
  with an invalid history both stopped at preflight. Serve retired a
  rejected pooled session gracefully and PostgreSQL reported no
  open-transaction EOF during those rejections. The historical
  publication probes also passed after each upgrade.
- Disposable rootless Minikube passed manual publication, repair replay,
  pod replacement, and Feed-triggered publication with authenticated
  outbox delivery and MCP reads. The initial run stopped at fixture
  setup because the staging mounts were owned by node root. The rerun
  used the mapped Sync UID on both disk-backed mounts.

These results use private fixtures. The migration history and image
IDs on the reported deployment still need operator verification.

Use matching native service images and current fixtures. Build the
historical publication fixtures separately from `376fdc6`, `29896b5`,
and `fb14073`. The schema 11 case also uses the Sync image from `fb14073`
to check mixed-image rejection. Put evidence and fixture state under
`/tmp` and make `b3sum` available on the test host.

~~~sh
export TMPDIR=/tmp RFC_E2E_PRELOADED=1
for schema in 9 10 11; do
  python3 -B scripts/https-discovery/integration.py --context rootless \
    --image-prefix "$prefix" --compose-upgrade \
    "--upgrade-from-schema$schema" "$historical_prefix$schema"
done
~~~

## License-based redistribution and whole-corpus regex

Schema 13 separates source rights from the publication audit and stores
rights against the sealed catalog member. Format 5 preserves HTTPS and
rsync acquisition evidence. Serve applies the same emergency ledger to
current and retained generations.

The frozen Rust gate, all-feature Clippy and tests, and Phase 8 HTTP
smoke passed on native Linux amd64 on 2026-11-27. The HTTP smoke exercised 258
mutations. Rights tests covered inherited material, modification legends,
ordinary body text, scoped code, and TLP transition dates. Worker tests
checked original bytes and per-submatch line numbers in a multiline frame.

A bounded, paced HTTPS sample used the official RFC Index and exact TXT
alongside the two checked-in official originals. The classifier permitted
internal search and complete reproduction for all 12 examples. It identified
attributed quotation grants for RFCs 6749, 8174, 8446, 9110, 8720, 8726,
and 8763. The standard Pre-5378 legends on RFCs 8446 and 9110 were recorded
in diagnostics. General quotation remained unresolved for RFCs 2119,
5743, 5744, 5745, and 9920. The official sample was a classifier check.
The local deployment checks use disposable fixtures.
[Source policy](source-policy.md) · [MCP API](mcp.md)

- Phase 0 passed on rootless Compose, including the MCP wire contract,
  PostgreSQL roles and TLS, and worker confinement. A retry after a Docker
  startup timeout completed and removed the disposable stack.
- The Phase 4 search fixture compared 124 queries with an independent graph
  evaluator and checked index plans and bounded body search on the seeded
  graph.
- The Phase 5 MCP fixture verified exact whole and ranged reads, the
  metadata-only match schema, multiline matches against the pinned native
  binary, mixed quoted and metadata-only hits in one RFC, and cursor
  progress after a dense worker frame exceeded the existing output limit.
  It also checked the final rights fence for buffered responses, cursor
  expiry, and separate excerpt and internal-search denials after rollback.
- The disposable rootless Minikube profile passed manual and Feed-triggered
  publication, exact MCP reads, and emergency restrictions on two Serve
  replicas. Metadata-only regex matches remained available after public
  bytes were restricted. The denied read persisted through pod replacement.
- The backup-verified Compose upgrade preserved the schema 12 incumbent
  through the schema 13 cutover. The new services read the same active and
  retained originals after local reclassification. A second migration
  left the historical manifests intact. Rights refresh refused a held
  authorization fence, rolled back an injected mid-write failure, and
  was idempotent after a successful retry. Sync published a format-5
  replacement and rolled back to the retained format-4 generation.
- The Phase 8 restore rehearsal revalidated 17 blobs, 814 persisted
  byte coordinates, and three manifests. It restored the rights ledger
  and confirmed the restriction through MCP on the fresh stack.
- The Phase 7 deployment probe with the final images passed production
  confinement, native worker offsets, two-worker saturation, cancellation,
  reaping, and generation fence release. The private readiness and
  publication routes stayed responsive with the public pool saturated.

## Automatic database migration at startup

Production Compose preflights the target images and Sync configuration,
prepares the database offline, and checks both runtime roles and source
rights before admitting the applications. Populated upgrades make and
rehearse an independent backup before SQL or PostgreSQL cutover. The host
deploy command uses the same jobs and checks the serving path before
resuming Sync and Feed. [Startup and recovery](deployment.md#initialize-or-upgrade)

- Native Linux AMD64 passed the frozen Rust gate, all-feature Clippy and
  tests, and rootless Phase 0. Compose configuration rendering and
  workflow lint passed.
- Rootless Compose initialized an empty PostgreSQL data directory and
  mirror through ordinary startup. It upgraded PostgreSQL 19 application
  schemas 9–12 to 13 and reused the running instance without another
  backup on a second startup. The schema 12 case verified read-only
  preflight, apply without application startup, and recovery after a
  PostgreSQL kill.
- The schema 11 case blocked a running database, an incompatible image,
  malformed history, an altered canonical blob, and a backup filesystem
  with exhausted inodes. An injected SQL error rolled back the migration.
  A retry preserved the catalog and publication inventory.
- The populated PostgreSQL 18 fixture migrated to 19 from both
  `18/docker` and a configured relative directory. Plain Compose and
  the host deploy path preserved sequence 2, the active and retained
  generations, and rights epoch 1. The host path verified a byte-exact
  MCP read before resuming Sync and Feed. Both stacks published after
  cutover and kept their PostgreSQL 18 source. The restore comparison
  verified the stored search text and the generated PostgreSQL 19 vectors.
  The fixture discarded interrupted staging, read retained originals
  byte-for-byte, and held a corpus lock to block a required rights
  refresh. A retry rebuilt the missing rights before Serve started,
  preserving the publication sequence and verified backup.
- Phase 7 passed Compose startup, forced recreation, runtime confinement,
  worker cancellation and reaping, and authenticated notification under
  public pool saturation. A notification probe timed out during a
  concurrent run. The serial rerun passed.
- Phase 8 independently restored 17 canonical blobs, 814 ranges, and
  three manifests. It kept the active pointer at generation 2, sequence
  2, and reproduced the rights restriction through MCP.
- Disposable rootless Minikube on Kubernetes 1.37.0 migrated schema 12 to
  13, verified the backup restore, and restarted with the same catalog
  and backup. The first pod attempt stopped during setup because its
  service account projection conflicted with the read-only root. The
  retry disabled that mount and passed.

The migration release probe runs on AMD64 and ARM64. These local results
use disposable fixtures on AMD64. Hosted release and production upgrade
qualification are pending.

Reproduce the Compose matrix with the matching test image prefix and
temporary filesystems under `/tmp`.

~~~sh
python3 -B scripts/https-discovery/automatic_upgrade.py --image-prefix "$prefix"
python3 -B scripts/https-discovery/minikube_upgrade.py --profile "$profile" --image "$prefix-maintenance"
~~~

## Code and documentation consistency review

The 2026-11-27 review used runtime revision `a69e967` on Linux
`7.0.0-44-generic` amd64 with Rust 1.100.0, Docker Engine 29.10.1, and
Compose 5.8.0. It compared the maintained guides and examples with the MCP
schemas, configuration and CLI validation, Compose dependencies, migration
and rights checks, and release workflows.

- The frozen Rust gate, all-feature Clippy and tests, and the seeded HTTP
  smoke passed. The base Compose profile and Serve TOML overlay rendered
  with the documented project selection.
- The Markdown link check passed on the repository and on fixtures for
  valid links, historical anchors, missing targets, and code examples.
  The canonical CI summary accepted a successful docs check and rejected
  failed or cancelled checks. Workflow lint and operator shell syntax
  checks passed. The historical source targets resolved at `376fdc65`.
- The rootless Phase 0 probe passed with disposable bind mounts directly
  beneath `/tmp`. Nesting its temporary directory under a private parent
  prevented mapped container users from opening fixture files on the first
  attempt. Phase 5 matched the five live MCP tools against the exported
  schemas and verified byte ranges, rights coverage, and cursor behavior.
- Disposable rootless Minikube v1.39.0 with Kubernetes v1.37.0 passed the
  schema 12 to 13 migration. The probe verified the backup restore and
  preserved the catalog and single backup on repeat startup. The
  namespace and cluster were removed afterward.
- Rootless Compose passed fresh startup and migration from schema 9 with
  backup reuse on restart. The rootless schema 10 and restore attempts
  stopped while waiting for Docker fixture commands. The Phase 7 attempt
  passed confinement and recreation, then timed out in its one-shot
  notification command. The fixture now starts the notification peer
  before timing the authenticated exchanges.
- The local release-audit runner consumed the four service image tags
  produced by the corresponding build targets and the pinned PostgreSQL
  image. It generated Cargo dependency inventories and Trivy image reports
  for review. This run checked the build and scanner handoff.
- The rootful Phase 8 replay passed using the verified image set. The
  independent restore verified 17 blobs, 814 ranges, and three manifests,
  preserved publication pointer `2|2` and rights epoch 1, and replayed all
  five MCP tools. The first rootful attempt ended during setup because the
  wrapper's umask made synthetic bind-mounted files inaccessible. The
  successful replay used the fixture's expected file modes inside the
  private test directories.
- The rootful Phase 7 replay passed the authenticated notification check
  during public pool saturation. It also passed the production confinement,
  container recreation, worker cancellation and reaping, and fail-closed
  checks.
- The rootful migration replay passed schemas 10–12 to 13, including the
  schema 11 failure and recovery cases and schema 12 preflight and crash
  recovery. PostgreSQL 18 to 19 passed for both the standard and
  configured relative data directories. The host deploy path verified
  an original byte-for-byte through MCP before resuming Sync and Feed.
- The Feed scheduler probe passed backpressure, daemon attachment, hint
  coalescing, and catalog and inventory convergence. Its paced fixture
  recorded a minimum HTTPS start spacing of 1,000,521 µs.

## Maintenance release image audit

The two native builds for `2.8.0-build.f956a403` passed Phase 0 and the
automatic migration probe. Trivy blocked publication because both
`/usr/local/bin/gosu` and `/opt/postgresql18/bin/gosu` contained Go 1.24.6
and matched critical advisory `CVE-2025-68121`. Each report also found
seven fixable high-severity advisories in Alpine `libxml2` `2.13.9-r2`.
[ARM64 audit](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/46095599242/artifacts/15244115013) ·
[AMD64v3 audit](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/46095599242/artifacts/15244025192)

Maintenance invokes the PostgreSQL tools directly as UID/GID `70:70`.
Its build removes both `gosu` paths from the runtime filesystem and
installs the signed Alpine `libxml2` `2.13.9-r5` package after verifying
the architecture-specific checksum.

On 2026-11-28, the frozen Rust gate passed. The native AMD64v3 release
runner built a disposable source snapshot at `1ff8364` with the same
Dockerfile as this change. Phase 0 passed. The automatic Compose probe
passed fresh startup, upgrades from schemas 9–12 to 13, and PostgreSQL
18 to 19 cutover for both `18/docker` and `legacy/main`.

Trivy `0.76.2` used database schema 2, updated at 01:04:49 UTC on
2026-11-28. The four image reports and two Cargo reports passed the build
and stable release policies. The maintenance report found zero
advisories. A read-only container check confirmed both `gosu` paths were
absent, `libxml2` was at `2.13.9-r5`, and PostgreSQL 19.0 and 18.7 both
ran as UID/GID `70:70`.

| Role | Audited AMD64v3 image ID |
| --- | --- |
| Serve | `sha256:8eb6fe88494f378c2aaf9eb3680822ab2799bf5a907090cc0240c97392fbb5e7` |
| Sync | `sha256:a90975b9a8765e44915b7fbe2c4dd433afbfbee0a43915ed01798338b919c39d` |
| Feed | `sha256:ea4c8e35ccad417600aacf33b85a2d541da5e305211520d326aa3f27226292be` |
| Maintenance | `sha256:2644d52b7c1308db0117d7db681ce69fdd1c768122b95f337b0f9ccebb45dd54` |

Rootless Minikube v1.39.0 on Kubernetes v1.37.0 used the same AMD64v3
maintenance image. It migrated schema 12 to 13, verified the backup by
restoring it, and preserved the catalog and single backup on repeat
startup. The probe removed its namespace and profile.

An emulated ARM64 build verified the aarch64 APK and ran both PostgreSQL
binaries as `70:70` with `libxml2` `2.13.9-r5` and both `gosu` paths
absent. Native ARM64 release qualification remains pending.

## PostgreSQL-native search

The schema 13 search executor uses the existing document lexeme and
relationship indexes. PostgreSQL selects matching RFCs and counts coverage
over the same generation and policy snapshot. The hybrid executor still
charges its document, read, and comparison budgets for exact full-text
predicates. Both paths use the existing generation fences and signed
cursors. [Search DSL](search.md#coverage-pages-and-excerpts)

The pre-change Phase 4 benchmark used revision `90af77b4030b` and a
10,000-RFC private fixture. Its absent relationship query stopped at 512
evaluated documents per page. The paired run drove the previous and
candidate executors against the same fixture and compared complete result
chains with different page boundaries.

| Query on the 10,000-RFC fixture | Previous calls | Native calls | Previous time | Native time |
| --- | ---: | ---: | ---: | ---: |
| Absent relationship, through completion | 20 | 1 | 637 ms | 24 ms |
| Full-text token near the end, to first hit | 20 | 1 | 601 ms | 27 ms |
| Title token near the end, to first hit | 20 | 1 | 1,266 ms | 732 ms |
| Forward obsolescence, through completion | 20 | 9 | 604 ms | 212 ms |

The common title-token query had a 12 ms median after adding title-only
lookahead. A sparse title query still tokenizes the titles it must examine
and can exceed the 100 ms single-client goal. The 124-query independent
graph evaluator, five complete differential cursor chains, response-size
continuation, original-read measurement, and injected PostgreSQL spill
limit passed. The spill check verified recovery on a subsequent search.
The plans used the inverted lexeme index for both the rare single posting
and the common 9,982-posting term. The title-only common query visited 28
members in RFC ID order before stopping at lookahead. PostgreSQL also used
the inverse relationship and inbound obsolescence indexes.

The frozen Rust and all-feature checks, HTTP mutation smoke, and Phase 0,
Phase 5, and Phase 8 backup/restore probes passed. Phase 5 verified
native-search cancellation and an in-flight cursor rejection at the
rights-release fence. Timings and equivalence evidence came from private
fixtures.

The paired HTTPS capacity probe completed the 1,000- and 10,000-RFC
profiles at 1 and 16 clients with no request rejections. On 10,000 RFCs,
native p95 ranged from 27 to 64 ms with one client and 431 to 752 ms with
16 clients. Five of ten native query shapes exceeded the 500 ms goal
under concurrency. Hybrid p95 moved from 212 to 218 ms at one client
and from 1,039 to 1,024 ms at 16 clients.
The candidate used 49.2 MiB of aggregate temporary writes in the
16-client run, and PostgreSQL peaked at 128 MiB of sampled memory.
The late-token first call after PostgreSQL restart returned zero hits
with a continuation on the previous image and one terminal hit on the
candidate. Its warm SQL statement count fell from 54 to 26. The extended
report records the other statement counts, buffer plans, CPU, pool waits,
and cleanup. Official-corpus and production qualification remain pending.

A populated schema 13 Compose rehearsal replaced the previous Serve
image with the candidate and then rolled back using the same cursor key.
PostgreSQL, Sync, and Feed kept their container IDs and start times.
An injected Serve startup failure restored the prior image and the
previous PostgreSQL role setting. A repeated deploy kept the active
Serve instance. Fresh Compose provisioning and the schema 12 to 13
upgrade and repeat startup also passed. The first startup-suite attempt
timed out launching a fixture digest helper before migration. The replay
completed all three cases. [Deployment procedure](deployment.md#upgrade-existing-volumes)

The Minikube rehearsal resumed the same search cursor through replacement
and rollback while PostgreSQL, Sync, and Feed kept their pod identities
and restart counts. It also verified rights restrictions across two
Serve replicas and retained authenticated Feed publications. The replay
used separate capped ext4 fixtures and waited for the Service endpoint
to accept connections after each replacement.

## Byte-trigram exact search

Schema 14 adds sealed postings keyed by verified original TXT digest. The
hybrid executor uses the postings to avoid comparisons and still verifies
the original bytes before deciding an exact predicate. SQL-native searches
retain their existing execution path. Search exposes bounded legacy,
conservative, and expanded profiles through Serve configuration.

The online deployment path rolls Serve and Sync against schema 13, verifies
an independent live backup, and applies additive SQL while PostgreSQL and
Feed remain running. Sync then builds from the local mirror under the
deployment's disk allowance. Search can serve any generation with mixed
index coverage and retains v2 cursors. [Deployment](deployment.md#upgrade-existing-volumes)

The frozen Rust gate, all-feature Clippy and tests, 258-case HTTP mutation
probe, Phase 0 Compose isolation, and documentation link checks passed.
Phase 4 verified index seals, scoped writer privileges, strict result and
coverage parity on byte and mixed expressions, and corrupt-original UNKNOWN
behavior on the private fixtures.

A populated Compose rehearsal with the earlier Serve and Sync binaries
verified the exported backup and preserved the PostgreSQL and Feed
container identities. The fixture sealed 11 authorized digests in about
624 KiB of PostgreSQL tables and indexes. Restart-free index disable and
resumption preserved the pinned cursor and existing backup.

Minikube v1.39.0 with Kubernetes v1.37.0 verified the stopped schema 12
to 14 upgrade, backup restore, and repeated startup. A separate live
schema 13 to 14 probe held an existing Serve-role database reader across
DDL, observed schema 14 on that connection, and verified PostgreSQL's
start time was unchanged. The disposable profile and namespace were
removed.

The final-image Compose replay sent 75 pinned exact-search probes during
migration and observed one interruption sample during Serve replacement.
It exercised pre-commit image recovery, a streamed live backup restore,
backfill, index disable, and automatic repair of a deliberately damaged
derived seal. The cursor continued across the schema change and index
disable.

The full Phase 4 replay passed on the final fixture image. It compared 124
generated and known expressions with the independent graph evaluator. On
the 10,000-member fixture, a 64-literal absent-byte query evaluated 60
RFCs before the fallback comparison budget stopped it and 188 RFCs with
sealed postings. Both first pages had zero hits and a continuation. Live
verification still read each authorized original that was evaluated.

Phase 5 passed original-byte reads, search snippets, ripgrep, buffered
rights revocation, stale cursors, and database session cleanup. The Phase 8
destructive restore rehearsal verified 17 original blobs and 814 stored
ranges. Its clients passed the wire checks against the restored stack.

On the 10,000-member capacity fixture, first-page exact TLS returned
three hits for legacy fallback and both raised profiles. Legacy fallback
evaluated 370 RFCs in 80 ms, conservative evaluated 731 in 136 ms, and
expanded evaluated 1,452 in 233 ms. Both raised profiles recorded
zero `search_unavailable` responses at 1, 4, 16, and 32 clients. Many
fixture members share the same original digest. Production index size
and latency remain unqualified.

Both raised profiles exceeded the 10% native-query p95 allowance at low
concurrency. At one client, token p95 rose from 64.73 ms with legacy
fallback to 84.19 ms with conservative. Relationship p95 rose from
39.16 ms to 67.11 ms with expanded. Both raised profiles reduced those
native p95 values at 16 and 32 clients. Keep the legacy budget default
and make the raised profiles explicit server settings.

The completed five-profile matrix recorded zero `search_unavailable`
responses. Conservative returned 1,815 resource-limit responses across
its four load tiers and expanded returned 1,851. Expanded fallback
returned 1,817 and reached the same TLS hit count and logical coverage
as indexed expanded. The fixture's two index tables and their indexes
occupied 598,016 bytes.

A focused replay used the final two-request admission safeguard with the
indexed legacy profile. It recorded zero `search_unavailable` responses
and returned 0, 55, 550, and 1,210 resource-limit responses at 1, 4, 16,
and 32 clients respectively. Both native workloads completed successfully
at each tier and stayed within 10% of legacy fallback p95 in this replay.

## Internet-Draft Phase 9

The Phase 9 checkout baseline was `9831dc6` with schema 14. The work
adds a bounded opt-in probe, a source and capacity report, and an ADR
proposed for maintainer review. Production behavior, migrations, and
public schemas are outside Phase 9. [ADR](decisions/0013-internet-draft-corpus.md) · [Evidence and compatibility matrix](phase9-discovery.md)

| Check | Observed result |
| --- | --- |
| `python3 -B scripts/phase9/upstream.py --self-test` | Passed output, wall-clock, pacing, throttling, response-size, malformed listing, pagination, comparison, typed edge, and synthetic removal checks. |
| `python3 -B scripts/phase9/upstream.py --live` | The first attempt stopped on a local subprocess header type error. The authorized replay listed 183,619 canonical revisions and 14.17 GiB of TXT and XML. All ten named artifacts agreed byte for byte. Three Datatracker query forms returned HTTP 400 and the replay reported an incomplete result. |
| Targeted Datatracker follow-up using the probe's client and parsers | Schema-supported ID order, two five-row pages with an unchanged first-page recheck, revision event dates, a replacement edge, and a Draft-to-RFC publication edge were verified. The end-to-end replay and follow-ups used 43 HTTPS starts in total. |
| `scripts/phase0/check-rust.sh` | Passed formatting, frozen build, Clippy, workspace and documentation tests, documentation warnings, and the MCP wire checks with Cargo output under `/tmp/rust/target`. |
| `python3 -B scripts/phase0/integration.py --context rootless --project <disposable-image-prefix>` | Passed after retrying with a valid image prefix. The generated prefix on the first attempt produced an invalid image reference before runtime setup. The replay verified MCP behavior, PostgreSQL TLS, roles, restart and locks, exact rsync, and worker confinement including Landlock ABI 8. |
| `python3 -B scripts/ci/check-doc-links.py` | Passed. |

Maintainer review, historical filename exceptions, operation-specific
rights approvals, and production index, WAL and throughput measurements
remain open. Upstream rate-limit thresholds and archive-wide dual-source
agreement were not established. Minikube and mixed-workload qualification
belong to the later runtime phases. [Acceptance by phase](decisions/0013-internet-draft-corpus.md#acceptance-by-phase)

## Internet-Draft Phase 10

Schema 15 adds independently sealed Draft generations and a separate
publication sequence, jobs and outbox. RFC and Draft generations share the
ID allocator, reader fences and canonical blob store. The Draft fixture
driver exercises real staging, publication and recovery. Draft acquisition
and public exposure follow the later phase gates. [Architecture](decisions/0013-internet-draft-corpus.md) · [Upgrade](deployment.md#upgrade-existing-volumes) · [Paired backup](publication.md#backup-and-restore)

The identity and lifecycle commits are `8682a83` and `345310b`.

The December 1 review listed 265,207 TXT/XML files matching current naming
rules and 269 other Draft-like TXT/XML files. Among the 269, 219 had a
noncanonical series spelling, 48 had a nonnumeric suffix, and two had a
numeric suffix of another width. The bounded run used one official
metadata-only rsync listing and 36 HTTPS metadata requests. It
corroborated four exact paths against revision events and HTTPS headers.
The other 265 remain unclassified or excluded, including a one-digit
filename that overlaps an existing canonical revision. The review
established identity and addressing for four files. Source byte agreement,
archive-wide coverage and rights remain later-phase evidence.
[Exact filename mappings](decisions/0013-internet-draft-corpus.md#reviewed-historical-filenames)

| Check | Observed result |
| --- | --- |
| Offline Rust and MCP wire gates, all-feature Clippy and tests | Passed, including the original RFC manifest encodings for formats 1–5. |
| Phase 0 rootless Compose integration | Passed PostgreSQL TLS and role checks, wire behavior, source parity and runtime confinement including Landlock ABI 8. |
| Phase 10 disposable Compose and Minikube | Passed fresh and populated installs, failed migration recovery, retained RFC MCP and cursor parity, Draft publication and rollback, pre- and post-commit interruption, role and range rejection, both directions of shared CAS reachability, checkpoint and reader pins, and interrupted deletion replay. A verified mixed backup restored both corpora. The restored ready Draft published at sequence 16, and allocation resumed above both corpora's generation IDs. |
| Paired downgrade on Compose and Minikube | Passed with the Serve image built from the exact Phase 9 baseline `da159c4`. The restored schema-14 pair returned the original RFC MCP contract and exact bytes. |
| Documentation, workflows and HTTP smoke | Markdown links and `actionlint` passed. The HTTP smoke completed its 258-case mutation run. |
| Defensive diff review | Reviewed corpus ownership, SQL grants, proof seals, CAS reachability and restores directly. The Codex Security workbench opened the runtime diff but could not persist artifacts because the managed Codex state parent is group-writable. |

Run the focused lifecycle matrix with matching image tags and fixture
images:

~~~sh
python3 -B scripts/phase10/integration.py --image-prefix "$prefix"
python3 -B scripts/phase10/integration.py --image-prefix "$prefix" --minikube-profile "$profile"
~~~

Use a disposable Docker Minikube profile with `MINIKUBE_HOME` and
`KUBECONFIG` under `/tmp`. The probes use synthetic Draft bodies and a
private RFC fixture corpus. Pass `--schema14-serve-image` with the image
built from the pre-change revision to rehearse the paired downgrade.
Hosted amd64 and arm64 CI runs the Compose case. Production upgrade and
activation are separate operations.

### Schema-15 Compose probe fixes

Phase 4 retained a schema-14 history assertion after the schema-15 migration
landed. The probe now compares the complete ordered history with the schema
target reported by the Serve image. The outdated assertion stopped the hosted
probe before its search checks. [Phase 4 amd64 CI](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/46671976486/job/142744208819)

Local Phase 0 and Phase 4 passed through the CI runner on rootful and rootless
Docker. Both used the same verified native amd64 image bundle and a non-root
host caller. Phase 4 exercised schema-3 rejection, repeatable migration and
legacy-row preservation, then compared 124 queries with the independent graph
evaluator. The offline Rust and MCP wire gate and Markdown link check passed.

Both hosted Phase 10 jobs completed the restore and MCP parity checks, then
failed when the host tried to remove the private directories inside the
restored mirror. The probe now empties each disposable restore mirror through
the Compose volume administrator before removing the host scratch directory.
[Phase 10 amd64 CI](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/46671976486/job/142744208768) ·
[Phase 10 arm64 CI](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/46671976486/job/142735986567)

Local Phase 10 passed through the CI runner on both Docker engines with the
same native amd64 bundle. The paired schema-14 downgrade also passed on both
engines with the same Serve image built from `da159c4`. Both restore paths
preserved RFC MCP parity. All four runs exited successfully and removed their
scratch directories. The corrected probes were verified locally on amd64.

## Internet-Draft Phase 11

Schema 16 adds private, resumable Draft sample acquisition to Sync. The
daemon uses a named daily window with a durable request budget, exact
HTTPS and rsync byte comparison, a closing inventory recheck, and separate
Datatracker coverage. Live sample bodies are transient. Phase 11 records
Draft archive removals under the existing shared rights epoch and adds
export and replay of both restriction ledgers.
[Private acquisition](ingestion.md#private-internet-draft-acquisition) ·
[Ledger replay](source-policy.md#draft-restrictions-and-ledger-replay)

The acquisition scope is the explicitly configured sample. The first
window establishes source evidence and later windows refresh it. This
phase does not qualify archive-wide transfer or durable retention of
official originals. Live automatic removal requires an official marker
template with corroborated evidence. Until then, Sync holds suspected
markers for review and the private operator command records verified
removals. The synthetic replay exercises automatic recording.

| Check | Observed result |
| --- | --- |
| Offline Rust and MCP wire checks, all-feature Clippy and tests | Passed, including the new acquisition, Datatracker, inert legacy XML, and RFC-priority unit checks. Markdown links and `actionlint` passed. |
| Phase 0 rootless Compose | Passed MCP wire, database TLS and roles, upstream fixture TLS and exact rsync, and Landlock ABI 8 and seccomp checks. |
| Phase 11 rootless Compose | Passed the committed-checkpoint restart, exact TXT and independent XML comparison, absent format, disagreement quarantine, synthetic removal, cooldown recovery, correction approval and recheck, a newly available original, metadata drift, and shared ledger replay. |
| Phase 10 rootless Compose and paired restore | Passed retained RFC and private Draft lifecycle checks. Restored a verified paired backup at rights epoch 2 and replayed a newer Draft restriction to epoch 3 before reopening Serve. |
| Rootless Minikube | Passed fresh and populated schema setup, preserved RFC MCP and retained Draft reads, checked private Draft acquisition and a mismatched pair, and restored the mixed corpus with its Draft restriction and shared epoch. |
| PostgreSQL 19 fresh migration and role check | Applied schema 16 in an isolated container. Sync recorded an exact-revision restriction under the rights fence and a duplicate returned the same epoch. |
| Official two-revision Compose sample | The first window matched all four transport pairs and found stable Datatracker pages. Its XML structural check rejected both legacy DTD declarations. After adding bounded lexical parsing, the replay verified both TXT/XML pairs and both revision dates with stable inventory and complete metadata within the named scope. It used 18 HTTPS starts, two metadata-only lists, and 1,427,403 artifact bytes per transport. |
| Live Datatracker capability checks | Seven paced GETs confirmed bulk document and event filtering, numeric ID order, bounded state listing, and filtered relationship queries. Ordering the state resource by slug returned HTTP 400. The implementation uses its bounded one-page form. |
| Codex Security diff and defensive review | The workbench opened the diff but rejected the first artifact write because its state parent was group-writable. Read-only review found and addressed closing-inventory checkpoint loss, incorrect fixture egress, an exact-key SQL constraint mismatch, and the need to recheck a restriction between transfers. |

The fixture replays are available through `scripts/phase11/integration.py`
and `scripts/phase10/integration.py`. The Phase 11 runner's explicit
`--live` mode uses the reviewed two-revision sample. The deterministic
Compose matrix runs without official network access.

### Automatic upgrade probes for schema 16

CI run `46785687410` reached schema 16 on both architectures. The shared
Compose probe still expected a schema 15 completion message. The probes
now take the target from the numbered migrations and check both the
maintenance log and the database history in Compose. The default Compose
matrix includes a populated schema 15 source with an in-progress Draft
generation and job.
[amd64 job](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/46785687410/job/143142336337) ·
[arm64 job](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/46785687410/job/143139477069)

The first local replay passed the same-major upgrades and reached schema 16
on the PostgreSQL 18 import. The HTTPS read then failed because the fixture
leaf omitted the Authority Key Identifier. The fixture now sets the CA and
leaf key identifiers explicitly. Strict OpenSSL validation accepts the
correct chain and still rejects the wrong CA and hostname.

The offline Rust and MCP wire gate passed. The native amd64 Phase 0
Compose probe passed, including its verified database and fixture TLS
checks. The `auto-upgrade` replay passed fresh startup, each schema 9 through 15
upgrade to 16, and both PostgreSQL 18 import layouts. The schema 15
case preserved the building Draft generation and job, left its pointer
unpublished, and reused the verified backup and running PostgreSQL on
the second startup.

Disposable rootless Minikube 1.39.0 on Kubernetes 1.37.0 verified the
schema 12 to 16 backup and repeated startup. The historical schema 13
to 14 check preserved the live PostgreSQL server and its reader.

## Internet-Draft Phase 12

Schema 17 adds exact revision-and-artifact approvals, operation-specific
Draft denials under the existing rights epoch, and sealed format-7 Draft
generations. The daily sampler can stage named, rights-approved originals
privately after a stable verification window. Format-6 manifests remain
readable as historical evidence. The five RFC tools retain their public
contract. [Rights and operation matrix](source-policy.md#exact-draft-approvals) ·
[Private staging](ingestion.md#daily-private-draft-staging) ·
[Storage and indexing](storage.md#draft-rights-and-indexes)

| Check | Observed result |
| --- | --- |
| Offline Rust and MCP wire gate, all-feature Clippy and tests | Passed. The Draft cursor fixtures cover expiry, generation, exact revision, and rights epoch. The historical classifier tests cover a date boundary and require review for recognized legends. |
| Native amd64 rootless Compose Phase 0 and Phase 5 | Passed MCP discovery and wire contracts, PostgreSQL TLS and roles, audited RFC exact-byte reads, buffered revocation, stale cursors, and worker confinement with Landlock ABI 11. |
| PostgreSQL 19 fresh and repeated installation | Reached schema 17 on both runs. Sync accepted a valid notice span, rejected an out-of-bounds span, advanced an exact-revision denial, and rejected the earlier response epoch. |
| Automatic Compose upgrade from populated schema 16 | Passed. Maintenance verified a paired backup, preserved the building Draft generation, checkpoint and existing restriction, then reopened Serve and repeated startup without another migration. |
| Phase 12 rootless Compose | Passed a populated-schema-16 migration, a committed-checkpoint restart, repeated daily staging, exact CRLF/form-feed/non-UTF-8 and Unicode reads, notice-bearing pages and snippets, SQL and confined regex checks, response suppression during revocation, retained reads, denied rollback, and ordered ledger replay. |
| Phase 10 rootless Compose | Passed legacy manifest and private Draft lifecycle checks, shared CAS reachability, paired mixed-corpus backup and restore, and RFC MCP parity on schema 17. |
| Phase 11 rootless Compose | Passed restart, disagreement, removal, cooldown, correction, and ledger checks. The first replay injected metadata drift after the tracker had already sealed its facts. The corrected fixture injects drift in a separate window before the tracker recheck. |
| Official two-revision replay | Both TXT/XML pairs agreed byte for byte, with stable closing inventory and revision-specific Datatracker evidence. The replay made 18 HTTPS starts and two metadata-only listings and compared 1,427,403 artifact bytes per transport. Each artifact produced a TLP 5.0 proposal awaiting review. The sampler left no originals in CAS or Draft indexes. |
| Rootless Minikube | Passed fresh and populated upgrades, private format-7 staging and publication, RFC-to-Draft and Draft-to-RFC cursor invalidation, verified paired backup and restore, and newer mixed ledger replay before reopening Serve. |

The first native Docker build reused an incompatible application cache and
failed at Draft type imports. An isolated BuildKit builder compiled the
pinned images together. The first Minikube pass restored the format-7
pair and exposed an unsigned RFC identifier bound to a PostgreSQL integer
during mixed ledger replay. The binding now uses the validated signed
identifier, and the Compose case replays both kinds of entries.
The deterministic Phase 12 Compose case is wired
into the native CI matrix. Local qualification applies to the named sample
scope. The source-policy matrix requires separate recorded approval for
any official durable retention and each disclosure operation.

## Internet-Draft Phase 13

Schema 18 seals reviewed metadata and typed relationship facts in format-8
Draft manifests. Metadata receipts also cover known revisions without
TXT. The six opt-in tools share the existing MCP transport and current
rights fence. Format 6 and 7 remain readable through the private tools.
[Public contract](mcp.md#internet-draft-research) ·
[Metadata review](source-policy.md#draft-metadata-approval)

| Check | Observed result |
| --- | --- |
| Offline workspace and all features | Passed the Rust gate, Clippy, workspace and documentation tests, and the MCP wire probe. The HTTP mutation suite completed 258 cases. The five RFC schema definitions equal the baseline, and all eleven tool schemas validate. |
| PostgreSQL 19 and rootful Phase 0 | A disposable fresh installation reached schema 18 and the three public Draft views were readable by Serve. Phase 0 passed the service images, database credentials and grants, confinement, and MCP transport. |
| Rootful Compose Phase 5 | Passed RFC exact-byte reads, retained cursors, retirement, buffered revocation, and database restart recovery. |
| Rootful and rootless Compose Phase 13 | Passed discovery, all six tools, metadata-only history, latest-known and active-only selection, exact and token search, typed RFC links, original-byte paging, regex coordinates, current denials, and cursor substitution checks. A rootful replay also suppressed exact and regex matches from a corrupt canonical original. |
| Rootless Compose Phases 10 and 12 | Passed private publication and rollback, shared CAS and reader fencing, paired mixed-corpus backup and restore, legacy format-7 reads, and current restriction ledger replay. |
| Minikube schema 17 to 18 | Passed the maintenance upgrade with a populated RFC table and an in-progress Draft generation. The verified backup and the second startup preserved the building generation. |
| Rootless Minikube mixed-corpus matrix | Passed fresh and populated installations, preserved RFC responses and cursors, restored format-7 and format-8 pairs, and replayed newer denials. Checked default and enabled discovery, read-only grants, and cursor substitution in both directions. |
| Official Datatracker metadata | Eight paced requests returned HTTP 200. Rechecks were stable for the three named series, the six basic states, and the outgoing and incoming relationship queries. The replay observed active-state evidence, a replacement link, and the series-level RFC 9000 publication link. It used metadata requests only. |

The local gates used `scripts/phase0/check-rust.sh`, the frozen all-feature
Cargo checks, `scripts/phase8/http-smoke.py`, and the native Compose
runner. The populated Minikube upgrade used
`scripts/https-discovery/minikube_upgrade.py --source-schema 17`.

The sample establishes the observed relationship and state wire forms.
Production activation and full-archive qualification remain later gates.

The first format-8 Minikube restore stopped before PostgreSQL initialization.
The fixture now creates and assigns the restore directory to the database
user before mounting it. The full replay then restored the format-8 pair
and reopened the same Draft catalog.

## Internet-Draft Phase 14

Schema 19 adds durable delivery for authenticated Draft publication and
rollback notifications. Sync preserves the independent Draft sequence and
replays the historical journal. Serve verifies each event against committed
database state while retaining database-backed reads and the current rights
fence. Draft acquisition yields to RFC jobs and defers under disk pressure.
An enabled Draft sampler reports incomplete refreshes and warns after 24
hours without verified coverage. Serve can continue using a previously
published format-8 generation. [Draft exposure](deployment.md#internet-draft-exposure) ·
[Private notifications](control.md#draft-publication-notifications) ·
[Paired recovery](publication.md#backup-and-restore)

| Check | Observed result |
| --- | --- |
| Offline Rust and HTTP | Passed formatting, frozen build, workspace and all-feature tests and Clippy, docs, the MCP wire gate, and the 258-case HTTP mutation suite. A focused test confirmed that a Draft worker ignoring cancellation is reaped at the five-second timeout. |
| Rootful Compose | The populated schema-18 fixture kept both pointers, retained generations, a ready Draft, a checkpoint and mixed restrictions. The interrupted migration left schema 18 intact. Retry replayed both historical Draft events and recovered after terminating the Sync leader backend. A restored pair replayed a newer restriction before Serve reopened. A capped mirror produced a staging `ENOSPC`, which rolled back the transaction. Staging then succeeded on the normal mirror. |
| Minikube schema 18 to 19 | A disposable rootless profile verified the paired backup of a populated source schema, kept a building Draft generation, and passed repeated startup. |
| Rootful Phases 0 and 13 | Passed image and runtime isolation checks, all six Draft tools, original-byte reads, corrupt-original handling, cursor fencing, buffered revocation, and ordered ledger replay. |
| Rootless Compose | Passed the schema-18 upgrade and replay, stopped-receiver retry, stable RFC reads and cursor, leader recovery, coordinator-contention rollback retry, and paired restore. Filling the private spool to just above the RFC floor deferred Draft acquisition before it opened a window. The local CI runner also verified acknowledgment replay and a signed rollback acknowledgment. |
| Rootless Minikube mixed-corpus replay | Passed fresh and populated storage, shared CAS and GC, retained RFC reads, reviewed Draft staging, scoped Draft exposure, and format-7 and format-8 restore. Replayed newer denials before reopening ingress. |

The Phase 14 Compose case is part of native amd64 and arm64 CI. The
disposable local runs used the same pinned native image set. The
`scripts/phase8/capacity.py --draft-comparison` probe runs paired
10,000-RFC fixtures at 1, 4, 16, and 32 clients. The mixed profile adds
a Draft client and three bounded staging attempts during each sampled
interval. Both profiles use the same durable RFC retry window. An early
run started with the ordinary RFC scheduler active and saw the shared
coordinator defer Draft staging.

| Concurrent RFC clients | RFC-only successful calls | Mixed successful RFC calls | RFC-only search p95 (ms) | Mixed RFC search p95 (ms) |
| --- | ---: | ---: | ---: | ---: |
| 1 | 55 | 55 | 91.40 | 91.02 |
| 4 | 220 | 220 | 91.60 | 93.81 |
| 16 | 777 | 761 | 142.83 | 157.03 |
| 32 | 1,071 | 1,072 | 186.77 | 199.36 |

Every RFC tool made progress at each tier and the stack recovered after
the load drained. Both profiles stayed within eight Serve database
sessions and two regex workers. Peak sampled Serve memory was 10.96 MiB
for RFC-only and 12.50 MiB for mixed traffic. Mixed staging finished in 0.148–1.919 seconds across
12 attempts. At 32 clients, the mixed run recorded 422 HTTP 429 responses
and 266 resource-limit responses from RFC calls. An earlier saturated
trial also recorded an RFC table availability error and a Draft staging
deferral while the rights fence was in use. The comparison records both
outcomes separately from successes.

The local evidence covers synthetic reads, staging, and recovery.
Concurrent live RFC and Draft acquisition and production capacity remain
Phase 15 qualification.

## Internet-Draft Phase 15

Schema 20 adds the private archive queue, review evidence, daily budget
reservations, and resumable verification of sealed batches. The archive
manifest records the closing inventory and rights epoch. Sync schedules
private refreshes using spare RFC capacity. Serve requires a published
format-9 archive for normal Draft exposure. Existing reviewed samples
require an explicit `allow_sample` setting.
[Archive operations](ingestion.md#private-archive-backfill) ·
[Activation checklist](release-readiness.md#internet-draft-archive-activation)

| Check | Observed result |
| --- | --- |
| Offline Rust and HTTP | Passed the Rust workspace and MCP wire gate, all-feature Clippy and tests, and the 258-case HTTP mutation probe. Documentation links and workflow lint passed. |
| PostgreSQL 19 and rootless Phase 0 | Fresh schema 20 and the archive status and verification functions passed in disposable PostgreSQL. The Phase 0 image and TLS checks passed with Landlock ABI 11, seccomp, and descriptor confinement. |
| Rootless Minikube | A populated schema 19 deployment advanced to schema 20. The maintenance probe verified its paired backup, preserved the RFC and building Draft rows, and passed repeated startup. |
| Rootless Phase 15 Compose | Passed the populated upgrade, pause and resume, interrupted-batch recovery, exact review and retry, inventory drift, shared GC pin, sequence-checked format-9 publication, TLS MCP original-byte read, and paired restore with newer ledger replay. An earlier replay exposed a mismatch between the Sync preflight allowlist and PostgreSQL's individual privilege rows. |
| Rootful Phase 15 Compose | The same native image bundle passed the archive replay, TLS MCP read, and paired restore with newer ledger replay. Fixture GC took 0.595 seconds and paired restore with replay took 9.708 seconds. |
| Rootless Phase 15 coverage follow-up | Replay on the updated Sync image passed with a Datatracker-known revision absent from both artifact formats and a vanished unmapped filename. Both required explicit coverage review before sealing. Fixture GC took 0.657 seconds and paired restore with ledger replay took 14.854 seconds. |
| Existing regression probes | Passed the Phase 4 search and independent graph evaluator, Phase 6 acquisition and authenticated control, Phase 8 paired RFC restore and original-byte MCP reads, and the Phase 13 reviewed sample tool contracts. Phase 9 passed all eight offline source probes. |
| Official two-revision sample | Both TXT/XML pairs matched byte for byte with stable inventory and complete sample-scoped Datatracker evidence. The replay made 18 HTTPS starts and two metadata-only listings and compared 1,427,403 artifact bytes per transport. Canonical blob and Draft index counts stayed at zero. |
| Native amd64 image audit | Generated SBOMs and dependency, license, vulnerability, and redacted secret reports. The Cargo locks and secret scans had zero matches. Each candidate service image had seven high package matches. The separately pinned PostgreSQL image had one critical and 39 high matches. Release triage remains open. |
| Codex Security | The diff opened. The managed output parent permissions blocked the first canonical artifact, leaving the persisted diff review incomplete. |

The official sample used the documented transient inspection basis for
those two revisions. The IPMC continued to describe the TLP 6.0 transition
as provisional at the time of the replay.
[Sample rights basis](phase9-discovery.md#rights-review) ·
[IPMC technical legal provisions](https://www.ietf-ipm.org/tlp/)

Production readiness requires complete classified source and rights
coverage, release-host recovery and capacity evidence, and explicit
operator authorization. The Phase 15 fixtures use synthetic originals
and synthetic approval references. The exact-commit hosted image and
publication gates follow the release checklist.

### Archive backfill capacity

The native amd64 rootless run used the `afddf29` runtime image set, a
10,000-RFC fixture, the fixture-enabled Sync daemon, and 60-second
measurement windows. Each mixed tier added a Draft client. The archive
worker classified 22 of 49 entries and reserved 384 HTTPS starts across
eight batches. The reservation count is the daily budget charge. The
official sample above records actual upstream starts and payload bytes.

| Concurrent RFC clients | RFC-only search p95 (ms) | Mixed RFC search p95 (ms) | RFC-only errors | Mixed RFC errors |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 83.97 | 83.42 | 0 | 0 |
| 4 | 91.68 | 99.63 | 0 | 0 |
| 16 | 151.98 | 158.89 | 471 | 428 |
| 32 | 181.77 | 187.49 | 2,771 | 2,804 |

The 16-client p95 gate failed for `list` (73.84 → 90.42 ms), `get`
(72.28 → 93.31 ms), and `table` (78.29 → 90.97 ms). These increases
exceeded 10%. Both profiles stayed within eight sampled Serve database
sessions. Peak PostgreSQL memory was 273.86 MiB for RFC-only and
315.38 MiB for mixed traffic. The two profiles wrote 346,608 and
2,358,024 WAL bytes respectively. The mixed fixture grew the database
by 638,976 bytes and the measured Draft index data by 643 bytes. CAS
size was steady. Each profile observed one terminal RFC job and no
successful RFC job, leaving freshness unqualified. The observed
performance keeps production backfill and public activation gated.

## RFC status and numbered-section feature baseline

This is checkpoint 0 for the additive RFC status-filter and numbered-section
retrieval work, not a replacement for the earlier infrastructure Phase 0.
The reference source is commit `e04d6f57255e21fcd390d460487e6b2836ee37da`,
with storage schema 20. Neither `status::"VALUE"` nor
`get.section_number` is implemented at this checkpoint.

### Stored data and read paths

| Area | Existing implementation and constraint |
| --- | --- |
| Catalog status | `crates/sync/src/xml.rs` extracts `current-status` using `cat_text` (trim and omit empty values); Sync's member insertion in `crates/sync/src/lib.rs` stores the status on the generation member. `Search::list` in `crates/search/src/reads.rs` returns the stored value, including null. Publication-time status and obsolescence evidence are not substitutes. |
| Indexed section labels | `crates/sync/src/text.rs` parses numbered headings and appendices, constructs parent ranges including descendants, and skips duplicate labels while marking coverage partial. Sync persists `Section.number` in `display_number`. `Search::table` returns the number and ranges even when policy omits heading text and original heading bytes. |
| Storage | `migrations/0001-storage.sql` defines nullable `generation_documents.current_status` and `sections.display_number`. Membership has a generation/RFC primary key; section IDs and ordinals are unique per document version, but display numbers are not. There is no dedicated status/number index; the existing keys scope comparisons. Serve already has SELECT on both tables. |
| Grammar and fingerprints | `Parser::rfc_predicate` in `crates/search/src/query.rs` accepts text, relationship and obsolescence predicates, not categorical status. Draft parsing is separate. `Plan::fingerprint` in `crates/search/src/sql.rs` uses BLAKE3 over `rfc-search-arguments-v1\0`, big-endian limit, snippets flag, length-prefixed SQL Boolean expression, and leaf encodings (text tag 0, relation tag 1, obsoleted tag 2). Existing enum discriminants and first-occurrence leaf order are part of these bytes. |
| Native search | `compile_native` in `crates/search/src/sql/native.rs` evaluates nullable predicate facts over pinned members. The title-only `compile_titles` shortcut assumes all facts definite. The general path selects one extra matching RFC and aggregates coverage by intervals; `Coverage::add_interval` in `engine.rs` counts accepted hits and final tail, not an unreturned lookahead. |
| Hybrid search | `Plan::compile` in `sql.rs` binds per-candidate predicates and exact full-text facts. `Scan::hybrid` in `engine.rs` bounds original verification and comparisons, then records consumed candidates through `Scan::record_coverage`. Its unknown non-text fallback currently denotes relationships; nullable status must not use that fallback. Both executors separate final UNKNOWN from masked leaf uncertainty. Snippets require positive full-text witnesses and applicable rights. |
| Section selection | `GetRequest::selector` in `reads.rs` accepts whole, section ID, exact heading or range; `select` performs document-version-scoped lookups and checks `ByteRange`. Heading lookup uses C collation and ordered, bounded ambiguity results. A future direct label lookup must share this path, not reparse TXT or consult an HTML anchor. |
| Public contract | `apps/schemas/tools.json` advertises the existing arguments and coverage shape; `apps/src/public.rs` dispatches typed requests and fits the serialized response. Preserve tool names, Draft opt-in, MCP revision and response/error compatibility. |

The TXT section parser is heuristic: contents, furniture, indented material
and code regions are skipped; malformed hierarchy or duplicate labels can
produce partial coverage, and non-UTF-8/NUL-containing sources have no section
index. Root labels may require a terminal dot in source headings or the
`Appendix ` prefix; the stored label omits the terminal dot. One uppercase
ASCII letter or digits followed by up to fifteen numeric components is
supported. A missing index entry is not proof of absence in the original.

### Compatibility invariants and regression hooks

- Preserve search cursor v2 JSON and the BLAKE3 query digest; document
  cursors have their separate v2 payload, binding the BLAKE3 hash of the
  serialized RFC ID and selector (`Whole`, `Section`, `Heading`, `Range`).
  Document state retains the version, selected range, next offset, page cap,
  and format. Both cursor types retain generation, publication sequence,
  rights epoch and expiry, with the existing bounded authenticated encoding.
  The fixed synthetic tests do not use deployment keys.
- `Search::read_generation` and storage's `GenerationReadGuard` retain
  generation-scoped read-only database and mirror fences until reads finish.
  Current rights restrictions, original digest verification, range coverage,
  required notices and the buffered-response rights check in the public
  transport remain authoritative. New selectors must not bypass these
  checks. Retain zero-based half-open offsets, text/base64 behavior,
  serialized response fitting and current pagination error behavior.
- Keep the anonymous read-only Streamable HTTP revision `2026-07-28`,
  request deadlines, pool admission, rate limits, role grants, worker
  confinement, 8 KiB query/4 KiB literal/128-node/16-level/64-term limits,
  native and hybrid profiles, and catalog-only coverage. Neither feature
  requires adding catalog-only RFCs or Drafts to RFC membership.
- Test-only golden vectors in search pin 21 legacy query/argument hashes,
  all four selector JSON encodings and hashes, v2 cursor payloads and
  legacy search coverage response shape. Sync tests characterize catalog
  status, duplicate section labels, hierarchy and original ranges.
  Existing byte-mode and original-section tests remain applicable.
  The Phase 5 fixture also exercises repeated versus omitted section
  selectors on continuation.
- Existing CI entry points are `scripts/phase0/check-rust.sh` and
  `scripts/ci/docker-e2e.py` via the workspace and Compose workflows.
  Phase 4's text/snippet, byte-index, pagination and independent graph
  oracle tests cover search; Phase 5's wire, reads, publication and policy
  revocation checks cover selection; Phase 8 verifies paired restore and
  read compatibility; Phase 13 checks reviewed Draft research, exposure
  and cursor separation. Extend these gates in the later feature phases.

Existing stored data and SELECT permissions support a Serve-only approach;
no mandatory re-ingestion, storage format change or schema migration is
expected. This checkpoint changes tests and evidence only. The motivating
RFC 10024 appears in the checked-in rsync inventory, but its original TXT
is not a checked-in fixture. No live RFC 10024 acquisition or production
verification is part of this baseline.

### Observed local baseline

The locked dependency fetch, focused legacy tests (eight new tests and one
existing test matching the filter), `scripts/phase0/check-rust.sh` (95 test
passes including documentation checks), frozen all-target/all-feature
Clippy with warnings denied, frozen all-feature tests (95 passes),
`scripts/phase8/http-smoke.py` (258 deterministic HTTP mutations), and
`scripts/ci/check-doc-links.py` passed.

The Compose baseline used an isolated Buildx builder and the native
Linux amd64 bundle built from the clean reference revision. The same
bundle archive checksum and all eight image IDs were verified on load
to rootless Docker. The Phase 5 test runner was updated with the
test-only metadata and continuation assertions after the clean-reference
image build, before either engine ran that case. No deployment image or
service code was modified by the tests.

| Image target | Local image ID (SHA-256) |
| --- | --- |
| Serve | `c03a26a74add4256eb7bdc314ae6126c5b066bc171a6bd9c9d2b7a1333c0ee6b` |
| Sync | `1ffb11970f7005f0c7b4ca093a2b5398faef2e20c5b8a2e799e354d87a64eae9` |
| Feed | `c6bf67cd868aa3cbad07374fb3381bb3bbde4217a09915191113cfdf287e717c` |
| Phase 0 fixtures | `1417b547190b0eba1184cc0c95a4f8b710282429fff4f0902555d694e1db74cd` |
| Maintenance | `20b0e3af6458e17f5b6aa7dae2b5a520e2314b0ed29e87d7fc926aae5bc165aa` |
| Publication fixture | `775fb745b176a9d62399854e3086509785d3f8549d940143b899c43b56844539` |
| Search fixture | `7c5d66bc0ecdf1b0435654904bc8fa737e92cb8c35836738f1ff49e0a5177eb9` |
| Draft fixture | `719ba94a5e3c8dafa0efd523268961b2cccf1ff3cb500aaa6e8e11b334e01a2e` |

Bundle archive SHA-256:
`72107b50fdcb6f67a5b5800c7daa1ff605cc1b1f341b0e40b84119994b70425f`.
These are local image IDs, not registry publication digests.

| Existing Compose gate | Rootful | Rootless | Observed baseline |
| --- | --- | --- | --- |
| Phase 0 | Passed | Passed | MCP wire, service isolation, PostgreSQL TLS and grants, Landlock ABI 11 and seccomp. |
| Phase 4 | Passed | Passed | Native/hybrid semantics, independent graph oracle, cursor paging and coverage, exact index parity, corrupt-original rejection and bounded search. |
| Phase 5 | Passed | Passed | Stored status and indexed labels through MCP, original-byte and policy checks, omitted/repeated section selector equivalence, alternate selector rejection, publication/rollback/retirement, and rights-epoch fencing. |
| Phase 8 | Passed | Passed | Paired restore, verified 17 blobs, 814 ranges and three manifests per run; retained generations 1 and 2 readable, publication pointer/sequence 2/2, rights epoch 1. |
| Phase 13 | Passed | Passed | Six reviewed Draft tools, schemas, scoped rights, pinned continuations and current denial/ledger replay. |

All selected local baseline gates passed. Minikube was not required for
this test-only checkpoint; hosted CI, ARM64, live RFC 10024, image
publication and production operation were not tested. There is no
feature behavior to deploy at this checkpoint.

The probes completed their disposable project teardown. The task-specific
image tags, isolated builder and temporary baseline bundle/evidence tree
were removed after recording the sanitized results.

## RFC status filtering checkpoints 1 and 2

The metadata feature checkpoints build on the compatibility baseline
`f7336fa2ef1dc923af03263235185118f65c53f4`. These are additive search
checkpoints, not replacements for infrastructure Phases 1 and 2.

### Checkpoint 1: grammar and fingerprints

The RFC parser now accepts `status::"VALUE"` with a decoded 128-byte
printable-ASCII limit, ASCII space trimming and ASCII uppercase
canonicalization. It rejects malformed or blank labels with existing typed
query errors and byte spans. Draft grammar is unchanged. The fingerprint
uses new leaf tag 3 and a length-prefixed canonical label, retaining the
existing domain, all other leaf tags and Boolean serialization.

The focused all-feature search tests passed (24 tests, including the
new parser, error-span and independently assembled fingerprint encoding
tests). All 21 pre-feature fingerprint vectors and legacy cursor and
selector tests passed. Equivalent normalized labels share a fingerprint;
different labels and changed page arguments do not.

### Checkpoint 2: executor, coverage and public contract

Both native and hybrid predicates compare the generation member's nullable
`current_status` with a bound label using the same C-collation SQL expression.
No body or history join is added to metadata-only predicate evaluation; the
legacy title-only fast path is preserved. Absent or blank status is UNKNOWN,
including under negation. Status queries report an optional
`coverage.unknown_metadata` count and `incomplete_metadata` warning (only for a
nonzero count), separately from final UNKNOWN and incomplete text or relation
facts. Legacy responses omit the field and retain their previous warning
behavior.

The Phase 4 fixture uses a synthetic catalog with different current labels
and a supported second-generation publication changing RFC 102's label.
Additional synthetic graph members are assigned null, empty, space-only,
mixed-case, padded and unrecognized labels before their fixture generation
is sealed. No sealed historical metadata is changed by these tests. Both
Docker engines passed categorical equality, Boolean and masked-UNKNOWN
coverage, native/hybrid parity, limit-one pagination and final tails,
response and work-budget truncation, and zero original-open attempts and
zero original-byte reads for metadata-only queries with snippets requested.
A proposed-standard member with an incoming obsolescence edge remained a
status match. The catalog-only member was excluded. The fresh and retained
cursor queries observed their respective generation's current status,
including rollback. Retained legacy native and hybrid cursor chains resumed
in both directions between the pinned baseline fixture and current fixture
with equal results. The independent 124-expression graph oracle also passed
on both engines.

### Observed performance and compatibility

The 10,000-RFC search fixture was measured serially on each native Linux
amd64 engine. The table reports the median of six timed first-page requests
after one warmup; comparisons alternated the baseline and current driver
against the same database.

| Query | Rootful baseline / current (ms) | Rootless baseline / current (ms) |
| --- | ---: | ---: |
| `relation::references:1` | 23.50 / 22.63 | 22.44 / 21.64 |
| `in::fulltext:'tailfixture'` | 29.95 / 29.18 | 29.07 / 28.16 |
| `in::title:'graph node 18000'` | 820.45 / 828.17 | 873.56 / 836.08 |

The five legacy complete-sequence comparisons also agreed on hits, coverage,
warnings and catalog-only membership. New status-query medians and maxima
were:

| Query kind | Rootful median / max (ms) | Rootless median / max (ms) |
| --- | ---: | ---: |
| Status only | 18.94 / 20.39 | 16.59 / 17.60 |
| Status and title | 22.25 / 22.93 | 20.92 / 22.01 |
| Status and relation | 30.99 / 32.12 | 27.48 / 27.84 |

The status-only and title variants used numeric lookahead and interval
coverage; the relation variant evaluated all 10,000 members. The
`EXPLAIN (ANALYZE, BUFFERS)` output showed a generation-filtered member
scan, bounded selection and in-memory coverage aggregation, with no
original-source or text-index joins for status-only queries. The status-only
plan on rootful Docker evaluated 10,000 pinned members and excluded 33
members of other generations at the scan filter. No measured material
legacy regression or need for a status index was established by these
representative fixture runs. This is not a production throughput gate.

### Local qualification

The existing locked Cargo cache supported the frozen workspace gate
(98 test passes), all-feature Clippy with warnings denied, all-feature tests
(98 passes), the HTTP smoke (258 deterministic mutations) and the
documentation-link check. No dependency, storage schema, role, index or
corpus rebuild is needed. The exported RFC search schema admits the
optional coverage count; Draft tool contracts and direct number selection
remain unchanged.

A preliminary candidate build was discarded before qualification because a
Cargo cache shared with the baseline did not recompile changed sources.
The baseline and candidate were then built with isolated Buildx builders.
The candidate bundle contains the feature working tree based on the
baseline revision, not the unmodified baseline source. The same bundle
checksum and all seven image IDs were verified when loading it into
rootless Docker. The pinned pre-change search fixture image identity
was independently checked on both engines.

| Image target | Local image ID (SHA-256) |
| --- | --- |
| Serve | `2d6bdc2df6f1e72a5a860c6bdd24c422a60732f32eb73b2ba2a49e66ddc89b3b` |
| Sync | `a54110ad704a8d35ef777f82a875b7d79be7bd45489b485e226f32da3624918c` |
| Feed | `f5a05afa4cbfa294cd8bbb8d1a91ebcc214f389b5326d7e745bebc5540b87aee` |
| Phase 0 fixtures | `840ec0c446850e875831ac6cec899be4b19480fe85826f75729fa51ec70f6a0a` |
| Publication fixture | `d553ad5458c950edb8f2049c4425b4b417907b4bf49d8aadf6f052bd23a57d55` |
| Search fixture | `52d19def2046bc200f48e3c3db0b364cfe1208aace5a74f4789ac413520e454f` |
| Draft fixture | `5c5f0ff24798eb3f8a5210e1e0fa342864f8cf55db5cb8e6a4a3486baf211c19` |

Candidate bundle SHA-256:
`477499ee582c78426636d45791245edce2e360b67404306975c576beebc4b14e`.
These are local identities, not published registry digests. The baseline
fixture's Buildx manifest digest is
`52510d84dafdebe7f994a8ad6dfa7d63b7a074b1b63de9d1813ad0e1b36256`.

| Existing Compose gate | Rootful | Rootless | Observed result |
| --- | --- | --- | --- |
| Phase 0 | Passed | Passed | MCP wire, service isolation, TLS, role permissions and worker confinement. |
| Phase 4 | Passed | Passed | New status semantics, nullable metadata coverage, generation pinning, original-access counters, pagination and cross-image cursor and performance comparisons. |
| Phase 5 | Passed | Passed | Public schema and status filtering, legacy response shape, excerpt and internal-search restrictions, rights-epoch invalidation and existing byte/read contracts. |
| Phase 13 | Passed | Passed | Reviewed Draft tools and schemas, rejection of the RFC status DSL, existing authorization and cursors. |

All eight selected Compose probes passed. Source review confirmed user
labels are bound parameters in both executors, no new storage or write
privileges are used, and existing exact-search authorization, snippet
witnesses and generation/rights fences are retained. Full Phase 8 restore
and Minikube qualification were deferred by scope; hosted CI, ARM64,
production throughput, and live RFC 10024 were not tested. No release,
production ingestion or public Draft activation is authorized by this
checkpoint. Direct numbered-section retrieval remains deferred.

All disposable projects completed teardown. The task-specific image tags,
two isolated builders and temporary source/bundle/evidence directory were
removed after recording the sanitized results.

## RFC numbered-section retrieval checkpoint 3

This checkpoint extends the completed RFC status-filter work at
`99b991970a496e1c88440285a91637517bcd8b0d` with the direct
`get.section_number` selector. It is not a replacement for infrastructure
Phase 3.

### Implementation and compatibility

- RFC `get` accepts exact indexed numeric and appendix labels, for example
  `{"id":10024,"section_number":"4.1"}`. The 1–256 ASCII-byte grammar
  allows up to sixteen components and preserves leading zeros. The public
  input schema and runtime reject malformed labels and all six pairs of
  conflicting selectors.
- The bound equality lookup uses C collation, the guarded document version,
  ordinal order, and at most ten candidate rows. Missing and ambiguous
  indexed matches use the existing typed errors. The normal parser can
  discard duplicate numbered headings and report partial coverage; absence
  from the index does not establish absence from original TXT.
- The selector shares the existing byte-range, excerpt authorization,
  original digest verification, notice, encoding, pagination, response
  fitting, and rights-epoch paths. It has a distinct serialized selector
  fingerprint while retaining the four legacy selector encodings and v2
  document cursor payload. Continuations keep their saved range and version.
- No dependency, storage schema 20 migration, role grant, corpus rebuild,
  re-ingestion, production Sync change, or Draft tool change is required.
  A compatible Serve replacement enables the feature. Existing cursor keys
  and retained generations remain necessary for cursor compatibility.

### Observed local qualification

The locked dependency fetch, `scripts/phase0/check-rust.sh` (99 test
passes including document tests), frozen all-target/all-feature Clippy
with warnings denied, frozen all-feature tests (99 passes),
`scripts/phase8/http-smoke.py` (258 deterministic HTTP mutations),
standalone JSON Schema validation and `scripts/ci/check-doc-links.py`
passed.

The native Linux amd64 candidate bundle was built using a dedicated Buildx
builder from the feature working tree based on `99b9919`. Its runtime
changes are in signed commit `31c865e897e452bc0cfe68f64c8cdf815942fc21`.
The immutable baseline Serve image was built separately from the clean
`99b9919` checkout with a separate builder. The initial candidate load
correctly refused the recorded base revision after the local feature commit
advanced HEAD; replaying the loader from the recorded base checkout
validated the unchanged archive checksum and all eight image IDs before
rootless qualification. Both engines reported the same baseline image ID.

| Image target | Local image ID (SHA-256) |
| --- | --- |
| serve | `41789d67f73d636ef6456066ddcb70a7f1727fbdf41f88e1228ea0fb3f07ad6c` |
| sync | `eca4d16d58b85be45bfa9848ffd790638a3060de6cd3d2aaac6dd17613b79915` |
| feed | `29a9a2f8b0b146d338ea285b48a078402e78586e7d5d74c30fad0296d2e7baea` |
| fixtures | `4b5709338f741ff75e42266786063a747aab8dd9e4201a4b3fd74e2e428d6317` |
| maintenance | `6a772d783ce8c860ae55c521226ab244578c0a52b1e3c2318e7c178fb91d02d7` |
| publication-fixture | `332ee9ee378c8e38d189f875d2d051ee04763dfeaa0feb10adf451fec6ec8f1e` |
| search-fixture | `b95e14b030df0277aeb8ac2260cdf0fe05a9a4c64d2415dc631819c64158ba87` |
| draft-fixture | `305f88219f185aa25a66bb9f3de9f38f9e35abe4b3fee5e73417a9c003c162f7` |
| Pre-change Serve | `e957dc094c8e451d19c6f587ca01593401c126a450aeff8af9f95a0844b2561f` |

Candidate bundle SHA-256:
`70100a9727cfc811e983aff2fe1b63ede5f46b3758a20a671a67d95435e75bc5`.
Baseline archive SHA-256:
`620eb6061ad9eb9ee8a45bf94c26bcb2e15bbe14a0059c4c74e4c137d9c6ab10`.
These are local image identities, not registry publication digests.

The existing integration runners ran sequentially on Docker Engine
29.10.1 and Compose v5.8.1 with the verified preloaded images.

| Repository gate | Rootful | Rootless | Observed result |
| --- | --- | --- | --- |
| Phase 0 | Passed | Passed | MCP wire, PostgreSQL TLS, least privilege, Landlock ABI 11 and seccomp. |
| Phase 4 | Passed | Passed | Actual PostgreSQL lookup on unsealed synthetic rows: exact spelling, zero/one/multiple matches, version isolation and ordinal-bounded ambiguity; existing status and text search coverage and graph oracle. |
| Phase 5 | Passed | Passed | Schema/runtime parity, numbered and appendix byte equivalence, partial and unavailable index coverage, range permission denials, missing and same-length corrupt original rejection, pagination, publication, rollback, retirement, rights-epoch fencing and bidirectional cross-image replay. |
| Phase 8 | Passed | Passed | Paired restore verified 17 blobs, 814 ranges and three manifests per run; whole-document and numbered-section reads agreed before and after restore, with two readable generations, pointer/sequence 2/2 and rights epoch 1. |
| Phase 13 | Passed | Passed | Unchanged six reviewed Draft tools, schema snapshots, explicit rejection of `draft_get.section_number`, scoped rights and pinned continuations. |

Phase 5 used a fifteen-member fixture corpus, including explicitly
synthetic numeric, appendix, partial-index and binary RFC fixtures with
test-only grants. The parent/child reads agreed with `table`, section IDs,
original slices, and notices in text and base64 formats. A second published
generation changed the synthetic original and its section offsets; the
retained cursor continued using the old version and range. Both engines
resumed whole, section-ID, heading, and range cursor chains from pre-change
Serve on candidate Serve and vice versa, comparing complete reassembled
bytes and page metadata on the same retained generation and key. Explicit
number selection remained unsupported by the old image, as expected.

Static review confirmed the new selector uses the existing guarded read
path, bound SQL, bounded candidate results, original verification and rights
checks. The unsealed-row lookup driver is compiled only with the private
Phase 4 fixture feature and is not exposed through the MCP dispatcher.
No new runtime permission or storage change was introduced.

All ten selected Compose gates passed. Minikube, hosted CI and ARM64,
production throughput, live RFC 10024 retrieval, image publication, and
deployment were not run or authorized by this checkpoint. The RFC 10024
example describes the public syntax, not a live-source acceptance result.

The task's disposable Compose projects completed teardown. Its image tags,
two Buildx builders, temporary checkouts, archives and raw evidence were
removed after recording these sanitized results. Unrelated existing
Docker resources were left untouched.

## RFC metadata and numbered-section regression checkpoint 4

This test-only checkpoint builds on `0a76cba94f4a9a21e88cf730cd3aecb614846f57`
and the feature implementation in checkpoints 1–3. It is distinct from
the repository's infrastructure Phase 4. No production source behavior,
MCP schema, dependency, role grant, storage format, storage schema 20,
or cursor encoding changed.

### Regression coverage

- The Rust tests cover the status query byte and depth boundaries in
  addition to the previously pinned parser, fingerprint, selector and
  cursor vectors. The PostgreSQL fixture checks the existing 64-term
  budget with a composed status predicate and exercises a new set of
  15 independent mixed status/Boolean/relationship expressions over the
  synthetic graph. Native and hybrid results are compared with expected
  truth values, unique RFC ordering, and per-category coverage. The
  existing 124-expression relationship oracle remains unchanged.
- The 10,000-member fixture follows a complete no-hit hybrid cursor chain
  through scan truncation and the final tail, checking that a definitely
  false predicate masks final UNKNOWN but does not lose the metadata
  uncertainty count. The metadata predicate does not reduce the existing
  exact-search scan budget. The native response-budget chain, literal
  status normalization, snippet byte verification, no-original-access
  counters and legacy output shape checks also remain exercised.
- A status change is staged through the normal synthetic publication
  workflow. Native and hybrid cursors retain the old generation;
  normalized continuation arguments are accepted and changed queries,
  retired generations and stale rights epochs are rejected.
- The public MCP fixture now contains 16 RFCs. Its explicitly synthetic
  large numbered section forces text response fitting below the requested
  64 KiB page cap. Both text and base64 chains match the section-ID
  chain and the original slice, including notices, source verification,
  digest, range, section coverage, and UTF-8 byte boundaries. The previous
  partial/unavailable indexes, duplicate labels, bounded ambiguity,
  restrictive grants, schema validation, corruption and error tests
  remain exercised. A supported second publication changes both status
  and the original section's document version and byte offsets; complete
  old search and document chains remain pinned even after rollback.
- The paired restore snapshot now includes a status-filtered search as
  well as the numbered section. Draft discovery, schemas, rights and
  RFC-only argument rejection continue to be checked by Phase 13.

### Observed qualification

The locked dependency fetch, focused status tests (four passes),
`scripts/phase0/check-rust.sh`, frozen all-target/all-feature Clippy
with warnings denied, and frozen all-feature tests (100 passes) passed.
The HTTP smoke completed its 258 deterministic mutations and the
documentation-link check passed.

The candidate native Linux amd64 image bundle was built in an isolated
Buildx builder from the checkpoint 3 base plus the new Rust test. The
integration runners were extended separately; no production binary
behavior changed. Archive checksum and all eight image IDs matched on
load into rootless Docker. The historical search fixture from
`f7336fa2ef1dc923af03263235185118f65c53f4` and historical Serve image
from `99b991970a496e1c88440285a91637517bcd8b0d` were built with
separate isolated builders and transferred with verified checksum and
matching image IDs.

| Local image target | Image ID (SHA-256) |
| --- | --- |
| Serve | `1ee3f77ed545731dc8d4d0e3b11729d396c9a2731eac0829c3f673c7ac67db58` |
| Sync | `26449b6bc331acb5d315e4f1011e2296eb9f9024b24f548e4dd6f07ecf6cb971` |
| Feed | `f71a2805e3c9f55df7fcea6b86ef13bb5c3f28380bddb8716d3f6e6af624f097` |
| Phase 0 fixtures | `79a5fd0ccf83478c6e565559ad8f3d533c92279dadfd498c1f57d55e6b719675` |
| Maintenance | `fee7315ae2511c06d952cbb23665d514d953f34c005d4486625d1c4ab60d81a0` |
| Publication fixture | `7b89e4f68399dfcb3439a09bc18914eb92789431cbe50e69ca7c7c163b5b7e0c` |
| Search fixture | `2be4eb67792b9c50a298fdcd53bffd637f80ba5db869d7c04c418b7f1ac04bef` |
| Draft fixture | `4a1af6ebece57d983c28c36674342f6e09ebf3cc61cd6a9f2f28b55dcd4bcb92` |
| Historical search fixture | `476fdbbeb97aadffbcff600aaab875edd89b8db9852e182401dd446f8f851a7e` |
| Historical Serve | `7b04741b18c89c87ac9f3523d950956ab8cbb3d05866331e1ed14495266163f2` |

Candidate bundle archive SHA-256:
`4921ffb8f000aea160b03cac9df09bbf216f9788709956c43449377f161ea4af`.
Historical image archive SHA-256:
`87603742667c5b89e10fee6094babab6563f0f4b964b45f5d8821c58b11369f9`.
These are local image and archive identities, not registry publication
digests.

| Existing Compose gate | Rootful | Rootless | Observed result |
| --- | --- | --- | --- |
| Phase 0 | Passed | Passed | MCP wire, TLS, permission and isolation checks. |
| Phase 4 | Passed | Passed | Status and relationship oracles, complete coverage chains, bounded PostgreSQL numbered lookup, whole-chain legacy native/hybrid replay in both directions. |
| Phase 5 | Passed | Passed | Schema, response fitting, exact bytes, source rights, complete pinned status/numbered-section chains, bidirectional legacy document replay. |
| Phase 8 | Passed | Passed | Verified 17 blobs, 814 ranges and three manifests; both new capabilities agreed across restore, with two readable generations, pointer/sequence 2/2 and rights epoch 1. |
| Phase 13 | Passed | Passed | Existing reviewed Draft tools, schemas, cursor and rights checks. |

The representative status-query fixture medians (six measured requests
after warmup) were 16.60/18.48 ms for status only, 19.99/19.84 ms for
status and title, and 27.74/27.60 ms for status and relation
(rootful/rootless). The existing executor plans remain scoped to the
pinned generation. These serial fixture measurements are not a
production capacity qualification.

### Focused Minikube smoke

Both runs on disposable rootless Docker Minikube 1.39.0 (Kubernetes
1.37.0, containerd) passed. The second run replayed the check after
changing the seed Compose project name to derive from its unique
temporary directory. The fixture source generated a published generation
and a ready candidate under the normal staging and review workflow.
The PostgreSQL archive and matching mirror were transferred to the
namespace; the publication fixture's read-only verification agreed with
the source pair before Serve started.

The production Serve image returned the expected native and hybrid
status hits, identical numbered and section-ID byte chains, and the
complete pinned status chain. Sequence-checked publication of the ready
candidate changed the active status and selection offsets. Fresh requests
observed the new generation while continuation of the old chain retained
its generation, sequence, original digest, notices and byte ranges.

With matching preloaded images and a dedicated profile, repeat the
focused smoke using:

~~~sh
python3 -B scripts/phase5/integration.py --context rootless \
  --image-prefix "$prefix" --minikube-profile "$profile"
~~~

Keep `MINIKUBE_HOME`, `KUBECONFIG`, and temporary data under `/tmp`.
The optional mode reuses the existing private Minikube lifecycle helpers
without running the full Draft migration/restore matrix. All current-image
assertions in the Compose probes remain mandatory in their existing CI
gates; historical-image replay was local, and no hosted CI configuration
changed.

The final defensive review found no production-code changes and no
additional privileges or exposed fixture operations. The numbered
version-isolation regression uses actual different published versions
rather than changing a sealed historical version. Existing rights checks,
bound parameters, response limits and generation guards are preserved.

Live RFC 10024 acceptance was not run (offline synthetic scope only).
Hosted CI, ARM64, production throughput, release publication and
deployment were not qualified. No mandatory migration, resync or reindex
is required to enable the two features.

All disposable probe projects completed teardown. The task-specific
Minikube profile, three isolated builders, candidate and historical image
tags, source checkouts, archives and temporary logs were removed.
Unrelated existing resources were preserved.

## RFC metadata and numbered-section feature checkpoint 5

This completes the additive feature checkpoints 0–5, distinct from the
repository's infrastructure qualification phases. The tested clean contract
revision is `a7e9a55900783d09b8fc964ab3281b62543eca67`, based on the checkpoint 4
record at `036a2b65935ebb4818f8a7ef3a6e4c1075ef27a0`. Only schema descriptions
and prose changed in the candidate. The final evidence entry and minor
prose clarification do not change the tested executable or exported schema.

### Contract and defensive review

- RFC `search` accepts categorical current-status predicates, for example
  `status::"PROPOSED STANDARD" AND in::title:'TLS'`. The comparison is against
  the pinned generation member, with ASCII case folding and space trimming.
  The page-local `coverage.unknown_metadata` field includes masked UNKNOWN
  and zero for status queries; legacy queries omit it. Status-only filtering
  never independently produces an excerpt or expands corpus membership.
- RFC `get` accepts `{"id":10024,"section_number":"4.1"}` when the authorized
  indexed section exists. Numeric paths and uppercase appendix labels use
  exact stored spelling. The four selectors remain mutually exclusive;
  the range, bytes, notices and grants match the corresponding section ID.
  Partial or unavailable parsing, including omitted duplicate headings,
  can prevent lookup even when the heading exists in the original.
- The final schema descriptions, Search DSL, query decision, MCP guide and
  README agree on normalization, errors, coverage, pagination and usage.
  Draft 2020-12 validation passed for every tool input and output schema,
  including the numbered and appendix examples. Structural comparison to
  `e04d6f57255e21fcd390d460487e6b2836ee37da` found only the intended RFC
  search description/optional coverage field and get description/selector
  additions and exclusions. All other tool schemas and annotations agree.
- Review of the full feature diff confirmed a distinct status fingerprint
  tag and section selector encoding, shared nullable and bound SQL
  comparison, generation and document-version scoping, bounded ambiguity
  results, separate metadata UNKNOWN accounting and retained legacy
  serialization. Selection reuses source-policy and original-verification
  checks; fixture-only lookup remains confined to the private fixture
  feature. No production-code correction was required by this review.
- The features use existing storage schema 20 and SELECT grants. A
  compatible Serve replacement and client schema rediscovery enable them
  without migration, mandatory re-ingestion, reindexing, or changes to
  Sync, Feed, reviewed Draft exposure or the MCP revision `2026-07-28`.
  Legacy cursors remain compatible when the key, generation, expiry and
  current rights permit continuation.

### Fresh local qualification

Using pinned Rust 1.100.0 with the locked dependencies, the following
commands completed successfully from the repository root:

| Check | Observed result |
| --- | --- |
| `cargo fetch --locked` | Passed |
| `scripts/phase0/check-rust.sh` | Passed, including formatting, frozen build, Clippy, 100 workspace test passes, MCP wire, documentation tests and Rustdoc |
| `cargo clippy --workspace --all-targets --all-features --frozen -- -D warnings` | Passed |
| `cargo test --workspace --all-features --frozen` | Passed, 100 test passes |
| `python3 -B scripts/ci/check-doc-links.py` | Passed |
| `python3 -B scripts/phase8/http-smoke.py` | Passed, 258 deterministic HTTP mutations |
| `git diff --check` | Passed |

No workflow changes were required. Native Linux amd64 Docker 29.10.1
rootful and rootless engines used the same verified image set. The
current bundle was built with `scripts/ci/docker-e2e.py` for cases
`["phase0","phase4","phase5","phase8","phase13"]`, in an isolated Buildx
builder. The historical search fixture and Serve image were built from
`f7336fa2ef1dc923af03263235185118f65c53f4` and
`99b991970a496e1c88440285a91637517bcd8b0d`, respectively, using two
separate builders and detached source checkouts. Archive checksums,
platform and all image IDs matched on transfer to rootless Docker.

| Local image target | Image ID (SHA-256) |
| --- | --- |
| serve | `7ba83b5903a87cb24da8a611c77e1c34e79b23d4af6a5971a436c929fec9c2e3` |
| sync | `a8203503718d6b9e7c6261daa198d350e760371048eb10f53f37e6a954d3e737` |
| feed | `055ee4d29bc41c5745be959c9f0757b5d182ead256c1d47dbeadd122f45a06ef` |
| fixtures | `38428dc82ab835dc19bae09464901feac04e7a0c4e0b08c69077859c6651b139` |
| maintenance | `4103928b55c0d89d90a0b7591c92da374c5862a5c283b7abc6d16bab2072ab13` |
| publication-fixture | `53b64f7dee72c2f0682d9965ad8992927c413d8686d4f952b44f595e45fd7ec6` |
| search-fixture | `e85f4e0e7b7d0c620f0ed985789a6e4f41d11df7b89591904107bdfe7e715a29` |
| draft-fixture | `d789d3ba702d6d8d37c91c73f7b6bbd377dae92bfaf30325d0a8e2b1f55f6024` |
| Historical search | `7b08ce75827cefdc0b63f3d2cc34722d568a50f2fa22ac78a009265296fd4153` |
| Historical serve | `99ada6e67ecb180713c2e2cfcd64a4724c25b733abb6eb1633a68cbbd382e4da` |

The current bundle archive SHA-256 is
`147ccceb53d748b1a875ac4048ed34bd2a39f1663e7f9f4883c42f7c35867090`
and the historical image archive SHA-256 is
`2b3315a00f43091de069c4c98776eb0e6ae03a0cf11dc3cbc2dccf08c6d18c66`.
These are local identities, not registry publication digests.

The existing integration runners used the verified preloaded images with
the explicit engine and unique image prefix, Phase 0's `--skip-build`,
Phase 4's `--skip-fixture-build --baseline-search-image`, Phase 5's
`--baseline-image`, and Phase 8's private `--evidence` directory. All ten
Compose runs completed serially without a failed or retried probe.

| Existing Compose gate | Rootful | Rootless | Observed result |
| --- | --- | --- | --- |
| Phase 0 | Passed | Passed | Public wire, TLS, role permissions and runtime confinement. |
| Phase 4 | Passed | Passed | Nullable categorical facts, independent graph oracle (124 legacy expressions and additional status expressions), native/hybrid coverage and pagination, no body opens for metadata-only queries, numbered lookup, bidirectional historical search cursor chains. |
| Phase 5 | Passed | Passed | Public discovery/schema parity, exact numbered-section byte chains and response fitting, source rights, generation publication/rollback/retirement and bidirectional historical get cursor chains. |
| Phase 8 | Passed | Passed | Paired restore verified 17 blobs, 814 ranges and three manifests each; both new capabilities agreed across restore, with two readable generations, pointer/sequence 2/2 and rights epoch 1. |
| Phase 13 | Passed | Passed | Six reviewed Draft tools, unchanged schemas, RFC-only syntax rejection, scoped rights and pinned continuations. |

The representative 10,000-member search fixture ran one warmup and six
timed first-page requests per query. The legacy comparisons alternated
the historical and current driver against the same fixture database.

| Query | Rootful baseline / current median (ms) | Rootless baseline / current median (ms) |
| --- | ---: | ---: |
| `relation::references:1` | 21.99 / 22.59 | 22.27 / 22.79 |
| `in::fulltext:'tailfixture'` | 29.11 / 28.39 | 28.59 / 28.75 |
| `in::title:'graph node 18000'` | 865.33 / 827.94 | 852.52 / 824.65 |

| Status query kind | Rootful median / max (ms) | Rootless median / max (ms) |
| --- | ---: | ---: |
| Status only | 18.27 / 18.88 | 16.90 / 17.87 |
| Status and title | 21.71 / 23.66 | 19.93 / 20.58 |
| Status and relationship | 31.04 / 32.08 | 29.55 / 30.95 |

The status-only plan evaluated 10,000 pinned generation members and
excluded 33 members of other generations, with bounded selection and
coverage aggregation and no original-source or text-index joins.
Metadata-only original-access counters remained zero. No material
regression or need for an additional index was established by these
serial fixture comparisons. They do not qualify production capacity.

### Focused Minikube replay and disposition

The disposable rootless Docker Minikube 1.39.0 profile (Kubernetes 1.37.0,
containerd) passed the focused `scripts/phase5/integration.py
--minikube-profile` probe using the verified candidate images. The
paired fixture restore was verified before Serve started. Native/hybrid
status results and complete numbered-section/section-ID byte chains
agreed. Sequence-checked publication changed the active status and
document-version selection; fresh requests observed the new generation,
and retained cursors preserved the original generation, sequence, digest,
notices and byte ranges. Profile deletion also completed successfully.

All required local checks passed. All task-created Compose projects,
candidate and historical image tags, three isolated builders and the
Minikube profile were removed. Temporary source checkouts, private fixture
data, image archives and raw logs were removed after recording sanitized
evidence. Unrelated resources and shared base caches were preserved.

Live RFC 10024 acceptance was intentionally not run: the required tests
use deterministic offline synthetic fixtures, not a verified published
RFC 10024. Hosted CI, native ARM64, production capacity, release image
publication and deployment remain unqualified by this checkpoint. No
production state or public Draft exposure was changed. Feature delivery
and release/production qualification remain separate.

## Phase 16 serving-mode foundation

This checkpoint introduces mode identity, exact-member operational approval
evidence, conservative restriction-domain classification and isolated mirror
projection primitives. It does **not** implement private ingestion,
publication or serving. Schema 21 assigns all existing generations to Public
Mode and rejects private generation rows. Both Sync and Serve reject a
private configuration until independent publication lanes, database read
projections and authenticated private ingress are implemented.

The filesystem projection primitives retain singly linked candidate-file
checks. Canonical projected files may have only the additional links accounted
for by the exact two serving paths. Projection generation fences refer to the
same locked inode as the canonical fence. Projection mounts are not yet used
by the deployment. Existing public rights enforcement and manifest formats
remain unchanged.

| Check | Observed result |
| --- | --- |
| Offline Rust and MCP | Passed formatting, frozen build, Clippy, workspace tests, documentation tests and documentation warnings, and the MCP wire gate. |
| All-feature checks | Passed all-target/all-feature Clippy and all-feature workspace tests, including exact approval binding, public-only configuration, projection mode/link checks and shared-fence behavior. |
| HTTP boundary | Passed the 258-case mutation probe. |
| Schema-21 storage foundation | Fresh initialization, populated schema 20-to-21 migration, original row preservation, public-only constraint, historical restriction-domain separation, and repeat migration passed on rootless and rootful PostgreSQL containers. |
| Rootless Phase 0 Compose | Passed native Alpine runtime build, PostgreSQL TLS/permissions/restart, MCP wire checks, ripgrep, Landlock ABI 11, seccomp and inherited-descriptor confinement. The first attempt failed before build because its randomly generated project name produced an invalid Docker image tag; the fresh-project replay passed. |
| Documentation | Relative link and anchor check passed. |

The Phase 16 integration, private authentication, private acquisition and
automatic publication, and mixed-mode recovery and capacity gates are not
qualified by this checkpoint. No official archive acquisition or production
activation was performed.

### ARM64 link-count CI repair

In [CI run 47632035828](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/47632035828)
at `e5f92c2`, both the ARM64 GNU Rust check and the ARM64 Alpine image
build failed with `E0308` in `regular_links`: Rustix exposes `st_nlink`
as `u32` on AArch64 and `u64` on x86-64. The ARM64 Compose cases were
skipped; the AMD64 Rust and Compose matrix passed. The repair widens the
link count losslessly to `u64` for both inclusive bounds and exact
canonical accounting. The single-link candidate check, projection bounds,
inode identity and shared fence checks are unchanged. A regression test
checks each supported link-count interval against files with one through
four links.

Local verification on the repaired working tree used Rust 1.100.0:

| Check | Observed result |
| --- | --- |
| Native AMD64 offline | Formatting, frozen workspace build, Clippy, workspace tests, MCP wire, documentation tests and warnings, all-target/all-feature Clippy and all-feature tests passed. All 258 HTTP mutation cases passed. |
| Native AMD64 Compose | A single six-image bundle was checksum-, architecture- and image-ID-verified on both engines. Phases 0, 1 and 3 passed on rootful and rootless Docker, including filesystem isolation, paired restore, reader fences and publication recovery. |
| Schema 21 | Phase 16 storage foundation passed on both engines: fresh and populated migration, public-only guards, restriction domains and repeated migration. |
| Rootless Minikube | The focused Phase 5 smoke passed, including verified paired restore, native/hybrid status results, original section bytes and generation-pinned cursor reads through publication. The disposable profile was deleted. |
| Emulated ARM64 GNU | On `aarch64-unknown-linux-gnu` under Docker/QEMU, frozen workspace Clippy passed for all targets with default and all features using `-D warnings`; all six blob tests passed, including link-count bounds, projection and shared fences. |
| Emulated ARM64 Alpine/musl | The unchanged pinned Dockerfile built the workspace release binaries and all seven CI image targets (Serve, Sync, Feed, upstream fixtures, Maintenance, publication fixture and Draft fixture). Every image inspected as `linux/arm64`. |
| Documentation | Relative link and anchor check passed. |

The test-only image tags, isolated builders, Minikube profile, temporary
fixture data and raw logs were removed. These checks address both compilation
failures without changing the native CI matrix or qualifying native ARM64
runtime behavior. Hosted
CI for the repaired revision, release publication and production activation
remain unqualified. No source acquisition or schema change was needed.

## December 2026 comprehensive dependency refresh

The refresh starts from `6d6379c` and retains schema 21, the existing
manifest formats, the anonymous Public Mode endpoint and rejection of
Private Mode. No npm or pnpm manifests or lockfiles exist in the tracked
repository. The workspace and worker are the two independent Rust graphs.

| Input | Refreshed selection or hold |
| --- | --- |
| Compiler | Rust 1.100.1 in the workspace and both build stages. |
| Workspace | 242 registry package entries before and after, with 45 old name/version pairs replaced or removed and 45 added or updated. Includes reqwest 0.13.5, rmcp 3.12.1, base64 0.23.1, Rustls 0.23.48 and tokio-postgres 0.7.19. |
| Worker | Verified upstream ripgrep 16.0.0 source and a reviewed replacement lock with seven package updates, including serde_json 1.0.157. |
| Remaining Cargo constraints | Axum 0.8.9 requires exactly matchit 0.8.4 (0.8.6 available); upstream ripgrep requires tikv-jemallocator 0.7.x (0.8.0 available). Fresh online resolver dry runs selected no additional compatible changes. |
| Runtime | Alpine 3.25; rsync 3.5.2-r1 remains current. Rust and PostgreSQL official Alpine variants remain on 3.24 because matching 3.25 variants are not yet published. |
| PostgreSQL | The 19.0 image index is refreshed; the real 18.7 helper is retained, rather than replacing it with 19.0. The current Alpine 3.24 repository still supplies make 4.4.1-r4, Python 3.14.10-r2, b3sum 1.8.5-r0 and libxml2 2.13.9-r5. The base PostgreSQL still has libxml2 2.13.9-r2, so the checksum-verified Maintenance package installation remains necessary. |
| CI and audit | BuildKit 0.35.1, Trivy 0.77.0, Cargo Audit 0.23.0 and current action SHAs. |

Reqwest 0.13 uses its Rustls platform verifier with native trust for
ordinary HTTPS and explicitly exclusive fixture roots where previously
configured. The shared builder installs Ring; the Cargo feature graph has
neither native-tls, openssl-sys nor aws-lc-rs. Rustls now deprecates Ring
for lack of post-quantum algorithms: the two explicitly scoped deprecation
allowances preserve the existing provider policy rather than silently
switching providers.

On 2026-12-07, the checksum-verified Cargo Audit 0.23.0 loaded 1,627
advisories at database revision `3fb8d8a3cefedbe6f98a6ecea0b2af55080e800b`.
Both the workspace (248 entries including workspace packages) and
ripgrep (64 entries) passed with no advisories or warnings; the previous
unmaintained chrono dependency was removed. The existing audit policy
is unchanged. The Dependabot alerts API returned HTTP 403, so its
alert status is not established by this review.

The frozen Rust gate, all-target/all-feature Clippy and all-feature tests,
258-case HTTP mutation probe, actionlint, shell syntax and documentation
links passed. Dependency-pin checks rejected deliberately inconsistent
compiler, PostgreSQL helper, Compose, BuildKit and scanner pins. The
container and platform qualifications are separate from these results.

### Native runtime and recovery verification

On the final AMD64 dependency set, the complete 20-case rootless CI
Compose matrix and the selected rootful matrix (Phases 0, 1, 3, 5, 7,
8, 13, 15 and automatic upgrade) passed. Phase 16 passed on both
engines. The image bundle was built with separate current and
historical schema-10 BuildKit instances, checksum-verified and loaded
on the rootful engine.

The first historical Phase 6 and bootstrap-quick runs failed because
the old fixture certificates omitted the authority key identifier
required by the current host TLS verifier. The historical host fixture
patch adds the same subject and authority key identifiers as the
current Phase 0 harness, without relaxing TLS verification or
modifying the historical service images. Phase 2, legacy Phase 6 and
bootstrap-quick all passed the fresh replay.

The PostgreSQL 19 index refresh retained the same AMD64 and ARM64
platform manifests. A separate populated rootless database replacement
replayed the previous and new image pins against the same data,
preserving the ordered UTF-8 rows, ICU collation version 153.136 and
pg_trgm 1.6.

The first Trivy scan identified fixable high-severity findings in
Maintenance's inherited BusyBox and OpenSSL packages. The final image
adds all eleven available newer installed-package pins from the
signed Alpine 3.24 repositories, including BusyBox 1.37.0-r32,
OpenSSL 3.5.10-r0 libraries, zstd 1.6.0-r1 and APK 3.0.11-r0.
The checksum-verified libxml2 package remains in place. The final
Maintenance image was built, image-ID-verified on both engines, and
the affected Phase 7, 8, 15 and automatic-upgrade probes passed on
both; Phase 10 additionally passed on rootless. The automatic-upgrade
runs exercised supported historical schema upgrades and both real
PostgreSQL 18 import layouts.

### Supply-chain disposition

Trivy 0.77.0 used vulnerability database schema 2 with data updated
2026-12-07 13:03 UTC. The final native Serve, Sync, Feed and Maintenance
images and the two Cargo lockfiles had zero vulnerability matches; the
source and five audited images had zero secret matches. The exported
application and ripgrep lock hashes matched the repository locks, and
the actual stable release audit policy passed on the four service
images and both compiled lock inventories. CycloneDX and license
inventories were reviewed separately, including Alpine package
licenses and the statically linked Rust graphs.

The unchanged PostgreSQL 19 server platform image still reported one
critical, 39 high, 38 medium, 12 low and one unknown match, including
the previously recorded libxml2 and bundled Go binary findings.
The official image has not yet incorporated the available package fixes;
a different index digest does not fix its platform contents.
The existing Compose production topology is unchanged and this
upstream image remains a release/production review blocker. Do not
interpret the service-image audit pass as approval to deploy it.

### Minikube qualification

A disposable rootless Docker Minikube 1.39.0 profile (Kubernetes
1.37.0, containerd 2.3.4) passed the populated schema 20-to-21 upgrade
and repeat startup, and the focused Phase 5 metadata, byte-coordinate
and generation-pinned continuation smoke. The first broader mixed
matrix returned a temporary search error immediately after restarting
PostgreSQL and Serve following the schema upgrade. On a fresh profile
the unmodified assertions passed the full mixed matrix, including
fresh and populated storage, cursor replay, private Draft acquisition,
format-7 and format-8 paired restore and newer restriction replay.
The initial failure did not reproduce; the fixture now records more
pod and endpoint diagnostics on failure. Both disposable profiles
were deleted.

### Cross-architecture and final disposition

Emulated ARM64 GNU used Rust 1.100.1 and passed frozen all-target
Clippy with default and all features, and all six storage blob tests
(including link-count bounds, projection and shared-fence coverage).
Separate ARM64 BuildKit compilation built all ten current Alpine/musl
targets: Serve, Sync, Feed, Maintenance, upstream fixture, storage,
publication, search, control and Draft fixtures. Image inspection
confirmed linux/arm64. The exact four ARM64 service images and their
compiled application/worker inventories also passed the stable
release audit policy.

| Service | Native AMD64 image ID | Emulated ARM64 image ID |
| --- | --- | --- |
| Serve | `sha256:98b9aba2255d776d4ad0d60383a2e5cf3aa24928f6d9ca57d567390eb74232d1` | `sha256:1f35e08d6a9187c0956b0592dc41ba169daf7684cff4889cce37d86c2360d5f2` |
| Sync | `sha256:e636e9c0233740aa9675137a792dbb5d66af883bdc90ac28f86d2cf27f674358` | `sha256:589ee2b50a683eb5da9ef40d1db83a4f9289e61cb28e79bb1dd738bc7c542dd2` |
| Feed | `sha256:8e2799dcfb37a7da43a4d0b48ef932c589ee63b163b0d6a1ca43a63d6069ac43` | `sha256:2793a6e65ed52c1e763cf38a13fb7823ec7f9ffda70c1875263b21463362836b` |
| Maintenance | `sha256:91660bf044b429ab5e03f16f36726dcf7b34e36760645c84059998739150c53d` | `sha256:924ea097850c3b41b87b4ac4392d066dc262474950baffa9c4c513067a8e293b` |

Both lockfiles were exported from the corresponding frozen build stages.
The workspace SHA-256 is `acf494ef03443ebb15f5e0e5dfdd6d3707799dff218e2b5ecc46ad44911473ba`
and the worker SHA-256 is `85d1b23dba6ce77986c35320807311f81ef4d6c0fd8c690c382bad0af783834f`.

The dependency check and local offline qualification do not establish
hosted CI results, native ARM64 runtime, live-source freshness,
production capacity, release publication, or production activation.
The PostgreSQL server image review remains open. No source acquisition,
release tags, image publication, or production deployment occurred.

The three isolated builders, candidate and historical test image tags,
disposable Minikube profiles, private fixture data and temporary raw
evidence were removed. Shared base images and caches were preserved.

## Phase 16 Schema 22 integration checkpoint

The forward migration preserves Schema 21 Public state and replaces broad
Serve grants with mode-scoped PostgreSQL read views and lock functions. The
maintained Public Compose topology prepares and mounts the Public subtree.
Sync validates exact canonical link accounting and reclaims projection
links after protected generations release them.

The Private RFC writer creates exact-member operational approvals, seals
format-6 manifests and commits its sequence and outbox independently from
Public RFCs. A disposable fixture exercised this path using two synthetic
originals. Private ingress authentication was exercised separately through
a test-only MCP listener. The production configuration continues to reject
Private mode while Draft acquisition and publication, Private MCP corpus
reads, notification delivery, the deployment overlays, and mixed-mode
qualification are incomplete.

| Check | Observed result |
| --- | --- |
| Schema 22 SQL | Fresh install, populated Schema 21 upgrade, repeat migration, role isolation, restricted lock access and policy clarification passed on both Docker engines using isolated images assembled from the pinned PostgreSQL layers. |
| Native database clients | Sync and both Serve identities passed actual TLS and privilege preflight against disposable PostgreSQL. |
| Private RFC storage fixture | Two synthetic originals sealed and published to the Private lane. Only the Private SQL projection and mirror subtree exposed the originals. The Public RFC sequence stayed at zero. |
| Serve volume isolation | Actual Serve image containers mounted the two mode-specific subpaths read-only. Each saw only its mode marker and projection. |
| Restriction recovery | A native Sync fixture verified write-ahead staging, stale database startup rejection, exact clarification replay, and ledger readback. |
| Private HTTPS fixture | mTLS, file-backed bearer, and issuer-verified OIDC access tokens passed positive and negative checks. The fixture exercised local revocation for each mechanism. |
| Workspace and HTTP | The frozen Rust gate, all-feature Clippy and tests, the 258-case Public HTTP mutation probe, Markdown links, and workflow lint passed. |
| Phase 0 Compose | Rootless and rootful runs passed the PostgreSQL TLS, MCP wire, mirror and network permissions, Landlock, and seccomp checks. Both used application images built on an isolated builder and a disposable PostgreSQL image assembled from the pinned layers. |
| Phase 1 Compose | Rootless replay passed scoped role checks, advisory lock release, file integrity, and a fresh paired restore of the Public fixture with its original manifests and byte ranges. The disposable PostgreSQL mount disabled image-directory copy-up to accommodate the reconstructed image. |

The initial Phase 0 attempts stopped before the assertions because the
cached PostgreSQL images and shared builder snapshots could not start. The
isolated replays passed after reconstructing the fixture image and supplying
the MCP wire script to its temporary mount layout. The [runtime fixture](../scripts/phase16/runtime_storage.py)
reproduces the scoped PostgreSQL and mirror checks. The later mixed-mode,
Minikube, and capacity gates remain unqualified. Production traffic,
deployment, hosted CI execution, and release publication were outside this
qualification.

### Generation fence test isolation (2026-12-12)

On Linux AMD64, delaying the shared lock return and child execution in
the parallel projection and crash-recovery tests reproduced the final
retirement lock failure from CI run `48953694970`. The serial control
passed. A test-only mutex now prevents the child from inheriting a shared
lock during the assertion. The same parallel timing probe passed with the
guard, as did 100 consecutive runs of all 16 all-feature storage tests
with four test threads. Production locking and the immediate exclusive
lock assertion are unchanged.

The offline workspace gate, all-feature Clippy and tests, 258 HTTP
mutations and Private ingress fixture passed. The Private RFC storage
fixture initially stopped at a missing Docker snapshot on the shared
engine. It passed on a clean disposable rootless engine using the pinned
PostgreSQL image, including both Serve identities, Sync, journal replay
and Private publication.

### Maintenance package resolution (2026-12-12)

Both image jobs in CI run `48953694970` stopped at the unavailable
`python3=3.14.10-r2` pin. Updating Python alone reproduced additional
resolution failures for `libffi`, `libapk` and `apk-tools` on AMD64.
Fresh Maintenance layers built on native AMD64 and emulated ARM64.
On both platforms the installed packages were Python `3.14.11-r0`,
libffi `3.8.3-r0`, libapk and apk-tools `3.0.12-r0`, b3sum `1.8.5-r0`
and checksum-verified libxml2 `2.13.9-r5`. The PostgreSQL 19.0 and 18.7
binaries both reported their expected versions as UID and GID 70.

### Schema 22 pooled reads and Compose replay (2026-12-12)

Phases 7 and 8 initially tried to mount the Public projection before it
existed. The shared fixture now queries the Serve image through the
mount-free schema preflight. Phase 7 starts Sync after the projection
preflight and puts its sandbox controls in the prepared Public subtree.

Serve then returned HTTP 503 on readiness despite a successful storage
preflight. PostgreSQL rendered the same routine as
`rfc_public_read.lock_generation(bigint)` on a fresh session and
`lock_generation(bigint)` after selecting the Public search path.
The privilege check now qualifies projection routines consistently on
checkout. The required privileges and the read-only mounts stay unchanged.

The rebuilt native AMD64 images passed Phases 0, 1, 7, 8 and 16 storage
on both rootless and rootful Docker. This included repeated readiness,
pool saturation, worker shutdown, paired restore and client compatibility.
The offline Rust gate, all-feature Clippy and tests, HTTP mutations and
both Private fixtures passed again with the pooled read fix.

### Upgrade fixtures and image qualification (2026-12-12)

The original Schema 9 fixture created the Schema 22 Private role and
Maintenance rejected the unexpected role. The historical fixtures now
seed the pre-22 roles. The retained-generation reader uses Serve's
projected relations and counts notices from the policy receipt.

On both Docker engines the automatic-upgrade probe passed fresh startup,
every source schema from 9 through 21 with a repeat startup, and both
PostgreSQL 18 import layouts (`18/docker` and `legacy/main`). The final
replay ran the schema cases and the two import cases in separate groups.
The combined CI time limit remains unverified.

Missing snapshots in the shared Docker stores required disposable
engines with isolated storage. The final local AMD64 bundle contained
ten current images and seven historical Schema 10 images built with
separate builders. Its archive checksum and image IDs matched on load.
All eight ARM64 targets selected by CI built under emulation and passed
platform and image-ID inspection. Dependency pins and Markdown links
passed. These working-tree builds do not establish hosted CI, native
ARM64 execution or release qualification.

### Schema 22 CI probe and backup repair (2026-12-12)

Five Compose probes failed across the eight reported jobs. Phase 3 now
reapplies the schema-specific lock grants after restore. Phase 4 exercises
numbered lookups on unsealed rows through Sync and checks that Public Serve
cannot see those rows. Phase 10 preserves the schema 14 read-only mirror for
its pre-upgrade and downgrade checks. The downgrade compares the restored
wire response with the historical image's own pre-upgrade response, and
checks original-byte agreement with the current image. Phase 13 checks the
Public Draft projection, and Phase 14 upgrades the restored schema 18 pair
before replaying the full schema 22 restriction ledger with ingress closed.
[CI run 48969183995](https://github.com/PublicData-stream/rfc-mcp-docker/actions/runs/48969183995)

The Phase 10 replay also reached a schema 22 backup fingerprint mismatch.
PostgreSQL restored explicit owner-only grants as equivalent defaults.
Maintenance now compares normalized relation grants and includes the schema
22 roles and projection grants. It accepts a projected generation fence
only when the expected lane contains the matching inode and all links are
accounted for. The focused checks detected a changed table grant, an
unaccounted link, and a link in the wrong lane.

After passing its numbered lookup and graph checks, Phase 4 reached the
five-second deadline on a synthetic exact-text query. The query now limits
the generation membership before joining projected metadata and checks
missing trigrams once per sealed blob in a batch. On the 10,000-document
diagnostic fixture, the indexed first-window SQL took 112 ms before the
change and 27 ms after it. The probe checks projected lexeme use in the
full search plan and index access in a selective lexeme lookup. It verifies
reader cleanup after a forced spill and retries the relationship query with
the normal temporary-file budget.

The frozen workspace gate, all-feature Clippy and tests, and Markdown link
checks passed. The native AMD64 image bundle passed archive checksum and
image identity verification on the two disposable Docker engines.

Compose Phases 0, 1, 3, 4, 5, 10, 13, and 14 passed on AMD64 rootful and
rootless Docker. Phase 10 rejected the unexpected database role and
unaccounted generation fence link without publishing a backup receipt.
The paired schema 14 downgrade passed on both engines with the Serve image
built from `da159c4`.
The Phase 14 rootless replay passed after a local proxy port collision.

Both Docker engines passed fresh startup, every same-major upgrade from
schemas 9 through 21, and both PostgreSQL 18 import layouts. The combined
runs reached the CI runner's 20-minute limit during schema 21 startup on
rootless Docker and after `18/docker` passed on rootful Docker. Focused
replays completed schema 21 and both import layouts on rootless Docker and
the `legacy/main` import on rootful Docker.

Rootless Minikube on Kubernetes 1.37.0 passed the Phase 10 populated
upgrade, RFC cursor continuation, mixed-corpus backup and restore, and
Draft ledger and exposure checks. The Phase 5 smoke passed native and
hybrid status queries, paired restore, and pinned numbered-section reads.
The disposable Minikube profile, Docker engines, builders, and test data
were removed after qualification.

Hosted CI and native ARM64 execution remain pending for this repair.

### Schema 23 Private Draft storage

The forward migration preserves Public generation history and adds a disabled
Private Draft lane, exact operational approvals, mode-scoped read views, and
durable Private outbox state. The offline Rust workspace and MCP wire gate
passed. A disposable rootless PostgreSQL 19 engine with the pinned image
passed fresh install, populated Schema 22 upgrade, repeat migration, and
scoped-role checks. A synthetic metadata-only Draft sealed as format 10,
published at Private sequence 1, and returned the same sequence on retry.
Only the Private projection observed the publication. The initial shared
Docker engine attempts stopped before SQL because their cached image
snapshots failed to start. Production qualification is pending.

The RFC scheduler now keeps durable jobs per serving mode and can reuse a
verified acquisition window when both jobs are due. The offline Rust
workspace and MCP wire gate passed for the scheduler change. The integrated
Private RFC acquisition and retry replay remains pending.

The Private Draft worker has separate scheduling, admission budgets, staging,
coverage review, and sequence checks. All-feature Clippy and workspace tests
passed for the Draft worker changes. The full archive replay and production
configuration activation remain pending.

### Authenticated Private reads, notifications, and deployment

The native Private ingress fixture passed mTLS, static bearer, and OIDC
authentication. The MCP HTTP smoke passed its 258 request mutations. The
control tests passed with separate Private notification identities and
corpus-bound acknowledgments.

The Public, Private-only, and dual-mode Compose models rendered successfully.
The configuration probe checked role credentials, read-only projection mounts,
ingress and notification networks, and the unchanged Public Serve definition
in the dual model. The OxiBelt stream fixture on disposable rootful Docker
used strict dataplane digest
`sha256:43558e73ad7d70d89587fe971120d80d348595b8756fd2db64f75c930d4f7389`.
It confirmed that clients saw Serve's TLS certificate, Serve required the
native client certificate, allowlist revocation took effect, and the stream
route rejected an unconfigured SNI name.

The Phase 0 official RFC spot-check captured the catalog prefix, RFC 2119
and RFC 8174 TXT, and RFC 9110 XML. The bounded production reconciliation
then audited RFC 2119, 8174, and 9110 TXT against official rsync and sealed all
three in a ready sample generation. Eight HTTPS starts respected the
one-second pacing floor. The bounded official Draft sample
verified TXT and XML for `draft-ietf-quic-transport-34` and
`draft-ietf-6lo-schc-15dot4-15` against HTTPS, rsync, and stable Datatracker
evidence. The sample retained no additional corpus blobs or Draft artifact
versions on disposable PostgreSQL.

### Integrated qualification checkpoint

The native runtime fixture used different SCRAM passwords for all three
PostgreSQL roles. It rejected a Public password for the Private role,
verified the trusted journal's stale-startup check and exact replay, and
published two synthetic Private RFC originals with no Public pointer advance.
The Private archive replay exposed a missing shared policy fence grant. The
forward migration now grants Sync a function that locks only the policy
fence. Private RFC acquisition and publication also verify the journal.

The native Private Draft worker captured verified synthetic TXT and XML,
sealed and automatically published its generation, and left the Public
Draft pointer unchanged. A crash immediately after the publication commit
followed by a retry preserved the sequence and the single outbox row.
A disposable Serve activation candidate returned
byte-exact RFC and Draft originals through authenticated MCP and denied a
subsequent Draft read after the trusted ledger recorded a takedown. The
candidate used the same scoped role and read-only projection as deployment.

The daemon keeps separate Public and Private Draft tasks, schedules, and
live state. Both use the shared upstream pacing gate and yield to RFC jobs.
The offline workspace, MCP wire, and all-feature Clippy gates passed after
these changes.

The rootful Phase 0 Compose replay passed with images built from the pinned
Dockerfile. It verified PostgreSQL TLS, the service network boundaries,
Streamable HTTP, and Landlock and seccomp confinement. The same Serve image
verified the two read-only mirror subpath mounts. Each container saw its own
mode marker and original projection. The initial image build could not find
the default bridge. The replay used host networking for image builds and the
standard isolated bridges for the Compose runtime probes.

The production startup guards remain active. Full mixed-mode Compose and
Minikube deployment, paired restore, and capacity qualification are pending.
The shared Minikube engine stopped on a missing base-image executable. An
isolated rootless engine progressed to kubeadm, which rejected an empty API
server certificate SAN. Both attempts used disposable profiles under `/tmp`.
The Compose examples require an activation-qualified build.

### Private Serve proxy authentication

Private Serve now separates backend proxy trust from MCP credentials. The
offline workspace gate, all-feature Clippy and tests, and 258 Public HTTP
mutation cases passed. The local Private fixture passed trusted HTTP and
backend mTLS, all three credential mechanisms, revocation, and rejection of
invalid forwarding metadata and unauthorized backend TLS peers. Full proxy
and deployment verification remain activation gates.
[Private ingress contract](private-ingress.md)

### Phase 16 HTTP edge checkpoint

The Public, Private-only, and dual-mode Compose models rendered with separate
edge listeners and mode-specific networks. OxiBelt strict data-plane 0.10.0
at `sha256:fcdbb89f35bf64b960ed3b11c3f218535d26577bee4ddc625a082e3138bb2d6d`
terminated the disposable Private TLS connections. The loopback probe passed
client-certificate verification and allowlist revocation, bearer forwarding
with forged context removed, and OIDC discovery, authorization, and revocation.
Phase 0 Compose passed on the isolated rootless Docker engine with the native
AMD64 candidate images. Full Private deployment and recovery qualification
remain activation gates.

The first Private-only deployment probe found that unquoted Compose tmpfs
options were parsed as separate mounts. The corrected overlay started all
services. Sync then failed to enqueue Private work because the Schema 23
privilege list omitted column-level INSERT on `rfc.sync_jobs.serving_mode`.
The repair applies at fresh and repeated migration and on existing Schema 23
maintenance startup. The Schema 23 storage probe passed the exact Sync
insert, rejected mode updates and reader inserts, and reconciled the missing
grant on repeat migration.

The pinned OxiBelt proxy reconstructs a single `X-Forwarded-For` field.
A loopback capture showed that `X-Real-IP` is passed through. The dual
Public overlay and Private Serve now use the reconstructed forwarding field.
The Rust workspace and all-feature gates, the 258-case Public HTTP smoke,
and the Private address-accounting regression passed after the change.
The Private-only Compose replay passed on rootful and rootless Docker,
including publication, notifications, byte-exact reads, direct backend
access denial, and revocation for all three application credentials.
The dual-mode replay also passed on both engines. It exercised separate
Public and Private edges, rejected cross-mode authorities and cursors,
and checked missing, malformed, and conflicting context at the Private
backend. The candidate image identities matched across the two engines.

### Phase 16 Kubernetes deployment

Private-only and mixed mode passed on an isolated rootless Docker Minikube
1.39.0 profile with Kubernetes 1.37.0, containerd, and Calico. The fresh
profile used explicit API server SANs and an ext4-backed test volume. The
PostgreSQL HBA admitted the RFC roles over TLS from the configured workload
CIDR. NetworkPolicy restricted those connections to the RFC workloads.

Both runs exercised the maintained OxiBelt HTTP edge with backend mTLS,
native Private RFC and Draft publication and byte-exact MCP reads, ingress
isolation, and credential revocation across Serve pod replacement. The
mixed-mode run also exercised the Public edge and the independent corpus
projections. The runs used approved synthetic sources and the local
guard-removal candidate. Paired restore and capacity remain activation gates.

### Phase 16 paired recovery

Both maintained deployments restored a verified Schema 23 Maintenance pair
to fresh PostgreSQL and mirror storage. The recovery runner verifies the
archive receipt, installs read-only canonical originals and generation
fences, and rebuilds the mode-scoped projections. The original deployment
was removed before the destination opened ingress.

Compose passed with both a finalized restriction journal and a pending
transition. Minikube passed with a pending transition through backend mTLS.
Each run rejected missing and mismatched journal evidence and a modified
replay payload while preserving the backup's epoch and publication pointers.
The exact independent journal replay advanced the epoch once and remained
idempotent. The restored Private edge still denied the taken-down Draft and
served the unaffected RFC byte for byte. The separate Public edge remained
available. These runs used the same synthetic activation candidate as the
deployment gates.

### Phase 16 capacity and RFC latency

On the KVM host, the same Schema 23 candidate published the same 10,000
synthetic RFC originals in each profile. Both profiles used the maintained
OxiBelt Public edge and 60-second windows at 1, 4, 16, and 32 clients.
PostgreSQL had two CPUs in both profiles. The initial edge run returned
sporadic upstream HTTP 502s. The final edge buffers MCP request bodies up to
Serve's 256 KiB limit and uses fresh upstream connections. Its configuration
was verified on both profiles before sampling. The final dual Compose
rechecks on rootful and rootless Docker and the dual Minikube recheck
passed with that edge.

The final capacity run returned zero edge 5xx responses. The Private archive
verified six additional TXT captures and served 222 authenticated Draft
calls in each mixed window. Public RFC freshness stayed within 729 seconds,
and the minimum sampled disk headroom was 86.8%.

All five tools met the latency and error-rate limits at one client. At 16
clients, all five exceeded the allowed 10% p95 increase.

| RFC tool | RFC-only p95 | Mixed p95 | Increase | Error-rate change |
| --- | ---: | ---: | ---: | ---: |
| List | 733.98 ms | 828.55 ms | 12.88% | 0.00 percentage points |
| Search | 1,680.23 ms | 1,995.05 ms | 18.74% | +0.28 percentage points |
| Get | 607.69 ms | 740.66 ms | 21.88% | 0.00 percentage points |
| Table | 606.22 ms | 780.86 ms | 28.81% | +0.23 percentage points |
| Ripgrep | 637.88 ms | 781.55 ms | 22.52% | −0.18 percentage points |

The 16-client tier used 127.3 PostgreSQL CPU-seconds in the RFC-only profile
and 127.9 in mixed mode, including client warmup and sampling. The profiles
used the same database CPU allocation.

The 16-client regression failed the activation gate. Both Private Mode
production startup guards remain active.
