# Private control plane

Run one feed process, one sync daemon, and one serve process per Compose deployment. Coordinate the [schema migration and application restart](deployment.md#initialize-or-upgrade) in one maintenance window. The sync and feed binaries start their daemons with no arguments. Storage, rollback, recovery, and garbage-collection commands remain available. The [Phase 6 Compose overlay](../scripts/phase6/compose.yml) is an offline test configuration. See [production Compose deployment](deployment.md) for runtime wiring.

## Private listeners and credentials

| Service | Settings | File access |
| --- | --- | --- |
| Feed | `RFC_FEED_SYNC_ADDR` points to the sync control address. `RFC_FEED_FORMAT` is `atom` (default) or `rss`. | Feed-to-sync key only |
| Sync | `RFC_SYNC_CONTROL_BIND` is the feed-control interface address. `RFC_SYNC_SERVE_ADDR` points to the serve notification address. | Both pairwise keys, the restricted database writer credential, and the writable mirror |
| Serve | `RFC_SERVE_NOTIFY_BIND` enables the notification listener. Omit it for MCP-only service. | Notification and cursor keys, the SELECT-only database credential, and the read-only mirror |

Addresses use numeric IP and port, for example `172.31.20.2:8783`. Use a stable private interface address from Compose IPAM for each listener. Give ingress its own address and bind `RFC_MCP_BIND` there. Keep the admin listener on loopback. Put feed and sync together on the feed-control network, and sync and serve together on the notification network. Publish only the ingress service. Internal HTTP/1.1 carries HMAC-authenticated messages on a single trusted host. The public proxy forwards MCP traffic.

For each direction, set the corresponding `RFC_FEED_SYNC_KEY_ID` and `RFC_FEED_SYNC_KEY_FILE` or `RFC_SYNC_SERVE_KEY_ID` and `RFC_SYNC_SERVE_KEY_FILE`. Key IDs use 1–32 ASCII letters, digits, underscores, or dashes. Provision 48 raw random bytes per key, for example from `openssl rand -out /path/to/private/key 48` under a private umask. Give each service a read-only mount of its own copy with mode 0400 or 0440 and ownership that grants that service read access. Verify file ownership and permissions inside the container after recreation. Keep the cursor key separate.

### Clock and key rotation

Synchronize the Docker host clock. Request timestamps use UTC Unix seconds with 60 seconds of skew tolerance. Receiver epochs change on restart. The replay cache keeps at most 8,192 authenticated nonces and fails closed under pressure. Entries can expire after 150 seconds once their timestamps are outside the accepted window. If a backward clock correction leaves requests rejected, check host synchronization and restart the affected receiver after correcting the clock. Check time and key IDs before interpreting an authentication rejection as a network failure.

Choose a new key ID and generate a fresh key. Install it as the active key on the receiver first. For that direction, set `_PREVIOUS_KEY_ID`, `_PREVIOUS_KEY_FILE`, and `_PREVIOUS_KEY_EXPIRES` under the same prefix, using a UTC Unix-second deadline up to 24 hours ahead. Restart the receiver, then update and restart the sender to use the new active key. Confirm an authenticated exchange under the new key, and remove the previous-key settings and mount after the overlap. Rotate the two links separately. A receiver signs each successful reply with the key used to authenticate its request. If the receiver restarts, a failed delivery discards the cached epoch. The next retry discovers the new epoch and sends the same event with a fresh nonce.

## Reconciliation and publication

Feed requests a poll every 15 minutes plus jitter. It advances its
acknowledged snapshot after all hints from the poll succeed. The RFC
publication identifier determines the observation fingerprint and event
ID, so a replay, format switch, or restart can repeat the same hint
safely. A hint acknowledgment records durable acceptance, which can refer
to an existing job. The event's job ID is available in
`rfc.control_events.job_id`. A failed job is terminal after two retries.
Later scheduled work can still reconcile independently. [Sync monitoring commands](ingestion.md#monitor-sync)

Feed requests a poll through Sync's private control listener. Sync updates
its upstream validators when it successfully parses a new feed snapshot.
It schedules the fetch in the same HTTPS budget as catalog, TXT, RFCXML,
and repair. Feed uses the internal control network.

Startup and scheduled work queue full reconciliation. Sync also probes the
catalog digest hourly while idle. A changed catalog or an accepted Feed hint
can queue a full run. Hints whose RFC has yet to appear in the eligible
catalog or mirror defer within the retry budget. Queue transactions bound
work to one running and one coalesced pending job. The shared spool lease
and PostgreSQL advisory key `-3` serialize HTTPS ownership. Key `-4` fences
short queue transactions.

The local Sync-UID operator socket lets a matching request attach to an active
run and reserves one different-scope request. A daemon-owned full run
validates and promotes its candidate. It completes the job and associated
hints in the pointer and outbox transaction. A restart can resume a ready
candidate within its audit and sequence fences. A failed publication leaves
the incumbent readable. [Reconciliation and retry](ingestion.md#run-acquisition)

A publication and its outbox entry share a transaction. Pending entries hold the attempt count and next due time. A lost or unauthenticated reply leaves the entry pending. Check the configured notification address, receiver epoch, key IDs and expiry, and `rfc.notification_outbox.next_attempt_at` when investigating backlog. Old notifications are acknowledged as superseded after the receiver checks PostgreSQL. Serve resolves the active pointer from PostgreSQL even when notifications are down. A reader that pinned an earlier generation continues under the existing retirement rules.

For operator rollback, stop the sync daemon, obtain the current publication sequence, and use the [guarded rollback command](publication.md) while serve continues running. Restart sync after the incident is resolved. Its normal schedule resumes automatic promotion and outbox delivery. If sync loses its scheduler database connection, it exits so Compose can restart it and reacquire ownership. Configure the deployment restart policy accordingly.

## Transport payloads

Issue a POST to `/internal/v1/identify` with body `{}` and epoch `bootstrap`. The signed response carries `epoch`. Use that epoch on business routes. `sync-requested` takes `event_id` (UUID), `observation_digest` (64 lowercase hex characters), `observed_at` (Unix seconds), and `reason` (`feed_publication`). `generation-committed` takes `event_id`, `generation_id`, and `publication_sequence` as well as an optional `manifest_digest`. Business replies contain `event_id` and `outcome` (`accepted`, `observed`, or `superseded`).

On the Feed-to-Sync link, `/internal/v1/feed-poll` takes
`format` (`atom` or `rss`) and optional `known`, a lowercase hexadecimal
digest of the last acknowledged sorted RFC list. A response is
`"pending"`, `"unchanged"`, `{"retry":seconds}`, or
`{"publications":[... RFC numbers ...]}`. The list has at most 256
canonical RFC numbers. Sync queues upstream work and returns inside the
existing control deadline.

Successful replies bind the raw JSON and HTTP status to the caller and initiating nonce. The response headers are `X-RFC-Request-Nonce`, `X-RFC-Receiver`, and `X-RFC-Response-Signature`. The response MAC uses a separate domain prefix from the request MAC. Each connection processes one bounded request.

The request prefix starts with `RFMCP-HMAC-SHA384-V1`. In order, the remaining lines carry the key ID, caller, audience, epoch, Unix timestamp, nonce, `POST`, literal request path, `application/json`, and decimal body length. End the prefix with a blank line and append the original JSON bytes. Send the key ID, caller, audience, epoch, timestamp, nonce, and tag in their corresponding `X-RFC-*` headers.

The response prefix starts with `RFMCP-HMAC-SHA384-RESPONSE-V1`. The remaining lines carry the key ID, receiver, caller, request nonce, decimal HTTP status, `application/json`, and decimal body length, followed by a blank line and the original JSON bytes. Both prefixes use LF line endings. Encode the 32-byte nonce, receiver epoch, and full 48-byte tag as unpadded base64url.

## Draft publication notifications

From schema 19, Sync sends committed Draft publications and rollbacks to
`/internal/v1/draft-generation-committed` on the same private listener.
It uses the Sync-to-Serve signing keys and the same nonce, receiver epoch,
and acknowledgment checks as RFC notifications. The request identifies
the exact journal event, Draft generation, independent Draft sequence,
and whether it is a rollback.

Serve verifies the event against the Draft journal using its notification
database slot. It acknowledges the current event as observed and a
verified older event as superseded. Sync retries delivery across crashes
and restarts. Serve reads the database pointer and applies current rights
regardless of notification delivery. Draft acquisition runs on the daily
schedule and Feed continues sending RFC publication hints.
## Private publication notifications

Private Serve receives RFC and Internet-Draft publication notifications on
its own internal listener. Set `RFC_SYNC_PRIVATE_SERVE_ADDR` on Sync and
`RFC_SERVE_NOTIFY_BIND` on Private Serve. Provision a separate key set using
`RFC_SYNC_PRIVATE_SERVE_KEY_ID` and `RFC_SYNC_PRIVATE_SERVE_KEY_FILE` on both
sides. Use the same receiver-first rotation procedure as the Public link.
The signed event binds the corpus, sequence, generation, manifest and
publication or rollback action. Private Serve acknowledges an event only
after observing that exact event in its scoped PostgreSQL lane.
