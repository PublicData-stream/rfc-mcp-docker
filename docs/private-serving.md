# Deploy Private MCP with OxiBelt

Private Serve uses native TLS on its dedicated ingress bridge. OxiBelt peeks
at the ClientHello to select the exact configured Private DNS name, then
forwards the TCP stream to Serve. The client verifies Serve's certificate.
With mTLS, Serve verifies the client's original certificate and checks the
local fingerprint allowlist. The proxy holds its own TLS key for its HTTPS
listener. Private Serve holds the Private endpoint TLS key and credentials.
Private Serve accounts for requests by socket peer, so clients behind a
single passthrough proxy share one Serve-side IP rate-limit bucket.

The deployment overlays require a build that has passed the Phase 16
activation gates. Builds that retain the Private configuration guards
reject these configurations during preflight.

## Prepare configuration and credentials

1. Use the [private-only environment example](../deploy/compose.private.env.example)
   or the [dual-mode environment example](../deploy/compose.dual.env.example).
   Supply the qualified application and OxiBelt image digests. Replace the
   host addresses and DNS names in the Compose environment, OxiBelt config,
   and Serve settings together. In dual mode, create the external Public ingress
   bridge with the subnet containing `RFC_INGRESS_SERVE_IP` and
   `RFC_INGRESS_PROXY_IP`. Bind the Private published port to the intended
   private host interface. The example uses separate Public and Private host
   addresses so both can publish TCP port 443.
2. Install the [private-only](../deploy/oxibelt.private.toml.example) or
   [dual-mode](../deploy/oxibelt.dual.toml.example) OxiBelt configuration.
   Set the Private stream rule to the exact external DNS name and the
   Private Serve address. For private-only, provision a separate certificate
   for OxiBelt's unpublished loopback HTTPS listener. For dual mode,
   provision the Public certificate for OxiBelt's published HTTPS listener.
   In either case install OxiBelt's pair as `fullchain.pem` and `privkey.pem`
   under `RFC_OXIBELT_CERT_DIR`.
3. Provision the PostgreSQL and mirror directories as in
   [Compose deployment](deployment.md). Install the
   [private-only](../deploy/pg_hba.private.conf.example) or
   [dual-mode](../deploy/pg_hba.dual.conf.example) HBA rules and match their
   CIDRs to the Compose environment. Provision distinct PostgreSQL passwords
   for Sync and each Serve instance. Give PostgreSQL and each runtime role
   their own file copies under their respective UIDs. Provision independent
   48-byte random cursor and notification keys for each Serve instance.
   Sync and its matching receiver each need a copy of that mode's notification
   key. See [control credentials](control.md#private-listeners-and-credentials).
4. Copy the [private-only](../deploy/ingestion.private.toml.example) or
   [dual-mode](../deploy/ingestion.dual.toml.example) ingestion example.
   Set the approved inspection reference, daily transport and runtime budget,
   and projected storage allowance. In dual mode, the existing reviewed
   Public Draft refresh uses its own `[ingestion.draft]` settings. Set its
   reviewed revisions and inspection reference to run it alongside the
   Private archive. See [archive operations](ingestion.md#private-archive-backfill).
5. Provision the policy journal on independently protected storage writable
   by Sync UID 10002. Mount it through `RFC_POLICY_JOURNAL_HOST_DIR`.
   Prepare the Private TLS and authentication files for Serve UID 10001.
   Keep the keys and authentication files out of the Public service and
   OxiBelt's mounts. Mount the Private credentials through
   `RFC_PRIVATE_AUTH_HOST_DIR` and install the selected Serve TOML through
   `RFC_PRIVATE_SERVE_CONFIG_HOST_FILE`.

Choose one Private credential mechanism.

| Mechanism | TOML example | Material under the Private auth directory |
| --- | --- | --- |
| mTLS | [serve.private-mtls.toml.example](../deploy/serve.private-mtls.toml.example) | `server.crt`, `server.key`, `client-ca.crt`, and `clients.json` containing lowercase SHA-256 fingerprints of allowed DER client leaf certificates. |
| Static bearer | [serve.private-bearer.toml.example](../deploy/serve.private-bearer.toml.example) | `server.crt`, `server.key`, and `credentials.json` containing entries with the lowercase SHA-256 `verifier` of the 32-byte secret and integer Unix-second `not_before` and `expires_at` cutoffs. Clients send the unpadded base64url encoding of that secret. |
| OIDC | [serve.private-oidc.toml.example](../deploy/serve.private-oidc.toml.example) | `server.crt`, `server.key`, `subjects.json` with a `subjects` array and optional `revoked_token_ids` array, and `jwks.json` produced by the refresh service. Configure the issuer, JWKS URL, exact external MCP resource URL, and an optional `provider_ca_file`. |

For example, fingerprint a client certificate with
`openssl x509 -in client.crt -outform DER | sha256sum` and place the hex
digest in the JSON array. Give secret files mode 0400 or 0440 and ensure
the mounted files are readable by UID 10001. For OIDC, configure the issuer
to mint access tokens for the MCP resource with the `rfc-mcp:read` scope.
Run `compose run --rm --no-deps private-oidc-refresh` to write the first
key snapshot, then schedule refresh before its expiry. Only that one-shot
service has issuer egress and write access to the snapshot directory.

## Start and verify

Run the following from the repository root with Bash. Choose **one**
Compose function definition and point the environment file at the
configured host files.

```sh
compose() {
  docker compose --project-directory . --env-file /srv/rfc-mcp/private.env \
    -f deploy/compose.private-only.yml -f deploy/compose.private.yml "$@"
}
```

```sh
compose() {
  docker compose --project-directory . --env-file /srv/rfc-mcp/dual.env \
    -f compose.yml -f deploy/compose.private.yml -f deploy/compose.dual-edge.yml "$@"
}
```

For an existing deployment, take a verified paired backup and stop the stack
in the maintenance window before adding Private database provisioning. For
either topology, validate the resolved model and the actual secret copies.

```sh
set -o pipefail
compose config --quiet
compose config --format json | python3 -B scripts/deploy/check-serving-secrets.py
compose run --rm --no-deps oxibelt --check
compose run --rm --no-deps volume-admin
compose up -d --wait postgres
```

Initialize the trusted ledger on a fresh database, or once on an existing
database whose current safety history you have independently verified.

```sh
compose run --rm --no-deps sync-rights-preflight policy init-ledger
compose up -d --wait
```

After recovery use the trusted ledger replay procedure below in place of
initialization. Check the Private Serve health and readiness once an RFC
generation has published. Test through the proxy with revision
`2026-07-28` over Streamable HTTP using the
[MCP request examples](mcp.md). Use a trusted Private CA and the configured
client credential. In mTLS mode verify that the same request without the
client certificate fails. Check that the exposed certificate is Private
Serve's and that Private Draft tools appear after the first validated archive
publishes. In dual mode, verify anonymous Public reads using a different
hostname. The two listener ports belong to OxiBelt.

## Rotate, pause, and recover

- Rotate a client allowlist, bearer verifier file, or OIDC subject file with
  an atomic replacement inside the mounted credential directory. Restart
  Private Serve for a server key, TLS certificate, or client CA change.
  Use the [receiver-first key procedure](control.md#clock-and-key-rotation)
  for each notification link. Rotate database passwords in a maintenance
  window and recheck the normalized Compose secrets before restarting.
- Use `draft status --json --mode private` and `draft archive pause
  --mode private` through the Sync service to inspect or pause Private
  Draft work. Unpause with `draft archive resume --mode private`. See
  [RFC and Draft acquisition](ingestion.md#private-archive-backfill) for
  gap review and rollback. Protocol queries use committed snapshots.
- Close both proxy routes for a paired restore. Follow
  [backup and restore](publication.md#backup-and-restore), replay any newer
  restrictions from the protected journal, and run
  `policy refresh-startup`. Start the projection preflights before
  either Serve. Compare each mode's pointers, sequence, manifests, original
  ranges, and notification state before reopening ingress.
