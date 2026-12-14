# Deploy Private MCP with OxiBelt

OxiBelt terminates client HTTPS on a dedicated Private listener. The mTLS
profile verifies the downstream client certificate and forwards its leaf
certificate over HTTP. The bearer and OIDC profile accepts clients without
certificates and preserves their original Authorization field. Private Serve
applies the configured application credential policy.
[Private ingress contract](private-ingress.md)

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
2. Install the [Private mTLS](../deploy/oxibelt.private.toml.example)
   or [Private token](../deploy/oxibelt.private-token.toml.example) OxiBelt
   configuration. Set the expected Private authority and the Private Serve
   backend address. Provision the Private edge certificate as
   `fullchain.pem` and `privkey.pem` under `RFC_PRIVATE_OXIBELT_CERT_DIR`.
   For mTLS, also install the client CA as `client-ca.pem` in that directory.
   Set `RFC_PRIVATE_INGRESS_PROXY_IP` to the same exact peer address listed
   in the Private Serve TOML. The Private ingress bridge has only the proxy
   and its Serve backend.
   In dual mode, use the [Public edge configuration](../deploy/oxibelt.dual.toml.example)
   for a separate OxiBelt service with a Public certificate in
   `RFC_OXIBELT_CERT_DIR`. Keep each edge key in its own service.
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
   Prepare the Private authentication files for Serve UID 10001.
   Keep the keys and authentication files out of the Public service and
   OxiBelt's mounts. Mount the Private credentials through
   `RFC_PRIVATE_AUTH_HOST_DIR` and install the selected Serve TOML through
   `RFC_PRIVATE_SERVE_CONFIG_HOST_FILE`.

Choose one Private credential mechanism.

| Mechanism | TOML example | Material under the Private auth directory |
| --- | --- | --- |
| mTLS | [serve.private-mtls.toml.example](../deploy/serve.private-mtls.toml.example) | `clients.json` containing lowercase SHA-256 fingerprints of allowed DER client leaf certificates. |
| Static bearer | [serve.private-bearer.toml.example](../deploy/serve.private-bearer.toml.example) | `credentials.json` containing entries with the lowercase SHA-256 `verifier` of the 32-byte secret and integer Unix-second `not_before` and `expires_at` cutoffs. Clients send the unpadded base64url encoding of that secret. |
| OIDC | [serve.private-oidc.toml.example](../deploy/serve.private-oidc.toml.example) | `subjects.json` with a `subjects` array and optional `revoked_token_ids` array, and `jwks.json` produced by the refresh service. Configure the issuer, JWKS URL, exact external MCP resource URL, and an optional `provider_ca_file`. |

For example, fingerprint a client certificate with
`openssl x509 -in client.crt -outform DER | sha256sum` and place the hex
digest in the JSON array. Give secret files mode 0400 or 0440 and ensure
the mounted files are readable by UID 10001. For OIDC, configure the issuer
to mint access tokens for the MCP resource with the `rfc-mcp:read` scope.
Run `compose run --rm --no-deps private-oidc-refresh` to write the first
key snapshot, then schedule refresh before its expiry. Only that one-shot
service has issuer egress and write access to the snapshot directory.

### Backend mTLS

For a backend network that needs cryptographic peer authentication, configure
the [Private Serve backend mTLS settings](private-ingress.md#backend-transport).
In OxiBelt, set the Private upstream `origin` to the backend HTTPS authority
and keep `preserve_host = true` for the external HTTP authority. Set
`proxy.trusted_ca_certs` to the backend server CA and configure
`upstreams.tls.client_identity` with the separate proxy-client certificate
chain and key. Set the upstream TLS server name to the DNS identity on the
backend certificate when it differs from the origin hostname. Keep CA and
hostname verification enabled and verify that an uncredentialed peer cannot
connect to the backend.

The dual-mode Public OxiBelt example buffers each MCP request up to Serve's
256 KiB request limit and opens a fresh upstream connection for each
request. This keeps the edge from racing early Serve admission responses
against a pooled HTTP connection. MCP responses continue to stream.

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
compose run --rm --no-deps oxibelt-private --check
# In dual mode also validate the Public edge.
# compose run --rm --no-deps oxibelt --check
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
client certificate fails. Check that the exposed certificate belongs to the Private OxiBelt listener and that Private Draft tools appear after the first validated archive
publishes. In dual mode, verify anonymous Public reads using a different
hostname. The two listener ports belong to OxiBelt.

## Rotate, pause, and recover

- Rotate a client allowlist, bearer verifier file, or OIDC subject file with
  an atomic replacement inside the mounted credential directory. Drain and reload
  the Private edge for a client-facing TLS key, certificate, or client CA change.
  Restart Private Serve when its optional backend TLS material changes.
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

## Kubernetes Private edge

The [Private edge manifest](../deploy/kubernetes/private-edge.yaml) uses a
dedicated client-facing proxy and backend mTLS. Apply it in the same namespace
as the RFC MCP Sync and PostgreSQL workloads, with a CNI that enforces
NetworkPolicy. PostgreSQL must be available as `postgres` and labeled
`app.kubernetes.io/name=rfc-mcp` and `app.kubernetes.io/component=postgres`.
Use the same name label on Sync with the `sync` component. Point Sync's Private
notification setting at the `rfc-private-serve` Service IP and port 8782.
Provision Schema 23 and run rights and projection preflights before starting the
workloads. The `rfc-mirror` claim must expose the prepared `serve/private`
subpath read-only to Serve.

Supply these namespace resources with the qualified image references.

| Object | Required data |
| --- | --- |
| ConfigMap `rfc-private-serve` | `serve.toml` with Private mode, the selected mechanism, and backend mTLS settings pointing to files in `/run/private-auth`. |
| ConfigMap `rfc-private-serve-environment` | `RFC_MCP_HOSTS` and `RFC_MCP_ORIGINS` for the client-facing Private authority. |
| Secret `rfc-private-serve` | `db-ca.crt`, `database-password`, `cursor-key`, and `notification-key`. Include the backend server certificate and key, proxy-client CA and fingerprint allowlist, and the chosen application credential files. |
| ConfigMap `rfc-private-edge` | `oxibelt.toml` using the matching client-facing TLS policy, `https://rfc-private-serve:8780` as upstream, and dedicated backend trust and client identity. |
| Secret `rfc-private-edge` | The edge certificate and key, downstream client CA for mTLS, backend server CA, and the separate proxy-client certificate and key. |

Bind the backend server certificate to `rfc-private-serve` and keep the Serve
Service internal. Expose the edge Service on the intended private ingress.
For mixed deployments, use the existing Public Serve and edge on their own
authority and ingress with separately scoped credentials and mounts. Keep the
private edge selector and credentials exclusive to the Private edge. The
init containers copy credentials from Kubernetes Secret projections into
read-only regular files for the application containers. For revocation or
rotation, close the affected route, update the Secret, replace the affected
pods, and verify the new configuration before reopening ingress.

### Disposable Minikube rehearsal

Use an isolated Docker store and a fresh profile with `MINIKUBE_HOME` and
`KUBECONFIG` under `/tmp`. Use the Minikube 1.39.0 Docker driver and its verified
node-image digest with Kubernetes 1.37.0, containerd, and Calico. Set
`--apiserver-name=localhost --apiserver-names=localhost,PROFILE
--apiserver-ips=127.0.0.1` so the host endpoint resolves and verifies against
the generated certificate. Select `--rootless` when using a rootless engine.
Confirm a Ready node and Ready Calico pods before running
`scripts/phase16/minikube.py` for `--mode private` and `--mode dual`. The
rehearsal uses an ext4-backed node work directory inside the disposable
Docker store and verifies connectivity from the authorized edge as well as
denial for other workloads.
