# Private Serve ingress contract

The edge terminates client-facing HTTPS and validates client certificates when
the listener requires mTLS. Private Serve authorizes the forwarded identity or
the original bearer token. Use a dedicated Private edge listener and a direct
edge-to-Serve connection. The Public MCP listener remains anonymous and uses
its existing protocol and proxy settings.

## Request fields

The edge removes incoming copies of the authentication-context fields,
including case and hyphen/underscore aliases, before creating the following
fields. It applies this to HTTP/1.1 and HTTP/2 and discards authentication
context in request trailers. It preserves `Host` and `Origin` so Serve can
validate them. It forwards a single, original `Authorization` field unchanged
when present.

| Field | Accepted value |
| --- | --- |
| `X-Forwarded-Proto` | Exactly one field with the literal `https`, derived from the downstream TLS connection. |
| `X-RFC-MCP-Client-Cert-Verified` | Exactly one field with `verified` after successful downstream client-certificate validation or `none` on a listener with client authentication disabled. |
| `Client-Cert` | Required with `verified` and absent with `none`. One RFC 9440 byte sequence with standard Base64 DER of the verified leaf, delimited by colons. The decoded leaf is limited to 16 KiB. |
| `X-Forwarded-For` | Optional single IP address reconstructed from the downstream connection. Serve uses it for admission accounting and falls back to the proxy peer IP if absent. |

The edge discards client-supplied `Client-Cert-Chain`. The backend rejects
duplicate or malformed contract fields, invalid certificate encoding, conflicting
scheme and status, a certificate chain field, and a certificate identity mixed
with bearer authentication. Missing or invalid authentication context returns
HTTP 401 with `Cache-Control: no-store`. Certificate and token values are
sensitive and must be excluded from access logs. [RFC 9440](https://www.rfc-editor.org/rfc/rfc9440.html#section-2)

For mTLS application authentication, Serve checks the leaf's validity period
and hashes its exact DER encoding with SHA-256 against the configured client
allowlist. For static bearer and OIDC, the edge sends `none`, and Serve checks
the token against the configured mechanism. Serve rechecks credential state
before returning protected MCP data. The OIDC resource metadata route requires
trusted transport and valid forwarding context and accepts a request without
a token.

## Backend transport

Use `[private_auth.proxy]` with `transport = "http"` only on a dedicated
isolated network with an unpublished backend port and exact `trusted_peers`
IP addresses for the authorized proxies. Private Serve checks the actual
socket peer before processing HTTP.

Use `transport = "mtls"` when network isolation alone is insufficient.
Configure `certificate_file` and `private_key_file` for the internal Serve
listener, `proxy_ca_file` for the dedicated CA that verifies proxy clients, and
`proxy_clients_file` as a JSON array of allowed lowercase SHA-256 fingerprints
of DER proxy leaf certificates. Each proxy validates Serve's backend CA and
DNS identity. Use separate client-facing and backend certificate material.
Authentication of the backend TLS peer grants permission to forward context.
The authenticated proxy certificate never supplies the end-user identity.

Use atomic file replacement for client allowlists and token revocations. Drain
and replace proxy connections when changing downstream client-CA policy.
Disable edge client-side session resumption and early data for Private routes.
