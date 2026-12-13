//! Application authentication and authorization for Private MCP.

use std::{
    collections::BTreeSet,
    fs,
    io::{self, Read, Write},
    net::IpAddr,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    Json,
    extract::Request,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rustls::pki_types::{CertificateDer, pem::PemObject};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
#[path = "private_auth/proxy.rs"]
mod proxy;

pub(super) use proxy::Transport as ProxyTransport;
use proxy::{ClientCertificate, ProxyCertificate, client_certificate, single};

use super::Peer;

const FILE_LIMIT: u64 = 128 * 1024;
const TOKEN_LIMIT: usize = 8192;
const JWT_LIFETIME: u64 = 900;
const JWKS_LIFETIME: u64 = 86_400;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Settings {
    proxy: proxy::Settings,
    mechanism: Mechanism,
}

#[derive(Deserialize)]
#[serde(tag = "method", rename_all = "snake_case", deny_unknown_fields)]
enum Mechanism {
    Mtls {
        clients_file: PathBuf,
    },
    Bearer {
        credentials_file: PathBuf,
    },
    Oidc {
        issuer: String,
        resource: String,
        jwks_url: String,
        provider_ca_file: Option<PathBuf>,
        jwks_file: PathBuf,
        subjects_file: PathBuf,
    },
}

#[derive(Clone)]
pub(super) struct Authentication {
    pub(super) proxy: ProxyTransport,
    mechanism: Arc<Mechanism>,
}

pub(super) struct RequestContext {
    proxy_peer: IpAddr,
    proxy_certificate: Option<ProxyCertificate>,
    certificate: Option<ClientCertificate>,
    authorization: Option<HeaderValue>,
}

impl RequestContext {
    pub(super) fn source(&self, headers: &HeaderMap) -> Result<IpAddr, StatusCode> {
        match single(headers, "x-forwarded-for").map_err(|()| StatusCode::BAD_REQUEST)? {
            Some(value) => value
                .to_str()
                .ok()
                .and_then(|value| value.parse::<IpAddr>().ok())
                .map(|ip| ip.to_canonical())
                .ok_or(StatusCode::BAD_REQUEST),
            None => Ok(self.proxy_peer),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Credential {
    verifier: String,
    not_before: u64,
    expires_at: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Access {
    subjects: BTreeSet<String>,
    #[serde(default)]
    revoked_token_ids: BTreeSet<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct KeySnapshot {
    issuer: String,
    fetched_at: u64,
    expires_at: u64,
    keys: Vec<Jwk>,
}

#[derive(Deserialize, Serialize)]
struct Jwk {
    kid: String,
    kty: String,
    alg: Option<String>,
    #[serde(rename = "use")]
    usage: Option<String>,
    n: String,
    e: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JwtHeader {
    alg: String,
    typ: String,
    kid: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Audience {
    One(String),
    Many(Vec<String>),
}

#[derive(Deserialize)]
struct Claims {
    iss: String,
    aud: Audience,
    sub: String,
    jti: String,
    client_id: String,
    scope: String,
    iat: u64,
    nbf: Option<u64>,
    exp: u64,
}

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid Private authentication material",
    )
}

fn unix_time() -> io::Result<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_secs())
        .map_err(|_| invalid())
}

fn credential_file(path: &Path, secret: bool) -> io::Result<Vec<u8>> {
    if !path.is_absolute()
        || path
            .components()
            .any(|part| part == std::path::Component::ParentDir)
    {
        return Err(invalid());
    }
    let file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| invalid())?;
    let metadata = file.metadata().map_err(|_| invalid())?;
    if !metadata.is_file() || metadata.mode() & 0o022 != 0 || secret && metadata.mode() & 0o007 != 0
    {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    file.take(FILE_LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| invalid())?;
    if bytes.is_empty() || bytes.len() as u64 > FILE_LIMIT {
        return Err(invalid());
    }
    Ok(bytes)
}

fn load<T: DeserializeOwned>(path: &Path, secret: bool) -> io::Result<T> {
    serde_json::from_slice(&credential_file(path, secret)?).map_err(|_| invalid())
}

fn https_url(input: &str) -> io::Result<reqwest::Url> {
    let url = reqwest::Url::parse(input).map_err(|_| invalid())?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || (url.as_str() != input && url.as_str().strip_suffix('/') != Some(input))
    {
        return Err(invalid());
    }
    Ok(url)
}

fn certificates(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
    let bytes = credential_file(path, false)?;
    let certs = CertificateDer::pem_slice_iter(&bytes)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| invalid())?;
    if certs.is_empty() {
        return Err(invalid());
    }
    Ok(certs)
}

impl Authentication {
    pub(super) fn load(settings: Settings) -> io::Result<Self> {
        match &settings.mechanism {
            Mechanism::Mtls { clients_file } => {
                read_clients(clients_file)?;
            }
            Mechanism::Bearer { credentials_file } => {
                read_credentials(credentials_file)?;
            }
            Mechanism::Oidc {
                issuer,
                resource,
                jwks_url,
                jwks_file,
                subjects_file,
                ..
            } => {
                https_url(issuer)?;
                https_url(jwks_url)?;
                if https_url(resource)?.path() != "/mcp" {
                    return Err(invalid());
                }
                read_jwks(jwks_file, issuer, unix_time()?)?;
                let _: Access = load(subjects_file, true)?;
            }
        }
        Ok(Self {
            proxy: ProxyTransport::load(settings.proxy)?,
            mechanism: Arc::new(settings.mechanism),
        })
    }

    pub(super) fn context(&self, request: &Request) -> Result<RequestContext, ()> {
        let proxy_peer = request.extensions().get::<Peer>().ok_or(())?.0;
        let proxy_certificate = request.extensions().get::<ProxyCertificate>().copied();
        if !self.proxy.trusts(proxy_peer, proxy_certificate) || request.uri().query().is_some() {
            return Err(());
        }
        let certificate = client_certificate(request.headers())?;
        let authorization =
            single(request.headers(), header::AUTHORIZATION.as_str())?.map(|value| {
                let mut value = value.clone();
                value.set_sensitive(true);
                value
            });
        match self.mechanism.as_ref() {
            Mechanism::Mtls { .. } if certificate.is_some() && authorization.is_none() => (),
            Mechanism::Bearer { .. } | Mechanism::Oidc { .. } if certificate.is_none() => (),
            _ => return Err(()),
        }
        Ok(RequestContext {
            proxy_peer,
            proxy_certificate,
            certificate,
            authorization,
        })
    }

    pub(super) fn authorized(&self, context: &RequestContext) -> bool {
        let Ok(now) = unix_time() else {
            return false;
        };
        if !self
            .proxy
            .trusts(context.proxy_peer, context.proxy_certificate)
        {
            return false;
        }
        match self.mechanism.as_ref() {
            Mechanism::Mtls { clients_file } => context.certificate.is_some_and(|certificate| {
                certificate.current(now)
                    && read_clients(clients_file)
                        .is_ok_and(|keys| keys.contains(&certificate.fingerprint))
            }),
            Mechanism::Bearer { credentials_file } => bearer(context.authorization.as_ref())
                .is_some_and(|token| {
                    read_credentials(credentials_file)
                        .is_ok_and(|credentials| matches_static(&credentials, token, now))
                }),
            Mechanism::Oidc {
                issuer,
                resource,
                jwks_file,
                subjects_file,
                ..
            } => bearer(context.authorization.as_ref()).is_some_and(|token| {
                let Ok(keys) = read_jwks(jwks_file, issuer, now) else {
                    return false;
                };
                let Ok(access) = load(subjects_file, true) else {
                    return false;
                };
                validate_jwt(token, issuer, resource, &keys, &access, now)
            }),
        }
    }

    pub(super) fn reject(&self) -> Response {
        let challenge = match self.mechanism.as_ref() {
            Mechanism::Oidc { resource, .. } => HeaderValue::from_str(&format!(
                "Bearer resource_metadata=\"{}\", scope=\"rfc-mcp:read\"",
                resource.trim_end_matches("/mcp").to_owned()
                    + "/.well-known/oauth-protected-resource/mcp"
            ))
            .ok(),
            Mechanism::Bearer { .. } => Some(HeaderValue::from_static("Bearer")),
            Mechanism::Mtls { .. } => None,
        };
        let mut response = StatusCode::UNAUTHORIZED.into_response();
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        if let Some(value) = challenge {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, value);
        }
        response
    }

    pub(super) fn discovery(&self) -> Response {
        match self.mechanism.as_ref() {
            Mechanism::Oidc {
                issuer, resource, ..
            } => Json(serde_json::json!({
                "resource": resource, "authorization_servers": [issuer],
                "scopes_supported": ["rfc-mcp:read"], "bearer_methods_supported": ["header"]
            }))
            .into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        }
    }
}

pub(super) async fn refresh_oidc_keys(settings: Settings) -> io::Result<()> {
    #[derive(Deserialize)]
    struct Metadata {
        issuer: String,
        jwks_uri: String,
    }
    #[derive(Deserialize)]
    struct KeySet {
        keys: Vec<serde_json::Value>,
    }

    let Mechanism::Oidc {
        issuer,
        jwks_url,
        jwks_file,
        provider_ca_file,
        ..
    } = settings.mechanism
    else {
        return Err(invalid());
    };
    https_url(&issuer)?;
    let configured_jwks = https_url(&jwks_url)?;
    let discovery = https_url(&format!(
        "{}/.well-known/openid-configuration",
        issuer.trim_end_matches('/')
    ))?;
    let mut builder = rfc_mcp_docker::https_client_builder()
        .tls_backend_rustls()
        .https_only(true)
        .no_proxy()
        .retry(reqwest::retry::never())
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10));
    if let Some(ca_file) = provider_ca_file {
        let pem = credential_file(&ca_file, false)?;
        let ca = reqwest::Certificate::from_pem(&pem).map_err(|_| invalid())?;
        builder = builder.tls_certs_only([ca]);
    }
    let http = builder
        .build()
        .map_err(|_| io::Error::other("Private OIDC TLS setup failed"))?;
    let metadata: Metadata = fetch_json(&http, discovery)
        .await
        .map_err(|_| io::Error::other("could not verify or read Private OIDC issuer metadata"))?;
    if metadata.issuer != issuer || metadata.jwks_uri != jwks_url {
        return Err(io::Error::other(
            "Private OIDC issuer metadata differs from the configuration",
        ));
    }
    let key_set: KeySet = fetch_json(&http, configured_jwks)
        .await
        .map_err(|_| io::Error::other("could not verify or read Private OIDC signing keys"))?;
    let mut keys = Vec::new();
    for key in key_set.keys {
        if key["kty"] == "RSA"
            && (key["alg"].is_null() || key["alg"] == "RS256")
            && (key["use"].is_null() || key["use"] == "sig")
        {
            keys.push(serde_json::from_value(key).map_err(|_| invalid())?);
        }
    }
    let fetched_at = unix_time()?;
    let expires_at = fetched_at.checked_add(JWKS_LIFETIME).ok_or_else(invalid)?;
    validate_jwks(&keys)?;
    let snapshot = KeySnapshot {
        issuer,
        fetched_at,
        expires_at,
        keys,
    };
    store_snapshot(&jwks_file, &snapshot)
}

async fn fetch_json<T: DeserializeOwned>(
    http: &reqwest::Client,
    url: reqwest::Url,
) -> io::Result<T> {
    let mut response = http.get(url).send().await.map_err(|_| invalid())?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| invalid())? {
        if bytes.len().saturating_add(chunk.len()) as u64 > FILE_LIMIT {
            return Err(invalid());
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| invalid())
}

fn store_snapshot(path: &Path, snapshot: &KeySnapshot) -> io::Result<()> {
    let directory = path
        .parent()
        .filter(|_| path.is_absolute())
        .ok_or_else(invalid)?;
    let mut random = [0; 16];
    getrandom::fill(&mut random).map_err(|_| invalid())?;
    let temporary = directory.join(format!(".oidc-{}.pending", URL_SAFE_NO_PAD.encode(random)));
    let outcome = (|| {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o644)
            .open(&temporary)?;
        let bytes = serde_json::to_vec(snapshot).map_err(|_| invalid())?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        fs::File::open(directory)?.sync_all()
    })();
    if outcome.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    outcome.map_err(|_| invalid())
}

fn bearer(value: Option<&HeaderValue>) -> Option<&str> {
    let (scheme, token) = value?.to_str().ok()?.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("Bearer")
        || token.is_empty()
        || token.len() > TOKEN_LIMIT
        || !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
    {
        return None;
    }
    Some(token)
}

fn read_clients(path: &Path) -> io::Result<BTreeSet<[u8; 32]>> {
    let fingerprints: BTreeSet<String> = load(path, true)?;
    fingerprints
        .into_iter()
        .map(|value| hex32(&value).ok_or_else(invalid))
        .collect()
}

fn read_credentials(path: &Path) -> io::Result<Vec<Credential>> {
    let entries: Vec<Credential> = load(path, true)?;
    if entries.len() > 512
        || entries
            .iter()
            .any(|entry| entry.not_before >= entry.expires_at || hex32(&entry.verifier).is_none())
    {
        return Err(invalid());
    }
    Ok(entries)
}

fn hex32(value: &str) -> Option<[u8; 32]> {
    rfc_core::BlobDigest::from_hex(value).map(|value| *value.as_bytes())
}

fn matches_static(credentials: &[Credential], token: &str, now: u64) -> bool {
    let Some(secret) = URL_SAFE_NO_PAD
        .decode(token)
        .ok()
        .filter(|bytes| bytes.len() == 32)
    else {
        return false;
    };
    let digest: [u8; 32] = Sha256::digest(secret).into();
    let mut authorized = subtle::Choice::from(0);
    for entry in credentials {
        if let Some(verifier) = hex32(&entry.verifier) {
            authorized |= verifier.ct_eq(&digest)
                & subtle::Choice::from(u8::from(entry.not_before <= now && now < entry.expires_at));
        }
    }
    bool::from(authorized)
}

fn read_jwks(path: &Path, issuer: &str, now: u64) -> io::Result<Vec<Jwk>> {
    let snapshot: KeySnapshot = load(path, false)?;
    if snapshot.issuer != issuer
        || snapshot.fetched_at > now
        || snapshot.expires_at <= now
        || snapshot.expires_at.saturating_sub(snapshot.fetched_at) > JWKS_LIFETIME
    {
        return Err(invalid());
    }
    validate_jwks(&snapshot.keys)?;
    Ok(snapshot.keys)
}

fn validate_jwks(keys: &[Jwk]) -> io::Result<()> {
    if keys.is_empty() || keys.len() > 32 {
        return Err(invalid());
    }
    let mut identifiers = BTreeSet::new();
    if keys.iter().any(|key| {
        key.kid.is_empty()
            || key.kid.len() > 256
            || !identifiers.insert(&key.kid)
            || key.kty != "RSA"
            || key
                .alg
                .as_deref()
                .is_some_and(|algorithm| algorithm != "RS256")
            || key.usage.as_deref().is_some_and(|usage| usage != "sig")
            || !URL_SAFE_NO_PAD
                .decode(&key.n)
                .is_ok_and(|value| (256..=1024).contains(&value.len()))
            || !URL_SAFE_NO_PAD
                .decode(&key.e)
                .is_ok_and(|value| (1..=5).contains(&value.len()))
    }) {
        return Err(invalid());
    }
    Ok(())
}

fn validate_jwt(
    token: &str,
    issuer: &str,
    resource: &str,
    keys: &[Jwk],
    access: &Access,
    now: u64,
) -> bool {
    let Some((signed, signature)) = token.rsplit_once('.') else {
        return false;
    };
    let Some((header, claims)) = signed.split_once('.') else {
        return false;
    };
    let Some(header) = decode_json::<JwtHeader>(header) else {
        return false;
    };
    if header.alg != "RS256" || !matches!(header.typ.as_str(), "at+jwt" | "application/at+jwt") {
        return false;
    }
    let Some(key) = keys.iter().find(|key| key.kid == header.kid) else {
        return false;
    };
    let Some((n, e, signature)) = URL_SAFE_NO_PAD
        .decode(&key.n)
        .ok()
        .zip(URL_SAFE_NO_PAD.decode(&key.e).ok())
        .zip(URL_SAFE_NO_PAD.decode(signature).ok())
        .map(|((n, e), signature)| (n, e, signature))
    else {
        return false;
    };
    if (ring::signature::RsaPublicKeyComponents { n, e })
        .verify(
            &ring::signature::RSA_PKCS1_2048_8192_SHA256,
            signed.as_bytes(),
            &signature,
        )
        .is_err()
    {
        return false;
    }
    let Some(claims) = decode_json::<Claims>(claims) else {
        return false;
    };
    let audience = match claims.aud {
        Audience::One(audience) => audience == resource,
        Audience::Many(audiences) => audiences.iter().any(|audience| audience == resource),
    };
    audience
        && claims.iss == issuer
        && claims.iat <= now
        && now < claims.exp
        && claims.exp.saturating_sub(claims.iat) <= JWT_LIFETIME
        && claims.nbf.is_none_or(|not_before| not_before <= now)
        && !claims.sub.is_empty()
        && !claims.jti.is_empty()
        && !claims.client_id.is_empty()
        && claims
            .scope
            .split_ascii_whitespace()
            .any(|scope| scope == "rfc-mcp:read")
        && access.subjects.contains(&claims.sub)
        && !access.revoked_token_ids.contains(&claims.jti)
}

fn decode_json<T: DeserializeOwned>(value: &str) -> Option<T> {
    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(value).ok()?).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_rate_limit_uses_one_proxy_forwarded_address() {
        let peer = "172.30.71.3".parse().unwrap();
        let context = RequestContext {
            proxy_peer: peer,
            proxy_certificate: None,
            certificate: None,
            authorization: None,
        };
        let mut headers = HeaderMap::new();
        headers.insert("x-real-ip", HeaderValue::from_static("192.0.2.10"));
        assert_eq!(context.source(&headers).unwrap(), peer);

        headers.insert("x-forwarded-for", HeaderValue::from_static("192.0.2.11"));
        assert_eq!(
            context.source(&headers).unwrap(),
            "192.0.2.11".parse::<IpAddr>().unwrap()
        );
        headers.append("x-forwarded-for", HeaderValue::from_static("192.0.2.12"));
        assert_eq!(context.source(&headers), Err(StatusCode::BAD_REQUEST));
    }

    #[test]
    fn bearer_rejects_ambiguous_or_noncanonical_headers() {
        let mut headers = HeaderMap::new();
        assert!(bearer(single(&headers, "authorization").ok().flatten()).is_none());
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("bEaReR abc.XYZ-01_"),
        );
        assert_eq!(
            bearer(single(&headers, "authorization").ok().flatten()),
            Some("abc.XYZ-01_")
        );
        headers.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer xyz"),
        );
        assert!(bearer(single(&headers, "authorization").ok().flatten()).is_none());
        for value in [
            "Bearer  xyz",
            "Bearer a,b",
            "Bearer a=b",
            "Bearer",
            "Basic xyz",
        ] {
            headers.insert(header::AUTHORIZATION, HeaderValue::from_static(value));
            assert!(bearer(single(&headers, "authorization").ok().flatten()).is_none());
        }
    }

    #[test]
    fn bearer_verifier_is_bound_to_the_exact_secret_and_window() {
        let secret = [51u8; 32];
        let token = URL_SAFE_NO_PAD.encode(secret);
        let verifier = rfc_core::BlobDigest::from_bytes(Sha256::digest(secret).into()).to_string();
        let credentials = [Credential {
            verifier,
            not_before: 10,
            expires_at: 20,
        }];
        assert!(!matches_static(&credentials, &token, 9));
        assert!(matches_static(&credentials, &token, 10));
        assert!(!matches_static(&credentials, &token, 20));
        assert!(!matches_static(
            &credentials,
            &URL_SAFE_NO_PAD.encode([52u8; 32]),
            11
        ));
        assert!(!matches_static(&[], &token, 11));
    }
}
