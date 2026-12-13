//! Transport authentication and the HTTP contract for the Private ingress.

use std::{collections::BTreeSet, io, net::IpAddr, path::PathBuf, sync::Arc};

use axum::http::{HeaderMap, HeaderValue};
use base64::{Engine, engine::general_purpose::STANDARD};
use rustls::{
    RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::{NoServerSessionStorage, WebPkiClientVerifier},
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio_rustls::TlsAcceptor;
use x509_cert::{Certificate, der::Decode};

use super::{certificates, credential_file, invalid, read_clients};

const SCHEME: &str = "x-forwarded-proto";
const VERIFIED: &str = "x-rfc-mcp-client-cert-verified";
const CLIENT_CERT: &str = "client-cert";
const MAX_CERTIFICATE_BYTES: usize = 16 * 1024;

#[derive(Deserialize)]
#[serde(tag = "transport", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Settings {
    Http {
        trusted_peers: Vec<IpAddr>,
    },
    Mtls {
        certificate_file: PathBuf,
        private_key_file: PathBuf,
        proxy_ca_file: PathBuf,
        proxy_clients_file: PathBuf,
    },
}

#[derive(Clone)]
pub(in crate::public) enum Transport {
    Http(Arc<BTreeSet<IpAddr>>),
    Mtls {
        acceptor: TlsAcceptor,
        clients_file: Arc<PathBuf>,
    },
}

impl Transport {
    pub(super) fn load(settings: Settings) -> io::Result<Self> {
        match settings {
            Settings::Http { trusted_peers } => {
                let mut peers = BTreeSet::new();
                for peer in trusted_peers {
                    let peer = peer.to_canonical();
                    if peer.is_unspecified() || peer.is_multicast() || !peers.insert(peer) {
                        return Err(invalid());
                    }
                }
                if peers.is_empty() {
                    return Err(invalid());
                }
                Ok(Self::Http(Arc::new(peers)))
            }
            Settings::Mtls {
                certificate_file,
                private_key_file,
                proxy_ca_file,
                proxy_clients_file,
            } => {
                if read_clients(&proxy_clients_file)?.is_empty() {
                    return Err(invalid());
                }
                let mut roots = RootCertStore::empty();
                for certificate in certificates(&proxy_ca_file)? {
                    roots.add(certificate).map_err(|_| invalid())?;
                }
                #[allow(deprecated, reason = "Use the same Ring TLS provider as PostgreSQL")]
                let provider = Arc::new(rustls::crypto::ring::default_provider());
                let verifier =
                    WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
                        .build()
                        .map_err(|_| invalid())?;
                let key = PrivateKeyDer::from_pem_slice(&credential_file(&private_key_file, true)?)
                    .map_err(|_| invalid())?;
                let mut config = ServerConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .map_err(|_| invalid())?
                    .with_client_cert_verifier(verifier)
                    .with_single_cert(certificates(&certificate_file)?, key)
                    .map_err(|_| invalid())?;
                config.send_tls13_tickets = 0;
                config.session_storage = Arc::new(NoServerSessionStorage {});
                config.alpn_protocols = vec![b"http/1.1".to_vec()];
                Ok(Self::Mtls {
                    acceptor: TlsAcceptor::from(Arc::new(config)),
                    clients_file: Arc::new(proxy_clients_file),
                })
            }
        }
    }

    pub(in crate::public) fn proxy_certificate(
        chain: Option<&[CertificateDer<'_>]>,
    ) -> Option<ProxyCertificate> {
        ClientCertificate::parse(chain?.first()?.as_ref()).map(ProxyCertificate)
    }

    pub(in crate::public) fn trusts(
        &self,
        peer: IpAddr,
        certificate: Option<ProxyCertificate>,
    ) -> bool {
        match self {
            Self::Http(peers) => certificate.is_none() && peers.contains(&peer),
            Self::Mtls { clients_file, .. } => certificate.is_some_and(|ProxyCertificate(cert)| {
                super::unix_time().is_ok_and(|now| cert.current(now))
                    && read_clients(clients_file)
                        .is_ok_and(|clients| clients.contains(&cert.fingerprint))
            }),
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::public) struct ProxyCertificate(ClientCertificate);

#[derive(Clone, Copy)]
pub(super) struct ClientCertificate {
    pub(super) fingerprint: [u8; 32],
    not_before: u64,
    not_after: u64,
}

impl ClientCertificate {
    fn parse(der: &[u8]) -> Option<Self> {
        if der.len() > MAX_CERTIFICATE_BYTES {
            return None;
        }
        let validity = Certificate::from_der(der).ok()?.tbs_certificate.validity;
        Some(Self {
            fingerprint: Sha256::digest(der).into(),
            not_before: validity.not_before.to_unix_duration().as_secs(),
            not_after: validity.not_after.to_unix_duration().as_secs(),
        })
    }

    pub(super) fn current(self, now: u64) -> bool {
        (self.not_before..=self.not_after).contains(&now)
    }
}

pub(super) fn client_certificate(headers: &HeaderMap) -> Result<Option<ClientCertificate>, ()> {
    if headers.contains_key("client-cert-chain")
        || headers.keys().any(|name| {
            let name = name.as_str();
            name.contains('_')
                && [SCHEME, VERIFIED, CLIENT_CERT, "client-cert-chain"]
                    .contains(&name.replace('_', "-").as_str())
        })
        || single(headers, SCHEME)?.is_none_or(|value| value != "https")
    {
        return Err(());
    }
    match (single(headers, VERIFIED)?, single(headers, CLIENT_CERT)?) {
        (Some(status), None) if status == "none" => Ok(None),
        (Some(status), Some(value)) if status == "verified" => {
            let encoded = value.to_str().map_err(|_| ())?;
            let encoded = encoded
                .strip_prefix(':')
                .and_then(|s| s.strip_suffix(':'))
                .ok_or(())?;
            if encoded.len() > MAX_CERTIFICATE_BYTES.div_ceil(3) * 4 {
                return Err(());
            }
            let der = STANDARD.decode(encoded).map_err(|_| ())?;
            ClientCertificate::parse(&der).map(Some).ok_or(())
        }
        _ => Err(()),
    }
}

pub(super) fn single<'a>(
    headers: &'a HeaderMap,
    name: &str,
) -> Result<Option<&'a HeaderValue>, ()> {
    let mut values = headers.get_all(name).iter();
    let value = values.next();
    if values.next().is_some() {
        Err(())
    } else {
        Ok(value)
    }
}
