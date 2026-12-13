//! PostgreSQL connection checks and the read-only corpus interface.

use crate::{
    blob::BlobReader,
    manifest::{Audit, Coverage, Edge, Ingestion, Manifest, Member},
};
use rfc_core::{BlobDigest, ByteRange, GenerationId, RfcNumber, ServingMode};
use rustls::pki_types::{CertificateDer, pem::PemObject};
use std::env;
use std::fs::File;
use std::io::{self, Read};
use std::path::PathBuf;
use std::time::Duration;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_postgres::{
    Client, Connection, GenericClient, IsolationLevel, Socket, Transaction, config::SslMode,
};
use tokio_postgres_rustls::MakeRustlsConnect;

mod pool;
pub use pool::{PoolClass, PoolConfig, PoolError, ReadOutcome, ServePool};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const SCHEMA_VERSIONS: [i32; 23] = [
    1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
];
/// The latest migration required by this build.
pub const STORAGE_SCHEMA_VERSION: i32 = SCHEMA_VERSIONS[SCHEMA_VERSIONS.len() - 1];
const READ_DEADLINE: Duration = Duration::from_secs(15);
const PUBLIC_READS: &[&str] = &[
    "schema_migrations",
    "blobs",
    "source_observations",
    "rfc_identities",
    "document_versions",
    "generations",
    "active_generation",
    "generation_documents",
    "sections",
    "text_chunks",
    "notice_ranges",
    "relation_evidence",
    "rfc_relations",
    "edge_evidence",
    "relation_coverage",
    "document_lexemes",
    "generation_ingestion",
    "generation_audit",
    "generation_source_evidence",
    "generation_policy",
    "policy_receipts",
    "source_rights",
    "source_restrictions",
];
const SERVING_PROJECTION: &[&str] = &[
    "active_generation",
    "blobs",
    "byte_index_control",
    "byte_index_postings",
    "byte_index_state",
    "document_lexemes",
    "document_versions",
    "edge_evidence",
    "generation_audit",
    "generation_documents",
    "generation_ingestion",
    "generation_policy",
    "generation_source_evidence",
    "generations",
    "policy_receipts",
    "policy_state",
    "relation_coverage",
    "rfc_relations",
    "sections",
    "source_observations",
    "source_restrictions",
    "source_rights",
];

/// Expected role for the executable opening a storage repository.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum RuntimeRole {
    Serve,
    ServePrivate,
    Sync,
}

impl RuntimeRole {
    fn name(self) -> &'static str {
        match self {
            Self::Serve => "rfc_serve",
            Self::ServePrivate => "rfc_serve_private",
            Self::Sync => "rfc_sync",
        }
    }

    fn read_schema(self) -> &'static str {
        match self {
            Self::Serve => "rfc_public_read",
            Self::ServePrivate => "rfc_private_read",
            Self::Sync => "",
        }
    }

    pub fn for_mode(mode: ServingMode) -> Self {
        match mode {
            ServingMode::Public => Self::Serve,
            ServingMode::Private => Self::ServePrivate,
        }
    }

    fn privileges(self, schema: usize) -> Vec<String> {
        if schema >= 22 && self != Self::Sync {
            let projection = self.read_schema();
            let mut grants = vec![
                "schema_migrations:SELECT".to_owned(),
                format!("{projection}.lock_generation(bigint):EXECUTE"),
                format!("{projection}.lock_policy():EXECUTE"),
            ];
            grants.extend(
                SERVING_PROJECTION
                    .iter()
                    .map(|name| format!("{projection}.{name}:SELECT")),
            );
            if self == Self::Serve {
                grants.extend(
                    [
                        "rfc_public_read.draft_public_generations:SELECT",
                        "rfc_public_read.draft_public_revisions:SELECT",
                        "rfc_public_read.draft_public_artifacts:SELECT",
                        "draft_read_lock(bigint):EXECUTE",
                        "draft_denied(text,smallint):EXECUTE",
                        "observe_draft_publication(bigint,bigint,bytea,text):EXECUTE",
                    ]
                    .map(str::to_owned),
                );
            } else if schema >= 23 {
                grants.extend(
                    [
                        "rfc_private_read.draft_generations:SELECT",
                        "rfc_private_read.draft_revisions:SELECT",
                        "rfc_private_read.draft_artifacts:SELECT",
                        "rfc_private_read.rfc_approvals:SELECT",
                        "rfc_private_read.draft_denied(bigint, text, smallint):EXECUTE",
                        "rfc_private_read.lock_draft(bigint):EXECUTE",
                        "rfc_private_read.observe_publication(text, bigint, bigint, bytea, text):EXECUTE",
                    ]
                    .map(str::to_owned),
                );
            }
            return grants;
        }
        let mut grants: Vec<_> = PUBLIC_READS
            .iter()
            .map(|name| format!("{name}:SELECT"))
            .collect();
        match self {
            Self::ServePrivate => unreachable!("Private Serve requires projected storage"),
            Self::Serve => grants.extend(
                [
                    "pg_advisory_xact_lock_shared(bigint):EXECUTE",
                    "policy_state.singleton:SELECT",
                    "policy_state.rights_epoch:SELECT",
                    "policy_restrictions.rfc_id:SELECT",
                    "policy_restrictions.ceiling:SELECT",
                    "policy_restrictions.epoch:SELECT",
                    "policy_restrictions.denied:SELECT",
                ]
                .map(str::to_owned),
            ),
            Self::Sync => {
                for name in [
                    "sync_jobs",
                    "control_events",
                    "notification_outbox",
                    "blob_deletion_queue",
                    "ingestion_checkpoints",
                    "policy_state",
                    "policy_restrictions",
                ] {
                    grants.push(format!("{name}:SELECT"));
                }
                for name in [
                    "source_observations",
                    "rfc_identities",
                    "generation_documents",
                    "sections",
                    "notice_ranges",
                    "relation_evidence",
                    "rfc_relations",
                    "edge_evidence",
                    "relation_coverage",
                    "control_events",
                    "document_lexemes",
                    "generation_ingestion",
                    "generation_audit",
                    "generation_source_evidence",
                    "source_rights",
                ] {
                    grants.push(format!("{name}:INSERT"));
                }
                for (name, privilege, columns) in [
                    ("blobs", "INSERT", "digest byte_length"),
                    (
                        "document_versions",
                        "INSERT",
                        "identity rfc_id txt_digest byte_length parser_version index_version encoding indexing_state notice_state notice_policy index_identity section_state line_starts",
                    ),
                    ("document_versions", "UPDATE", "sealed"),
                    ("source_rights", "UPDATE", "identity evidence"),
                    (
                        "text_chunks",
                        "INSERT",
                        "document_version blob_length start_byte end_byte search_text",
                    ),
                    ("generations", "INSERT", "parser_version index_version"),
                    (
                        "generations",
                        "UPDATE",
                        "state manifest_format manifest_bytes manifest_digest",
                    ),
                    (
                        "sync_jobs",
                        "INSERT",
                        "generation_id state trigger_id outcome diagnostic started_at finished_at",
                    ),
                    (
                        "sync_jobs",
                        "UPDATE",
                        "generation_id state trigger_id outcome diagnostic started_at finished_at expected_publication_sequence retries next_attempt_at",
                    ),
                    ("control_events", "UPDATE", "status job_id"),
                    (
                        "notification_outbox",
                        "UPDATE",
                        "delivery_state attempts next_attempt_at delivered_at last_error",
                    ),
                ] {
                    grants.extend(
                        columns
                            .split_ascii_whitespace()
                            .map(|column| format!("{name}.{column}:{privilege}")),
                    );
                }
                grants.extend(
                    [
                        "generations_id_seq:USAGE",
                        "sync_jobs_id_seq:USAGE",
                        "pg_try_advisory_xact_lock(bigint):EXECUTE",
                        "pg_try_advisory_lock(bigint):EXECUTE",
                        "generation_blobs(bigint):EXECUTE",
                        "promote_generation(bigint,bigint,boolean):EXECUTE",
                        "retire_generation(bigint,integer,integer,boolean):EXECUTE",
                        "mark_unreachable_blobs():EXECUTE",
                        "prune_ingestion_checkpoints(text,bytea):EXECUTE",
                        "remove_ingestion_checkpoints(text,bytea,integer,text):EXECUTE",
                        "store_ingestion_checkpoint(text,bytea,integer,text,bytea):EXECUTE",
                        "store_source_checkpoint(text,bytea,integer,text,bytea,text,bytea):EXECUTE",
                        "queue_orphan_blobs(bytea[]):EXECUTE",
                        "finish_blob_deletion(bytea):EXECUTE",
                        "deny_source_rights(integer,integer,text,text,bigint):EXECUTE",
                        "restrict_policy(integer,text,text,text,bigint):EXECUTE",
                    ]
                    .map(str::to_owned),
                );
            }
        }
        if schema >= 14 {
            let additional: &[&str] = match self {
                Self::ServePrivate => unreachable!("Private Serve requires projected storage"),
                Self::Serve => &[
                    "byte_index_control:SELECT",
                    "byte_index_state:SELECT",
                    "byte_index_postings:SELECT",
                ],
                Self::Sync => &[
                    "byte_index_next():EXECUTE",
                    "byte_index_begin(bytea,bigint,integer):EXECUTE",
                    "byte_index_append(bigint,integer[]):EXECUTE",
                    "byte_index_seal(bigint,integer[]):EXECUTE",
                    "byte_index_defer(bytea,bigint,boolean):EXECUTE",
                    "byte_index_prune():EXECUTE",
                ],
            };
            grants.extend(additional.iter().map(|grant| (*grant).to_owned()));
        }
        if schema >= 15 && self == Self::Sync {
            for relation in [
                "draft_series",
                "draft_revisions",
                "draft_observations",
                "draft_artifact_versions",
                "draft_source_proofs",
                "draft_rights_receipts",
                "draft_corrections",
                "draft_generation_series",
                "draft_generation_revisions",
                "draft_generation_artifacts",
                "draft_relationships",
                "draft_coverage",
                "draft_checkpoints",
            ] {
                grants.extend([format!("{relation}:SELECT"), format!("{relation}:INSERT")]);
            }
            grants.extend(
                [
                    "draft_archive_aliases:SELECT",
                    "draft_generations:SELECT",
                    "draft_active_generation:SELECT",
                    "draft_jobs:SELECT",
                    "draft_outbox:SELECT",
                    "draft_manifest_payload(bigint):EXECUTE",
                    "draft_begin(bigint):EXECUTE",
                    "draft_seal(bigint,bytea,bytea):EXECUTE",
                    "draft_promote(bigint,bigint,boolean,bytea,bytea):EXECUTE",
                    "draft_read_lock(bigint):EXECUTE",
                    "draft_retire(bigint,integer,integer,boolean):EXECUTE",
                    "draft_abandon_building():EXECUTE",
                    "draft_fail(bigint):EXECUTE",
                    "draft_name_valid(text):EXECUTE",
                ]
                .map(str::to_owned),
            );
        }
        if schema >= 16 && self == Self::Sync {
            grants.extend(
                [
                    "draft_acquisition_windows:SELECT,INSERT,UPDATE,DELETE",
                    "draft_acquisition_baselines:SELECT,INSERT,UPDATE",
                    "draft_correction_approvals:SELECT,INSERT",
                    "draft_restrictions:SELECT",
                    "restrict_draft(text,smallint,text,bigint):EXECUTE",
                ]
                .into_iter()
                .flat_map(|entry| {
                    let (name, privileges) =
                        entry.split_once(':').expect("privilege specification");
                    privileges
                        .split(',')
                        .map(move |privilege| format!("{name}:{privilege}"))
                }),
            );
        }
        if schema >= 17 && self == Self::Sync {
            for relation in [
                "draft_policy_approvals",
                "draft_policy_windows",
                "draft_policy_members",
            ] {
                grants.extend([format!("{relation}:SELECT"), format!("{relation}:INSERT")]);
            }
            grants.extend(
                [
                    "draft_policy_restrictions:SELECT",
                    "draft_denied(text,smallint):EXECUTE",
                    "deny_draft_rights(text,smallint,integer,text,text,bigint):EXECUTE",
                    "draft_response_allowed(bigint):EXECUTE",
                    "draft_policy_ranges_valid(jsonb,bigint):EXECUTE",
                ]
                .map(str::to_owned),
            );
        }
        if schema >= 18 {
            let extra: &[&str] = match self {
                Self::ServePrivate => unreachable!("Private Serve requires projected storage"),
                Self::Serve => &[
                    "draft_public_generations:SELECT",
                    "draft_public_revisions:SELECT",
                    "draft_public_artifacts:SELECT",
                    "draft_read_lock(bigint):EXECUTE",
                    "draft_denied(text,smallint):EXECUTE",
                ],
                Self::Sync => &[
                    "draft_metadata_approvals:SELECT",
                    "draft_metadata_approvals:INSERT",
                    "draft_metadata_members:SELECT",
                    "draft_metadata_members:INSERT",
                ],
            };
            grants.extend(extra.iter().map(|entry| (*entry).to_owned()));
        }
        if schema >= 19 {
            let extra: &[&str] = match self {
                Self::ServePrivate => unreachable!("Private Serve requires projected storage"),
                Self::Serve => &["observe_draft_publication(bigint,bigint,bytea,text):EXECUTE"],
                Self::Sync => &[
                    "draft_outbox.attempts:UPDATE",
                    "draft_outbox.next_attempt_at:UPDATE",
                    "draft_outbox.delivered_at:UPDATE",
                    "draft_outbox.outcome:UPDATE",
                ],
            };
            grants.extend(extra.iter().map(|entry| (*entry).to_owned()));
        }
        if schema >= 21 && matches!(self, Self::Sync) {
            grants.extend(
                ["restriction_domains:SELECT", "private_safety_state:SELECT"].map(str::to_owned),
            );
        }
        if schema >= 22 && self == Self::Sync {
            grants.extend([
                "private_publication_lanes:SELECT",
                "private_rfc_approvals:INSERT",
                "private_rfc_approvals:SELECT",
                "private_rfc_members:SELECT",
                "generations.serving_mode:INSERT",
                "private_rfc_outbox:SELECT",
                "promote_private_rfc(bigint,bigint,boolean,bytea):EXECUTE",
                "retire_private_rfc(bigint,integer,integer,boolean):EXECUTE",
                "original_restriction_evidence:SELECT",
                "effective_restriction_domains:SELECT",
                "restriction_clarifications:SELECT",
                "clarify_restriction(bigint,bytea,text,text,text,bigint,bigint):EXECUTE",
                "record_restriction_clarification(bigint,bytea,text,text,text,bigint,bigint,timestamp with time zone):EXECUTE",
            ].map(str::to_owned));
        }
        if schema >= 20 && matches!(self, Self::Sync) {
            grants.extend(
                [
                    "draft_archive_control:SELECT",
                    "draft_archive_control:UPDATE",
                    "draft_archive_runs:SELECT",
                    "draft_archive_runs:INSERT",
                    "draft_archive_runs:UPDATE",
                    "draft_archive_work:SELECT",
                    "draft_archive_work:INSERT",
                    "draft_archive_work:UPDATE",
                    "draft_archive_reviews:SELECT",
                    "draft_archive_reviews:INSERT",
                    "draft_archive_batches:SELECT",
                    "draft_archive_batches:INSERT",
                    "draft_archive_batch_digest(bigint,text[],bytea):EXECUTE",
                    "draft_archive_seal(bigint,bytea,bytea):EXECUTE",
                    "draft_archive_batch_originals(bigint,text[]):EXECUTE",
                    "draft_archive_summary(bigint):EXECUTE",
                    "draft_archive_reset_item(bigint,text,boolean):EXECUTE",
                    "draft_archive_status():EXECUTE",
                ]
                .map(str::to_owned),
            );
        }
        if schema >= 23 {
            grants.extend(
                [
                    "sync_jobs.serving_mode:INSERT",
                    "draft_begin_private(bigint):EXECUTE",
                    "draft_promote_private(bigint,bigint,boolean,bytea):EXECUTE",
                    "lock_private_policy_read():EXECUTE",
                    "private_draft_denied(text,smallint):EXECUTE",
                    "record_private_draft_approval(bigint,text,smallint,text,jsonb,jsonb):EXECUTE",
                    "private_draft_approvals:SELECT",
                    "private_draft_archive_control:SELECT",
                    "private_draft_archive_control:UPDATE",
                    "private_draft_archive_reviews:SELECT",
                    "private_draft_archive_reviews:INSERT",
                    "private_draft_outbox:SELECT",
                ]
                .map(str::to_owned),
            );
            for table in ["private_rfc_outbox", "private_draft_outbox"] {
                for column in ["attempts", "next_attempt_at", "delivered_at", "outcome"] {
                    grants.push(format!("{table}.{column}:UPDATE"));
                }
            }
        }
        grants
    }
}

/// Opens and verifies a dedicated PostgreSQL session. Writer construction lives in sync.
pub async fn connect(role: RuntimeRole) -> Result<Client> {
    Ok(open_session(role).await?.0)
}

async fn open_session(role: RuntimeRole) -> Result<(Client, tokio::task::JoinHandle<()>, bool)> {
    let deadline = Instant::now() + Duration::from_secs(10);
    timeout_at(deadline, connect_and_verify(role, deadline)).await?
}

async fn connect_and_verify(
    role: RuntimeRole,
    deadline: Instant,
) -> Result<(Client, tokio::task::JoinHandle<()>, bool)> {
    let (client, connection) = connect_transport(role, DatabaseFiles::read()?).await?;
    struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            if let Some(driver) = &self.0 {
                driver.abort();
            }
        }
    }
    let mut driver = AbortOnDrop(Some(tokio::spawn(async move {
        let _ = connection.await;
    })));
    let projected = match verify(&client, role).await {
        Ok(projected) => projected,
        Err(error) => {
            drop(client);
            let connection = driver.0.as_mut().expect("driver is present");
            if timeout_at(deadline, connection).await.is_ok() {
                driver.0.take();
            }
            return Err(error);
        }
    };
    Ok((
        client,
        driver.0.take().expect("driver is present"),
        projected,
    ))
}

/// Check storage as the runtime role without opening the mirror or starting services.
pub async fn check_storage_schema(role: RuntimeRole) -> Result<()> {
    let (client, mut driver, _) = open_session(role).await.map_err(|error| {
        format!(
            "{} database preflight failed: {error}. Verify the image and database, then follow the initialization or upgrade procedure in docs/deployment.md.",
            role.name()
        )
    })?;
    drop(client);
    match timeout(Duration::from_secs(1), &mut driver).await {
        Ok(result) => result?,
        Err(_) => {
            driver.abort();
            return Err("database preflight connection did not close".into());
        }
    }
    println!("{} storage schema verified", role.name());
    Ok(())
}

struct DatabaseFiles {
    password: Vec<u8>,
    ca: Vec<u8>,
}

impl DatabaseFiles {
    fn read() -> Result<Self> {
        let password = PathBuf::from(
            env::var_os("RFC_DB_PASSWORD_FILE").ok_or("RFC_DB_PASSWORD_FILE is required")?,
        );
        let ca = PathBuf::from(env::var_os("RFC_DB_CA_FILE").ok_or("RFC_DB_CA_FILE is required")?);
        Ok(Self {
            password: read_database_file(password, 4098)?,
            ca: read_database_file(ca, 1024 * 1024)?,
        })
    }
}

fn read_database_file(path: PathBuf, limit: u64) -> Result<Vec<u8>> {
    use rustix::fs::{Mode, OFlags, open};
    let file = File::from(open(
        path,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    )?);
    if !file.metadata()?.is_file() {
        return Err("database credential path is not a regular file".into());
    }
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err("database credential file exceeds its limit".into());
    }
    Ok(bytes)
}

async fn connect_transport(
    role: RuntimeRole,
    files: DatabaseFiles,
) -> Result<(
    Client,
    Connection<Socket, <MakeRustlsConnect as tokio_postgres::tls::MakeTlsConnect<Socket>>::Stream>,
)> {
    let host = env::var("RFC_DB_HOST")?;
    let port = env::var("RFC_DB_PORT")
        .ok()
        .map(|port| port.parse())
        .transpose()?
        .unwrap_or(5432);
    let user = env::var("RFC_DB_USER").unwrap_or_else(|_| role.name().to_owned());
    let DatabaseFiles { password, ca } = files;
    let password = match password.strip_suffix(b"\n") {
        Some(line) => line.strip_suffix(b"\r").unwrap_or(line),
        None => password.as_slice(),
    };
    if password.is_empty() || password.len() > 4096 {
        return Err("invalid database password file length".into());
    }
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(&ca) {
        roots.add(cert?)?;
    }
    if roots.is_empty() {
        return Err("database CA file contains no certificates".into());
    }
    #[allow(
        deprecated,
        reason = "Preserve the repository Ring-only TLS policy; PQ migration is separate"
    )]
    let tls = rustls::ClientConfig::builder_with_provider(
        rustls::crypto::ring::default_provider().into(),
    )
    .with_safe_default_protocol_versions()?
    .with_root_certificates(roots)
    .with_no_client_auth();
    let mut options = String::from(
        "-csearch_path=pg_catalog,rfc -cstatement_timeout=5000 -clock_timeout=3000 -cidle_in_transaction_session_timeout=10000",
    );
    if role != RuntimeRole::Sync {
        // PostgreSQL must check the socket even while a read is blocked on a lock.
        options.push_str(" -cclient_connection_check_interval=100ms");
    }
    Ok(tokio_postgres::Config::new()
        .host(&host)
        .port(port)
        .user(&user)
        .password(password)
        .dbname("rfc")
        .ssl_mode(SslMode::Require)
        .connect_timeout(Duration::from_secs(5))
        .options(&options)
        .connect(MakeRustlsConnect::new(tls))
        .await?)
}

async fn verify(client: &impl GenericClient, role: RuntimeRole) -> Result<bool> {
    let valid: bool = client.query_one(
        "SELECT current_user::text = $1 AND session_user::text = $1 AND current_database() = 'rfc'
          AND current_setting('server_version_num')::integer / 10000 = 19
          AND current_setting('default_transaction_read_only')::boolean = $2
          AND NOT (r.rolsuper OR r.rolinherit OR r.rolcreaterole OR r.rolcreatedb
                   OR r.rolreplication OR r.rolbypassrls) AND r.rolcanlogin
          AND NOT EXISTS (SELECT FROM pg_auth_members WHERE member = r.oid)
          AND NOT has_database_privilege(current_database(), 'CREATE,TEMPORARY')
          AND has_database_privilege(current_database(), 'CONNECT')
          AND NOT has_database_privilege(current_database(), 'CONNECT WITH GRANT OPTION')
          AND has_schema_privilege('rfc', 'USAGE')
          AND NOT has_schema_privilege('rfc', 'USAGE WITH GRANT OPTION')
          AND NOT EXISTS (SELECT FROM pg_namespace WHERE has_schema_privilege(oid, 'CREATE'))
          AND NOT EXISTS (
              SELECT FROM pg_namespace
                WHERE nspname !~ '^pg_' AND nspname NOT IN ('rfc', 'information_schema', $3)
                AND has_schema_privilege(oid, 'USAGE')
          )
          AND coalesce((SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()), false)
         FROM pg_roles r WHERE r.rolname = current_user",
        &[&role.name(), &(role != RuntimeRole::Sync), &role.read_schema()],
    ).await?.get(0);
    if !valid {
        return Err(
            "database identity, role attributes, TLS, or database/schema privileges are incorrect"
                .into(),
        );
    }
    let versions: Vec<i32> = client
        .query(
            "SELECT version FROM rfc.schema_migrations ORDER BY version",
            &[],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    let schema = versions.len();
    let minimum = if role == RuntimeRole::ServePrivate {
        22
    } else {
        13
    };
    if !(minimum..=SCHEMA_VERSIONS.len()).contains(&schema) || versions != SCHEMA_VERSIONS[..schema]
    {
        return Err(format!(
            "unsupported storage schema version for {}: expected {:?}, observed {:?}",
            role.name(),
            SCHEMA_VERSIONS,
            versions
        )
        .into());
    }
    if role != RuntimeRole::Sync
        && !client
            .query_one(
                "SELECT setting::integer BETWEEN 0 AND 32768
                 FROM pg_catalog.pg_settings WHERE name='temp_file_limit'",
                &[],
            )
            .await?
            .try_get::<_, bool>(0)?
    {
        return Err("Serve requires a PostgreSQL temporary file limit of at most 32 MiB".into());
    }
    let mut differences = client
        .query(PRIVILEGE_CHECK, &[&role.privileges(schema)])
        .await?;
    // The live DDL may have committed between the history and ACL queries.
    if schema == 13 && !differences.is_empty() {
        let migrated: bool = client
            .query_one(
                "SELECT EXISTS (SELECT FROM rfc.schema_migrations WHERE version=14)",
                &[],
            )
            .await?
            .try_get(0)?;
        if migrated {
            differences = client
                .query(PRIVILEGE_CHECK, &[&role.privileges(14)])
                .await?;
        }
    }
    if !differences.is_empty() {
        let differences: Vec<&str> = differences.iter().map(|row| row.get(0)).collect();
        return Err(format!(
            "unexpected effective privileges: {}",
            differences.join(", ")
        )
        .into());
    }
    let projected = schema >= 22 && role != RuntimeRole::Sync;
    if projected {
        let projection = role.read_schema();
        let has_access: bool = client.query_one(
            "SELECT has_schema_privilege($1, 'USAGE') AND NOT has_schema_privilege($1, 'USAGE WITH GRANT OPTION')",
            &[&projection],
        ).await?.try_get(0)?;
        if !has_access {
            return Err("Serve projection schema privileges are incorrect".into());
        }
        client
            .batch_execute(&format!("SET search_path = pg_catalog, {projection}, rfc"))
            .await?;
    }
    Ok(projected)
}

const PRIVILEGE_CHECK: &str = "
WITH relations AS (
    SELECT c.oid, CASE WHEN n.nspname='rfc' THEN c.relname::text
                      ELSE n.nspname || '.' || c.relname END AS relname, c.relkind
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
      AND c.relkind IN ('r','p','v','m','f','S')
), actual AS (
    SELECT relname || ':' || privilege FROM relations
    CROSS JOIN unnest(ARRAY['SELECT','INSERT','UPDATE','DELETE','TRUNCATE','REFERENCES','TRIGGER','MAINTAIN']) privilege
    WHERE relkind <> 'S' AND has_table_privilege(oid, privilege)
    UNION ALL
    SELECT relname || '.' || attname || ':' || privilege FROM relations
    JOIN pg_attribute a ON attrelid = oid AND attnum > 0 AND NOT attisdropped
    CROSS JOIN unnest(ARRAY['SELECT','INSERT','UPDATE','REFERENCES']) privilege
    WHERE relkind <> 'S' AND has_column_privilege(oid, attnum, privilege)
      AND NOT has_table_privilege(oid, privilege)
    UNION ALL
    SELECT relname || ':' || privilege FROM relations
    CROSS JOIN unnest(ARRAY['SELECT','UPDATE','USAGE']) privilege
    WHERE relkind = 'S' AND has_sequence_privilege(oid, privilege)
    UNION ALL
    -- regprocedure omits a visible schema. A reused Serve session already
    -- has its projection on search_path, unlike a fresh connection.
    SELECT CASE WHEN n.nspname IN ('rfc_public_read','rfc_private_read')
                THEN format('%I.%I(%s)', n.nspname, p.proname, oidvectortypes(p.proargtypes))
                ELSE p.oid::regprocedure::text END || ':EXECUTE'
    FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
    WHERE has_function_privilege(p.oid, 'EXECUTE') AND (
        (n.nspname !~ '^pg_' AND n.nspname <> 'information_schema') OR (n.nspname = 'pg_catalog' AND
            (p.proname LIKE 'pg%advisory%lock%' OR p.proname IN
             ('pg_notify','lo_create','lo_creat','lo_from_bytea','lo_import','lo_export','lo_open','lo_put',
              'lowrite','lo_truncate','lo_truncate64','lo_unlink','pg_read_file','pg_read_binary_file',
              'pg_ls_dir','pg_stat_file','pg_reload_conf','pg_rotate_logfile'))))
), disallowed_grant_options AS (
    SELECT relname || ':GRANT OPTION' FROM relations WHERE
        CASE WHEN relkind = 'S' THEN has_sequence_privilege(oid, 'SELECT WITH GRANT OPTION,UPDATE WITH GRANT OPTION,USAGE WITH GRANT OPTION')
        ELSE has_table_privilege(oid, 'SELECT WITH GRANT OPTION,INSERT WITH GRANT OPTION,UPDATE WITH GRANT OPTION,DELETE WITH GRANT OPTION,
                                       TRUNCATE WITH GRANT OPTION,TRIGGER WITH GRANT OPTION,MAINTAIN WITH GRANT OPTION')
          OR has_any_column_privilege(oid, 'SELECT WITH GRANT OPTION,INSERT WITH GRANT OPTION,UPDATE WITH GRANT OPTION,REFERENCES WITH GRANT OPTION')
        END
    UNION ALL
    SELECT p.oid::regprocedure::text || ':GRANT OPTION' FROM pg_proc p
    WHERE has_function_privilege(p.oid, 'EXECUTE WITH GRANT OPTION')
), expected AS (SELECT unnest($1::text[]))
SELECT * FROM ((SELECT * FROM actual EXCEPT SELECT * FROM expected)
               UNION (SELECT * FROM expected EXCEPT SELECT * FROM actual)
               UNION SELECT * FROM disallowed_grant_options) diff
ORDER BY 1";

/// A reader connection that has verified its SELECT-only privilege boundary.
pub struct Reader {
    client: Client,
    driver: tokio::task::JoinHandle<()>,
    projected: bool,
    mode: ServingMode,
}

impl Drop for Reader {
    fn drop(&mut self) {
        // PostgreSQL's connection checks observe closure even during a blocked read.
        self.driver.abort();
    }
}

#[derive(Clone, Copy)]
pub enum GenerationSelection {
    Active,
    Pinned(GenerationId),
}

#[derive(Debug)]
pub struct GenerationUnavailable;

impl std::fmt::Display for GenerationUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("generation_unavailable")
    }
}

impl std::error::Error for GenerationUnavailable {}

tokio::task_local! {
    pub(crate) static OBSERVED_RIGHTS: std::cell::Cell<Option<i64>>;
}

/// Capture the rights epoch of the generation read by a buffered MCP call.
pub async fn observe_rights<T>(
    operation: impl std::future::Future<Output = T>,
) -> (T, Option<i64>) {
    OBSERVED_RIGHTS
        .scope(std::cell::Cell::new(None), async {
            let result = operation.await;
            (result, OBSERVED_RIGHTS.with(std::cell::Cell::get))
        })
        .await
}

/// Keeps both the database snapshot selection and the mirror fence alive.
pub struct GenerationReadGuard<'a> {
    tx: Transaction<'a>,
    mirror: &'a BlobReader,
    _fence: File,
    generation: GenerationId,
    sequence: i64,
    rights_epoch: i64,
    mode: ServingMode,
}

/// An original file selected through generation membership. The mirror fence
/// remains held if a bounded blocking read outlives its requesting task.
pub struct GuardedOriginal {
    file: File,
    digest: BlobDigest,
    _fence: File,
}

impl GuardedOriginal {
    pub fn read_verified(self, expected_length: usize) -> io::Result<Vec<u8>> {
        let length = u64::try_from(expected_length).map_err(io::Error::other)?;
        if self.file.metadata()?.len() != length {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Original length differs",
            ));
        }
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(expected_length)
            .map_err(io::Error::other)?;
        let read_limit = length.checked_add(1).ok_or(io::ErrorKind::InvalidInput)?;
        self.file.take(read_limit).read_to_end(&mut bytes)?;
        if bytes.len() != expected_length || BlobDigest::hash(&bytes) != self.digest {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Original content differs",
            ));
        }
        Ok(bytes)
    }
}

impl GenerationReadGuard<'_> {
    pub fn generation(&self) -> GenerationId {
        self.generation
    }

    pub fn publication_sequence(&self) -> i64 {
        self.sequence
    }

    pub fn rights_epoch(&self) -> i64 {
        self.rights_epoch
    }

    pub fn mode(&self) -> ServingMode {
        self.mode
    }

    /// Bind generation-scoped metadata queries to `generation()`.
    pub fn transaction(&self) -> &Transaction<'_> {
        &self.tx
    }

    async fn document_digest(&self, rfc: RfcNumber) -> Result<BlobDigest> {
        let generation = i64::try_from(self.generation.get())?;
        let number = i32::try_from(rfc.get())?;
        let row = self
            .tx
            .query_opt(
                "SELECT d.txt_digest::bytea FROM generation_documents m
             JOIN document_versions d ON d.identity = m.document_version
             WHERE m.generation_id = $1 AND m.rfc_id = $2::integer",
                &[&generation, &number],
            )
            .await?
            .ok_or("RFC is absent from the guarded generation")?;
        Ok(BlobDigest::from_bytes(
            row.try_get::<_, &[u8]>(0)?.try_into()?,
        ))
    }

    pub async fn read_document(
        &self,
        rfc: RfcNumber,
        range: ByteRange,
        limit: usize,
    ) -> Result<Vec<u8>> {
        let digest = self.document_digest(rfc).await?;
        Ok(self.mirror.read_range(digest, range, limit)?)
    }

    pub async fn open_original(&self, rfc: RfcNumber) -> Result<GuardedOriginal> {
        let digest = self.document_digest(rfc).await?;
        Ok(self.open_selected_original(digest)?)
    }

    /// Uses a digest already selected through authorized generation membership
    /// in this guard's transaction. Never pass a caller-supplied digest.
    pub fn open_selected_original(&self, digest: BlobDigest) -> io::Result<GuardedOriginal> {
        Ok(GuardedOriginal {
            file: self.mirror.open_blob(digest)?,
            digest,
            _fence: self._fence.try_clone()?,
        })
    }

    /// Plan a worker's allowlist through membership and pre-open the original inodes.
    /// The caller keeps the guard through completion and reaping of the worker.
    pub async fn open_worker_files(&self, rfcs: &[RfcNumber], limit: usize) -> Result<Vec<File>> {
        if rfcs.len() > limit {
            return Err("worker file count exceeds limit".into());
        }
        let mut files = Vec::with_capacity(rfcs.len());
        for &rfc in rfcs {
            let digest = self.document_digest(rfc).await?;
            files.push(self.mirror.open_blob(digest)?);
        }
        Ok(files)
    }

    /// Start a trusted launcher. The supervisor retains the filesystem fence
    /// through kill and reap even when the caller is cancelled or times out.
    pub async fn run_worker(
        &self,
        command: &mut tokio::process::Command,
    ) -> Result<std::process::ExitStatus> {
        let fence = self.worker_fence()?;
        let mut child = command.process_group(0).kill_on_drop(true).spawn()?;
        let group = child
            .id()
            .and_then(|id| i32::try_from(id).ok())
            .and_then(rustix::process::Pid::from_raw)
            .ok_or("worker has no process group ID")?;
        let (caller, cancelled) = tokio::sync::oneshot::channel::<()>();
        let worker = tokio::spawn(async move {
            let _fence = fence;
            tokio::select! {
                status = child.wait() => status,
                _ = cancelled => {
                    let _ = rustix::process::kill_process_group(group, rustix::process::Signal::KILL);
                    child.wait().await
                }
            }
        });
        let status = worker.await??;
        drop(caller);
        Ok(status)
    }

    /// Keep the guarded original alive if the database session dies before a
    /// supervised child has been killed and reaped.
    pub fn worker_fence(&self) -> std::io::Result<File> {
        self._fence.try_clone()
    }
}

impl Reader {
    pub async fn connect() -> Result<Self> {
        Self::connect_mode(ServingMode::Public).await
    }

    pub async fn connect_mode(mode: ServingMode) -> Result<Self> {
        let (client, driver, projected) = open_session(RuntimeRole::for_mode(mode)).await?;
        Ok(Self {
            client,
            driver,
            projected,
            mode,
        })
    }

    /// Returns the current pointer and its independent monotonic sequence.
    pub async fn active(&self) -> Result<(Option<GenerationId>, i64)> {
        active(&self.client).await
    }

    /// Run one bounded operation on a dedicated, disposable read session.
    pub async fn with_generation<T>(
        mut self,
        selection: GenerationSelection,
        operation: impl for<'a, 'b> AsyncFnOnce(&'a GenerationReadGuard<'b>) -> Result<T>,
    ) -> Result<T> {
        let operation = read_generation(
            &mut self.client,
            self.mode,
            self.projected,
            selection,
            async |guard| operation(guard).await.map(ReadOutcome::Complete),
        );
        tokio::select! {
            result = timeout(READ_DEADLINE, operation) => result??.into_result(),
            _ = &mut self.driver => Err("generation read session closed".into()),
        }
    }

    /// Checks stored manifest bytes and the manifest reconstructed from rows.
    /// Used by the offline restore probe for immutable fixture generations.
    pub async fn verify_manifest(&mut self, generation: GenerationId) -> Result<BlobDigest> {
        let id = i64::try_from(generation.get())?;
        let tx = self
            .client
            .build_transaction()
            .read_only(true)
            .start()
            .await?;
        if !lock_generation(&tx, id, self.projected).await? {
            return Err(GenerationUnavailable.into());
        }
        tx.query_one(
            "SELECT id FROM generations WHERE id = $1 AND state = 'ready'",
            &[&id],
        )
        .await?;
        let digest = verify_stored_manifest(&tx, generation).await?;
        tx.commit().await?;
        Ok(digest)
    }
}

async fn active(db: &impl GenericClient) -> Result<(Option<GenerationId>, i64)> {
    let row = db
        .query_one(
            "SELECT generation_id, publication_sequence FROM active_generation WHERE singleton",
            &[],
        )
        .await?;
    let generation = row
        .try_get::<_, Option<i64>>(0)?
        .map(|id| GenerationId::new(id).ok_or("invalid generation ID"))
        .transpose()?;
    Ok((generation, row.try_get(1)?))
}

async fn read_generation<T>(
    client: &mut Client,
    mode: ServingMode,
    projected: bool,
    selection: GenerationSelection,
    operation: impl for<'a, 'b> AsyncFnOnce(&'a GenerationReadGuard<'b>) -> Result<ReadOutcome<T>>,
) -> Result<ReadOutcome<T>> {
    for attempt in 0..2 {
        let tx = client
            .build_transaction()
            .isolation_level(IsolationLevel::ReadCommitted)
            .read_only(true)
            .start()
            .await?;
        let (id, resolved_sequence) = match selection {
            GenerationSelection::Active => {
                let row = tx.query_one("SELECT generation_id, publication_sequence FROM active_generation WHERE singleton", &[]).await?;
                let Some(id) = row.try_get::<_, Option<i64>>(0)? else {
                    tx.rollback().await?;
                    return Ok(ReadOutcome::Rejected(GenerationUnavailable.into()));
                };
                (id, Some(row.try_get(1)?))
            }
            GenerationSelection::Pinned(generation) => (i64::try_from(generation.get())?, None),
        };
        let generation = GenerationId::new(id).ok_or("invalid generation ID")?;
        crate::fixture_boundary("reader_resolved");
        if !lock_generation(&tx, id, projected).await? {
            tx.rollback().await?;
            if attempt == 1 || matches!(selection, GenerationSelection::Pinned(_)) {
                return Ok(ReadOutcome::Rejected(GenerationUnavailable.into()));
            }
            continue;
        }
        let mirror = loop {
            let result = BlobReader::open_serve(&mirror_root(), mode).and_then(|mirror| {
                let fence = mirror.generation_fence(generation)?;
                Ok((mirror, fence))
            });
            if result
                .as_ref()
                .is_err_and(|error| error.kind() == std::io::ErrorKind::WouldBlock)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            } else {
                break result;
            }
        };
        let mirror = match mirror {
            Ok(mirror) => Some(mirror),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        // This statement starts after taking the locks, including when the
        // generation was retired while the advisory lock was pending.
        let row = tx
            .query_opt(
                "SELECT last_publication_sequence,
                        (SELECT rights_epoch FROM policy_state WHERE singleton)
                 FROM generations WHERE id = $1 AND state IN ('published', 'retained')",
                &[&id],
            )
            .await?;
        if let Some(row) = row {
            let (mirror, fence) =
                mirror.ok_or("readable generation is missing its mirror fence")?;
            let sequence = resolved_sequence.unwrap_or(row.try_get(0)?);
            let rights_epoch = row.try_get(1)?;
            let _ = OBSERVED_RIGHTS.try_with(|observed| observed.set(Some(rights_epoch)));
            let guard = GenerationReadGuard {
                tx,
                mirror: &mirror,
                _fence: fence,
                generation,
                sequence,
                rights_epoch,
                mode,
            };
            return match operation(&guard).await? {
                ReadOutcome::Complete(result) => {
                    guard.tx.commit().await?;
                    Ok(ReadOutcome::Complete(result))
                }
                ReadOutcome::Rejected(error) => {
                    guard.tx.rollback().await?;
                    Ok(ReadOutcome::Rejected(error))
                }
                ReadOutcome::Interrupted(result) => Ok(ReadOutcome::Interrupted(result)),
            };
        }
        tx.rollback().await?;
        if attempt == 1 || matches!(selection, GenerationSelection::Pinned(_)) {
            return Ok(ReadOutcome::Rejected(GenerationUnavailable.into()));
        }
    }
    unreachable!("generation attempts are bounded")
}

async fn lock_generation(db: &impl GenericClient, id: i64, projected: bool) -> Result<bool> {
    if projected {
        Ok(db
            .query_one("SELECT lock_generation($1)", &[&id])
            .await?
            .try_get(0)?)
    } else {
        db.query_one("SELECT pg_catalog.pg_advisory_xact_lock_shared($1)", &[&id])
            .await?;
        Ok(true)
    }
}

pub async fn verify_stored_manifest(
    db: &impl GenericClient,
    generation: GenerationId,
) -> Result<BlobDigest> {
    let id = i64::try_from(generation.get())?;
    let row = db.query_one(
        "SELECT manifest_format, manifest_bytes, manifest_digest::bytea FROM generations WHERE id = $1", &[&id],
    ).await?;
    let manifest = load_manifest(db, generation).await?;
    let (format, actual, digest) = if row.try_get::<_, i32>(0)? == crate::serving::rfc::FORMAT {
        let approvals = crate::serving::rfc::verify(db, generation).await?;
        let (bytes, digest) = crate::serving::rfc::encode(manifest, generation, approvals)?;
        (crate::serving::rfc::FORMAT, bytes, digest)
    } else {
        let format = manifest.version();
        let (bytes, digest) = manifest.encode();
        (format, bytes, digest)
    };
    if row.try_get::<_, i32>(0)? != format
        || row.try_get::<_, Vec<u8>>(1)? != actual
        || row.try_get::<_, &[u8]>(2)? != digest.as_bytes()
    {
        return Err("stored generation manifest differs from its inputs".into());
    }
    Ok(digest)
}

/// Loads a manifest for a generation whose state is protected by the caller.
pub async fn load_manifest(db: &impl GenericClient, generation: GenerationId) -> Result<Manifest> {
    let id = i64::try_from(generation.get())?;
    let versions = db
        .query_one(
            "SELECT parser_version, index_version FROM generations WHERE id = $1",
            &[&id],
        )
        .await?;
    let mut members = Vec::new();
    for row in db.query(
        "SELECT gd.rfc_id::integer, encode(d.txt_digest, 'hex'), encode(gd.document_version, 'hex'),
                encode(gd.metadata_identity, 'hex')
         FROM generation_documents gd JOIN document_versions d ON d.identity = gd.document_version
         WHERE gd.generation_id = $1", &[&id],
    ).await? {
        members.push(Member(row.try_get(0)?, row.try_get(1)?, row.try_get(2)?, row.try_get(3)?));
    }
    let mut edges = Vec::new();
    for row in db
        .query(
            "SELECT r.source_rfc::integer, r.kind, r.target_rfc::integer,
                array_agg(encode(e.evidence, 'hex')) FILTER (WHERE e.evidence IS NOT NULL)
         FROM rfc_relations r LEFT JOIN edge_evidence e
         USING (generation_id, source_rfc, kind, target_rfc)
         WHERE r.generation_id = $1 GROUP BY r.source_rfc, r.kind, r.target_rfc",
            &[&id],
        )
        .await?
    {
        let evidence = row
            .try_get::<_, Option<Vec<String>>>(3)?
            .ok_or("forward edge has no evidence")?;
        edges.push(Edge(
            row.try_get(0)?,
            row.try_get(1)?,
            row.try_get(2)?,
            evidence,
        ));
    }
    let mut coverage = Vec::new();
    for row in db.query(
        "SELECT scope, rfc_id::integer, family, state::text FROM relation_coverage WHERE generation_id = $1", &[&id],
    ).await? {
        coverage.push(Coverage(row.try_get(0)?, row.try_get(1)?, row.try_get(2)?, row.try_get(3)?));
    }
    let ingestion = db.query_opt(
        "SELECT scope, encode(catalog_before, 'hex'), encode(catalog_after, 'hex'), policy_registry, catalog_only::text
         FROM generation_ingestion WHERE generation_id = $1", &[&id],
    ).await?.map(|row| -> Result<Ingestion> {
        Ok(Ingestion(row.try_get(0)?, row.try_get(1)?, row.try_get(2)?, row.try_get(3)?,
            serde_json::from_str(row.try_get::<_, &str>(4)?)?))
    }).transpose()?;
    let audit = if let Some(header) = db
        .query_opt(
            "SELECT jsonb_build_array(encode(selection, 'hex'), encode(inventory, 'hex'), policy,
            expected_rfc_ids, expected_sequence, started_us, expires_us)::text, fixture
         FROM generation_audit WHERE generation_id = $1",
            &[&id],
        )
        .await?
    {
        let mut proofs = Vec::new();
        for row in db.query(
            "SELECT jsonb_build_array(rfc_id, encode(txt_observation, 'hex'), encode(document_version, 'hex'),
                encode(txt_digest, 'hex'), byte_length, method, encode(receipt, 'hex'), rsync_url,
                started_us, observed_us, checksum_choice, algorithm, encode(rsync_observation, 'hex'),
                rfcxml_outcome, encode(rfcxml_observation, 'hex'), rfcxml_audit)::text
             FROM generation_source_evidence WHERE generation_id = $1 ORDER BY rfc_id", &[&id],
        ).await? {
            proofs.push(serde_json::from_str(row.try_get::<_, &str>(0)?)?);
        }
        let mut header_fields: Vec<serde_json::Value> =
            serde_json::from_str(header.try_get::<_, &str>(0)?)?;
        if ingestion
            .as_ref()
            .is_some_and(|ingestion| ingestion.3.is_none())
        {
            header_fields.push(serde_json::json!(header.try_get::<_, bool>(1)?));
        }
        Some(Audit(serde_json::Value::Array(header_fields), proofs))
    } else {
        None
    };
    let policy = db
        .query_opt(
            "SELECT encode(registry_digest, 'hex'), classifier, fixture
         FROM generation_policy WHERE generation_id = $1",
            &[&id],
        )
        .await?
        .map(|row| -> Result<_> { Ok((row.try_get(0)?, row.try_get(1)?, row.try_get(2)?)) })
        .transpose()?;
    if let Some((registry, classifier, _)) = &policy {
        for row in db
            .query(
                "SELECT m.rfc_id::integer, d.txt_digest::bytea, d.notice_policy,
                    d.policy_receipt::bytea, p.receipt::text
             FROM generation_documents m JOIN document_versions d ON d.identity = m.document_version
             LEFT JOIN policy_receipts p ON p.identity = d.policy_receipt
             WHERE m.generation_id = $1",
                &[&id],
            )
            .await?
        {
            let receipt: crate::policy::Receipt = serde_json::from_str(row.try_get::<_, &str>(4)?)?;
            let original = BlobDigest::from_bytes(row.try_get::<_, &[u8]>(1)?.try_into()?);
            if receipt.rfc != u32::try_from(row.try_get::<_, i32>(0)?)?
                || receipt.source_digest != original.to_string()
                || receipt.decision.name() != row.try_get::<_, &str>(2)?
                || receipt.registry_digest != *registry
                || receipt.classifier != *classifier
                || receipt.digest()?.as_bytes().as_slice() != row.try_get::<_, &[u8]>(3)?
                || (receipt.decision == crate::policy::Policy::ExcerptAllowed
                    && !receipt.eligible_for_excerpt())
            {
                return Err("generation contains invalid policy decision evidence".into());
            }
        }
    }
    Ok(Manifest {
        parser_version: versions.try_get(0)?,
        index_version: versions.try_get(1)?,
        members,
        edges,
        coverage,
        ingestion,
        audit,
        policy,
    })
}

/// The mirror mount path in the local Compose runtime.
pub fn mirror_root() -> PathBuf {
    env::var_os("RFC_MIRROR_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| "/mirror".into())
}
