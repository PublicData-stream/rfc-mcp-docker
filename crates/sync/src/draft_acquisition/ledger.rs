//! Ordered export and replay of both corpora's monotonic restriction ledgers.

use crate::{Writer, policy_cli::fence};
use rfc_core::{BlobDigest, DraftRevisionId, RfcNumber};
use rfc_storage::postgres::Result;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Component, Path, PathBuf},
};
use tokio_postgres::{GenericClient, Transaction};

const EXPORT_LIMIT: u64 = 4 * 1024 * 1024;
const JOURNAL_DIR: &str = "RFC_POLICY_JOURNAL_DIR";
const HEAD: &str = "head.json";
const PENDING: &str = "pending.json";

#[derive(Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Ledger {
    epoch: i64,
    records: Vec<Record>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    serving_policy: Option<ServingPolicy>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct ServingPolicy {
    version: u8,
    safety_epoch: i64,
    clarifications: Vec<Clarification>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Clarification {
    sequence: i64,
    restriction_epoch: i64,
    at_rights_epoch: i64,
    evidence: String,
    domain: String,
    operator: String,
    reviewer: String,
    review_ref: String,
    recorded_at: String,
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Record {
    epoch: i64,
    target: Target,
    reason: String,
    reference: String,
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
#[serde(tag = "corpus", deny_unknown_fields)]
enum Target {
    Rfc {
        number: i32,
        denied: i32,
    },
    Draft {
        revision: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        denied: Option<i32>,
    },
}

async fn read(db: &impl GenericClient) -> Result<Ledger> {
    let epoch = db
        .query_one(
            "SELECT rights_epoch FROM rfc.policy_state WHERE singleton",
            &[],
        )
        .await?
        .get::<_, i64>(0);
    let has_policy = db
        .query_one(
            "SELECT to_regclass('rfc.draft_policy_restrictions') IS NOT NULL",
            &[],
        )
        .await?
        .try_get::<_, bool>(0)?;
    let policy_rows = if has_policy {
        " UNION ALL SELECT epoch,NULL,denied,name || '-' || lpad(revision::text,2,'0'),reason,review_ref FROM rfc.draft_policy_restrictions"
    } else {
        ""
    };
    let rows = db.query(&format!(
        "SELECT epoch,rfc_id::integer,denied,NULL::text AS draft,reason,review_ref FROM rfc.policy_restrictions
         UNION ALL SELECT epoch,NULL,NULL,name || '-' || lpad(revision::text,2,'0'),reason,review_ref
         FROM rfc.draft_restrictions{policy_rows} ORDER BY epoch LIMIT 8193"), &[],
    ).await?;
    let mut records = Vec::with_capacity(rows.len());
    for row in rows {
        let target = if let Some(revision) = row.try_get::<_, Option<String>>(3)? {
            Target::Draft {
                revision,
                denied: row.try_get(2)?,
            }
        } else {
            Target::Rfc {
                number: row.try_get(1)?,
                denied: row.try_get(2)?,
            }
        };
        records.push(Record {
            epoch: row.try_get(0)?,
            target,
            reason: row.try_get(4)?,
            reference: row.try_get(5)?,
        });
    }
    let serving_policy = if db
        .query_one(
            "SELECT EXISTS (SELECT FROM rfc.schema_migrations WHERE version=22)",
            &[],
        )
        .await?
        .try_get(0)?
    {
        let safety_epoch = db
            .query_one("SELECT safety_epoch FROM rfc.private_safety_state", &[])
            .await?
            .try_get(0)?;
        let clarifications = db.query(
            "SELECT sequence,restriction_epoch,at_rights_epoch,encode(evidence,'hex'),domain,operator,
                    reviewer,review_ref,to_char(recorded_at AT TIME ZONE 'UTC',
                        'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')
             FROM rfc.restriction_clarifications ORDER BY sequence LIMIT 8193", &[],
        ).await?.into_iter().map(|row| -> Result<Clarification> {
            Ok(Clarification {
                sequence: row.try_get(0)?, restriction_epoch: row.try_get(1)?, at_rights_epoch: row.try_get(2)?,
                evidence: row.try_get(3)?, domain: row.try_get(4)?, operator: row.try_get(5)?,
                reviewer: row.try_get(6)?, review_ref: row.try_get(7)?, recorded_at: row.try_get(8)?,
            })
        }).collect::<Result<_>>()?;
        Some(ServingPolicy {
            version: 1,
            safety_epoch,
            clarifications,
        })
    } else {
        None
    };
    let ledger = Ledger {
        epoch,
        records,
        serving_policy,
    };
    validate(&ledger)?;
    Ok(ledger)
}

fn validate(ledger: &Ledger) -> Result<()> {
    if usize::try_from(ledger.epoch).ok() != Some(ledger.records.len())
        || ledger.records.len() > 8192
        || ledger.records.iter().enumerate().any(|(index, record)| {
            record.epoch != index as i64 + 1
                || record.reference.is_empty()
                || record.reference.len() > 1024
        })
    {
        return Err("restriction ledger is incomplete or out of epoch order".into());
    }
    if let Some(policy) = &ledger.serving_policy {
        if policy.version != 1 || policy.safety_epoch < 0 || policy.clarifications.len() > 8192 {
            return Err("invalid serving policy ledger".into());
        }
        let mut last_epoch = 0;
        for (index, row) in policy.clarifications.iter().enumerate() {
            if row.sequence != index as i64 + 1
                || row.at_rights_epoch < last_epoch
                || row.at_rights_epoch > ledger.epoch
                || !(1..=row.at_rights_epoch).contains(&row.restriction_epoch)
                || BlobDigest::from_hex(&row.evidence).is_none()
                || row.operator != "rfc_sync"
                || !matches!(row.domain.as_str(), "license" | "safety" | "unclassified")
            {
                return Err("invalid restriction clarification ledger record".into());
            }
            last_epoch = row.at_rights_epoch;
        }
    }
    Ok(())
}

fn journal_directory() -> Result<Option<PathBuf>> {
    let Some(path) = std::env::var_os(JOURNAL_DIR).map(PathBuf::from) else {
        return Ok(None);
    };
    if !path.is_absolute()
        || path.components().any(|part| part == Component::ParentDir)
        || path.canonicalize()? != path
        || !path.is_dir()
        || path.metadata()?.mode() & 0o077 != 0
    {
        return Err("restriction journal requires a private, absolute directory".into());
    }
    Ok(Some(path))
}

fn read_journal(directory: &Path, name: &str) -> Result<Option<Ledger>> {
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(directory.join(name))
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let meta = file.metadata()?;
    if !meta.is_file() || meta.mode() & 0o077 != 0 || meta.nlink() != 1 || meta.len() > EXPORT_LIMIT
    {
        return Err("invalid restriction journal file".into());
    }
    let mut bytes = Vec::new();
    file.take(EXPORT_LIMIT + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > EXPORT_LIMIT {
        return Err("restriction journal exceeds its size limit".into());
    }
    let ledger = serde_json::from_slice(&bytes)?;
    validate(&ledger)?;
    Ok(Some(ledger))
}

fn stage_journal(directory: &Path, ledger: &Ledger) -> Result<()> {
    let bytes = serde_json::to_vec(ledger)?;
    if bytes.len() as u64 > EXPORT_LIMIT {
        return Err("restriction journal exceeds its size limit".into());
    }
    // An incomplete write is harmless before the pending name becomes durable.
    let temporary = tempfile::NamedTempFile::new_in(directory)?;
    temporary.as_file().write_all(&bytes)?;
    temporary.as_file().sync_all()?;
    temporary.persist_noclobber(directory.join(PENDING))?;
    File::open(directory)?.sync_all()?;
    Ok(())
}

fn finalize_journal(directory: &Path) -> Result<()> {
    fs::rename(directory.join(PENDING), directory.join(HEAD))?;
    File::open(directory)?.sync_all()?;
    Ok(())
}

/// Check the independent head while holding the database policy fence.
pub(crate) async fn verify_journal(db: &impl GenericClient) -> Result<()> {
    let Some(directory) = journal_directory()? else {
        return Ok(());
    };
    let local = read(db).await?;
    let current =
        read_journal(&directory, HEAD)?.ok_or("the trusted restriction journal is missing")?;
    if let Some(pending) = read_journal(&directory, PENDING)? {
        if pending != local
            || !pending.records.starts_with(&current.records)
            || !clarifications(&pending).starts_with(clarifications(&current))
        {
            return Err("restriction journal has a pending transition; replay the trusted ledger before opening Serve".into());
        }
        finalize_journal(&directory)?;
    } else if current != local {
        return Err("database policy differs from the trusted restriction journal".into());
    }
    Ok(())
}

pub(crate) async fn verify_private_journal(tx: &tokio_postgres::Transaction<'_>) -> Result<()> {
    if journal_directory()?.is_none() {
        return Err("Private acquisition requires RFC_POLICY_JOURNAL_DIR".into());
    }
    tx.query_one(
        "SELECT pg_catalog.pg_advisory_xact_lock_shared(-4::bigint)",
        &[],
    )
    .await?;
    verify_journal(tx).await
}

pub(crate) async fn commit_policy(tx: Transaction<'_>) -> Result<()> {
    let Some(directory) = journal_directory()? else {
        return Ok(tx.commit().await?);
    };
    let ledger = read(&tx).await?;
    let current =
        read_journal(&directory, HEAD)?.ok_or("the trusted restriction journal is missing")?;
    if ledger == current {
        tx.commit().await?;
        return Ok(());
    }
    if !ledger.records.starts_with(&current.records)
        || !clarifications(&ledger).starts_with(clarifications(&current))
    {
        return Err("restriction update does not extend the trusted journal".into());
    }
    stage_journal(&directory, &ledger)?;
    tx.commit().await?;
    // A concurrent policy operation can finalize this transition after acquiring
    // the database fence. Startup also reconciles an uncertain transaction.
    Ok(())
}

pub(crate) async fn initialize_journal() -> Result<()> {
    let directory = journal_directory()?.ok_or("RFC_POLICY_JOURNAL_DIR must be set")?;
    let mut writer = Writer::connect().await?;
    let tx = writer.client.transaction().await?;
    fence(&tx).await?;
    if read_journal(&directory, HEAD)?.is_some() || read_journal(&directory, PENDING)?.is_some() {
        return Err("restriction journal already exists".into());
    }
    let ledger = read(&tx).await?;
    stage_journal(&directory, &ledger)?;
    finalize_journal(&directory)?;
    tx.commit().await?;
    Ok(())
}

pub(super) async fn export() -> Result<()> {
    let mut writer = Writer::connect().await?;
    let tx = writer.client.transaction().await?;
    fence(&tx).await?;
    verify_journal(&tx).await?;
    let data = serde_json::to_string(&read(&tx).await?)?;
    if data.len() as u64 >= EXPORT_LIMIT {
        return Err("restriction ledger exceeds export limit".into());
    }
    tx.commit().await?;
    println!("{data}");
    Ok(())
}

pub(super) async fn replay(expected: i64) -> Result<()> {
    let mut data = Vec::new();
    std::io::stdin()
        .take(EXPORT_LIMIT + 1)
        .read_to_end(&mut data)?;
    if data.len() as u64 > EXPORT_LIMIT {
        return Err("restriction ledger exceeds replay limit".into());
    }
    let requested: Ledger = serde_json::from_slice(&data)?;
    validate(&requested)?;
    if requested.epoch != expected {
        return Err("restriction ledger differs from the expected final epoch".into());
    }

    let mut writer = Writer::connect().await?;
    let tx = writer.client.transaction().await?;
    tx.batch_execute("SET LOCAL synchronous_commit=on; SET LOCAL statement_timeout='5s'")
        .await?;
    fence(&tx).await?;
    if let Some(directory) = journal_directory()? {
        let head =
            read_journal(&directory, HEAD)?.ok_or("the trusted restriction journal is missing")?;
        let trusted = read_journal(&directory, PENDING)?.unwrap_or(head);
        if trusted != requested {
            return Err("supplied ledger does not match the trusted restriction journal".into());
        }
    }
    let local = read(&tx).await?;
    if !requested.records.starts_with(&local.records) {
        return Err("restored restrictions differ from the supplied ledger prefix".into());
    }
    let local_clarifications = clarifications(&local);
    let requested_clarifications = clarifications(&requested);
    if !requested_clarifications.starts_with(local_clarifications)
        || local.serving_policy.is_none() && requested.serving_policy.is_some()
    {
        return Err("restored clarifications differ from the supplied ledger prefix".into());
    }
    let mut suffix = requested.records[local.records.len()..].iter();
    let mut epoch = local.epoch;
    for clarification in &requested_clarifications[local_clarifications.len()..] {
        while epoch < clarification.at_rights_epoch {
            epoch = replay_restriction(&tx, suffix.next().ok_or("missing restriction")?).await?;
        }
        if epoch != clarification.at_rights_epoch {
            return Err("restored ledger is ahead of a missing clarification".into());
        }
        replay_clarification(&tx, clarification).await?;
    }
    for restriction in suffix {
        replay_restriction(&tx, restriction).await?;
    }
    let restored = read(&tx).await?;
    if restored.epoch != requested.epoch
        || restored.records != requested.records
        || (requested.serving_policy.is_some()
            && restored.serving_policy != requested.serving_policy)
    {
        return Err("restored restrictions differ from the supplied ledger".into());
    }
    tx.commit().await?;
    println!("Verified restriction ledger at epoch {expected}");
    Ok(())
}

fn clarifications(ledger: &Ledger) -> &[Clarification] {
    ledger
        .serving_policy
        .as_ref()
        .map_or(&[], |policy| &policy.clarifications)
}

async fn replay_restriction(tx: &Transaction<'_>, record: &Record) -> Result<i64> {
    let epoch = apply(tx, record).await?;
    if epoch != record.epoch {
        return Err("restriction replay did not produce its exact epoch".into());
    }
    Ok(epoch)
}

async fn replay_clarification(tx: &Transaction<'_>, record: &Clarification) -> Result<()> {
    let evidence =
        BlobDigest::from_hex(&record.evidence).ok_or("invalid clarification evidence")?;
    let sequence: i64 = tx.query_one(
        "SELECT rfc.record_restriction_clarification($1,$2,$3,$4,$5,$6,$7,$8::text::timestamptz)",
        &[&record.restriction_epoch,&evidence.as_bytes().as_slice(),&record.domain,
          &record.reviewer,&record.review_ref,&record.at_rights_epoch,&(record.sequence-1),&record.recorded_at],
    ).await?.try_get(0)?;
    if sequence != record.sequence {
        return Err("clarification replay did not produce its exact sequence".into());
    }
    Ok(())
}

async fn apply(tx: &Transaction<'_>, row: &Record) -> Result<i64> {
    let previous = row.epoch - 1;
    let epoch = match &row.target {
        Target::Draft { revision, denied } => {
            let id = DraftRevisionId::new(revision).ok_or("invalid ledger Draft revision")?;
            let name = id.name().as_str();
            let rev = i16::from(id.revision().get());
            if let Some(mask) = denied {
                tx.query_one(
                    "SELECT rfc.deny_draft_rights($1,$2,$3,$4,$5,$6)",
                    &[&name, &rev, mask, &row.reason, &row.reference, &previous],
                )
                .await?
            } else {
                if row.reason != "archive_removed" {
                    return Err("invalid Draft restriction reason".into());
                }
                tx.query_one(
                    "SELECT rfc.restrict_draft($1,$2,$3,$4)",
                    &[&name, &rev, &row.reference, &previous],
                )
                .await?
            }
        }
        Target::Rfc { number, denied } => {
            RfcNumber::new(*number).ok_or("invalid ledger RFC number")?;
            tx.query_one(
                "SELECT rfc.deny_source_rights($1,$2,$3,$4,$5)",
                &[number, denied, &row.reason, &row.reference, &previous],
            )
            .await?
        }
    };
    Ok(epoch.try_get(0)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_policy_transition_is_durable_and_cannot_be_overwritten() {
        let work = tempfile::tempdir_in("/tmp").unwrap();
        let ledger = Ledger {
            epoch: 0,
            records: Vec::new(),
            serving_policy: None,
        };
        stage_journal(work.path(), &ledger).unwrap();
        assert_eq!(read_journal(work.path(), PENDING).unwrap(), Some(ledger));
        assert!(read_journal(work.path(), HEAD).unwrap().is_none());
        let other = Ledger {
            epoch: 1,
            records: vec![Record {
                epoch: 1,
                target: Target::Rfc {
                    number: 8174,
                    denied: 4,
                },
                reason: "legal_takedown".to_owned(),
                reference: "synthetic review".to_owned(),
            }],
            serving_policy: None,
        };
        assert!(stage_journal(work.path(), &other).is_err());
        finalize_journal(work.path()).unwrap();
        assert!(read_journal(work.path(), PENDING).unwrap().is_none());
        assert_eq!(read_journal(work.path(), HEAD).unwrap().unwrap().epoch, 0);
    }
}
