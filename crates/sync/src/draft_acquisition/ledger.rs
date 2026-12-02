//! Ordered export and replay of both corpora's monotonic restriction ledgers.

use crate::{Writer, policy_cli::fence};
use rfc_core::{DraftRevisionId, RfcNumber};
use rfc_storage::postgres::Result;
use serde::{Deserialize, Serialize};
use std::io::Read;
use tokio_postgres::{GenericClient, Transaction};

const EXPORT_LIMIT: u64 = 4 * 1024 * 1024;

#[derive(Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Ledger {
    epoch: i64,
    records: Vec<Record>,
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
    let ledger = Ledger { epoch, records };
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
    Ok(())
}

pub(super) async fn export() -> Result<()> {
    let mut writer = Writer::connect().await?;
    let tx = writer.client.transaction().await?;
    fence(&tx).await?;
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
    let local = read(&tx).await?;
    if !requested.records.starts_with(&local.records) {
        return Err("restored restrictions differ from the supplied ledger prefix".into());
    }
    for record in &requested.records[local.records.len()..] {
        if apply(&tx, record).await? != record.epoch {
            return Err("restriction replay did not produce its exact epoch".into());
        }
    }
    if read(&tx).await? != requested {
        return Err("restored restrictions differ from the supplied ledger".into());
    }
    tx.commit().await?;
    println!("Verified restriction ledger at epoch {expected}");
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
            let rfc = RfcNumber::new(*number).ok_or("invalid ledger RFC number")?;
            tx.query_one(
                "SELECT rfc.deny_source_rights($1,$2,$3,$4,$5)",
                &[&rfc.get(), denied, &row.reason, &row.reference, &previous],
            )
            .await?
        }
    };
    Ok(epoch.try_get(0)?)
}
