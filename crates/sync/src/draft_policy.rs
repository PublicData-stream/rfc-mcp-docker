//! Private Draft policy review, approval and restriction.

use crate::Writer;
use rfc_core::{BlobDigest, DraftRevisionId};
use rfc_storage::{
    draft_policy::{Approval, MAX_DECISION, Operation},
    postgres::Result,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, io::Read};
use tokio_postgres::GenericClient;

const REGISTRY: &str = include_str!("draft_policy_registry.json");

pub fn registry_digest() -> BlobDigest {
    BlobDigest::hash(REGISTRY.as_bytes())
}

pub(crate) async fn denied(db: &impl GenericClient, id: &DraftRevisionId) -> Result<i32> {
    Ok(db
        .query_one(
            "SELECT rfc.draft_denied($1,$2)",
            &[&id.name().as_str(), &i16::from(id.revision().get())],
        )
        .await?
        .try_get(0)?)
}

pub(crate) async fn approval(
    db: &impl GenericClient,
    id: &DraftRevisionId,
    format: &str,
    digest: BlobDigest,
    evidence: Option<BlobDigest>,
) -> Result<Option<Approval>> {
    let evidence = evidence.as_ref().map(|value| value.as_bytes().as_slice());
    let rows = db
        .query(
            "SELECT decision::text,identity::bytea FROM rfc.draft_policy_approvals
         WHERE (name,revision,format,digest)=($1,$2,$3,$4::bytea)
         AND ($5::bytea IS NULL OR evidence=$5) ORDER BY identity LIMIT 2",
            &[
                &id.name().as_str(),
                &i16::from(id.revision().get()),
                &format,
                &digest.as_bytes().as_slice(),
                &evidence,
            ],
        )
        .await?;
    for row in &rows {
        let approval: Approval = serde_json::from_str(row.try_get(0)?)?;
        approval.validate()?;
        if approval.identity()?.as_bytes().as_slice() != row.try_get::<_, &[u8]>(1)?
            || approval.revision != id.to_string()
            || approval.format != format
            || approval.digest != digest.to_string()
        {
            return Err("Draft approval differs from its identity".into());
        }
        if approval.registry == registry_digest().to_string() {
            return Ok(Some(approval));
        }
    }
    Ok(None)
}

pub(crate) fn metadata_identity(id: &DraftRevisionId, facts: &Value) -> Result<BlobDigest> {
    Ok(rfc_storage::manifest::identity(
        "internet-draft-metadata-v1",
        &(id.to_string(), facts),
    )?)
}

pub(crate) async fn run(
    command: &str,
    id: DraftRevisionId,
    generation: Option<i64>,
    mut flags: BTreeMap<&str, &str>,
) -> Result<()> {
    let mut writer = Writer::connect().await?;
    let name = id.name().as_str();
    let revision = i16::from(id.revision().get());
    match command {
        "approve-metadata" if generation.is_none() => {
            let expected = flags.remove("--evidence").ok_or("expected --evidence")?;
            let reference = flags
                .remove("--review-ref")
                .ok_or("expected --review-ref")?;
            if !flags.is_empty() {
                return Err("invalid Draft metadata approval arguments".into());
            }
            let tx = writer.client.transaction().await?;
            crate::policy_cli::fence(&tx).await?;
            let observation = super::draft_acquisition::policy_observation(&tx, &id).await?;
            let facts = &observation["metadata"];
            let identity = metadata_identity(&id, facts)?.to_string();
            if !facts.is_object()
                || identity != expected
                || denied(&tx, &id).await? & Operation::Metadata.mask() != 0
            {
                return Err(
                    "Draft metadata evidence changed, is unavailable, or is restricted".into(),
                );
            }
            tx.execute("INSERT INTO rfc.draft_metadata_approvals VALUES (decode($1,'hex'),$2,$3,$4::text::jsonb,$5)
                ON CONFLICT (identity) DO NOTHING",
                &[&identity,&name,&revision,&facts.to_string(),&reference]).await?;
            tx.commit().await?;
            println!("{}", json!({"metadata_approval":identity}));
        }
        "approve" if generation.is_none() && flags.is_empty() => {
            let mut bytes = Vec::new();
            std::io::stdin()
                .take((MAX_DECISION + 1) as u64)
                .read_to_end(&mut bytes)?;
            if bytes.len() > MAX_DECISION {
                return Err("Draft approval exceeds its input limit".into());
            }
            let approval: Approval = serde_json::from_slice(&bytes)?;
            approval.validate()?;
            if approval.revision != id.to_string()
                || approval.registry != registry_digest().to_string()
            {
                return Err("Draft approval target or registry differs".into());
            }
            let identity = approval.identity()?;
            let tx = writer.client.transaction().await?;
            crate::policy_cli::fence(&tx).await?;
            let current = denied(&tx, &id).await?;
            if current & approval.mask() != 0 {
                return Err("Draft approval intersects a current denial".into());
            }
            tx.execute(
                "INSERT INTO rfc.draft_policy_approvals
                 VALUES ($1::bytea,$2,$3,$4,decode($5,'hex'),decode($6,'hex'),$7::bigint,$8,$9::text::jsonb)
                 ON CONFLICT (identity) DO NOTHING",
                &[&identity.as_bytes().as_slice(), &name, &revision, &approval.format,
                  &approval.digest, &approval.evidence, &approval.byte_length,
                  &approval.mask(), &serde_json::to_string(&approval)?],
            ).await?;
            tx.commit().await?;
            println!("{}", json!({"approval":identity.to_string()}));
        }
        "restrict" if generation.is_none() => {
            let mask = flags
                .remove("--deny")
                .ok_or("expected --deny")?
                .split(',')
                .try_fold(0, |mask, name| {
                    Operation::parse(name)
                        .map(|operation| mask | operation.mask())
                        .ok_or("unknown Draft operation")
                })?;
            let reason = flags.remove("--reason").ok_or("expected --reason")?;
            let reference = flags
                .remove("--review-ref")
                .ok_or("expected --review-ref")?;
            let expected: i64 = flags
                .remove("--expect-epoch")
                .ok_or("expected --expect-epoch")?
                .parse()?;
            if !flags.is_empty() || reference.trim().is_empty() {
                return Err("invalid Draft restriction arguments".into());
            }
            let tx = writer.client.transaction().await?;
            tx.batch_execute("SET LOCAL synchronous_commit=on").await?;
            crate::policy_cli::fence(&tx).await?;
            crate::draft_acquisition::ledger::verify_journal(&tx).await?;
            let epoch: i64 = tx
                .query_one(
                    "SELECT rfc.deny_draft_rights($1,$2,$3,$4,$5,$6)",
                    &[&name, &revision, &mask, &reason, &reference, &expected],
                )
                .await?
                .try_get(0)?;
            crate::draft_acquisition::ledger::commit_policy(tx).await?;
            println!(
                "{}",
                json!({"revision":id.to_string(),"rights_epoch":epoch})
            );
        }
        "explain" | "audit" if flags.is_empty() => {
            let tx = writer
                .client
                .build_transaction()
                .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
                .read_only(true)
                .start()
                .await?;
            let denial = denied(&tx, &id).await?;
            let rows = tx.query(
                "SELECT encode(p.identity,'hex'),p.decision::text,
                    ARRAY(SELECT g.generation_id FROM rfc.draft_policy_members g
                    WHERE g.approval=p.identity ORDER BY g.generation_id LIMIT 256)
                 FROM rfc.draft_policy_approvals p
                 WHERE (name,revision)=($1,$2) AND ($3::bigint IS NULL OR EXISTS (
                    SELECT FROM rfc.draft_policy_members m WHERE m.approval=p.identity AND m.generation_id=$3))
                 ORDER BY p.format,p.identity LIMIT 257",
                &[&name, &revision, &generation],
            ).await?;
            if rows.len() > 256 {
                return Err("Draft policy audit exceeds its report limit".into());
            }
            let mut decisions = Vec::new();
            for row in rows {
                let decision: Value = serde_json::from_str(row.try_get(1)?)?;
                let parsed: Approval = serde_json::from_value(decision.clone())?;
                parsed.validate()?;
                decisions.push(json!({"identity":row.try_get::<_,&str>(0)?,
                    "decision":decision,"generations":row.try_get::<_,Vec<i64>>(2)?,
                    "effective_operations": parsed.mask() & !denial}));
            }
            let epoch: i64 = tx
                .query_one(
                    "SELECT rights_epoch FROM rfc.policy_state WHERE singleton",
                    &[],
                )
                .await?
                .try_get(0)?;
            let observation = super::draft_acquisition::policy_observation(&tx, &id).await?;
            println!(
                "{}",
                json!({"revision":id.to_string(),"generation":generation,
                "denied":denial,"rights_epoch":epoch,"registry":registry_digest().to_string(),
                "classifier":rfc_storage::draft_policy::CLASSIFIER,
                "metadata_evidence":if observation["metadata"].is_object() {
                    Some(metadata_identity(&id,&observation["metadata"])?.to_string())
                } else { None }, "observation":observation,"decisions":decisions})
            );
        }
        _ => return Err("invalid Draft policy arguments".into()),
    }
    Ok(())
}

pub(crate) fn proposal(
    date: &str,
    stream: Option<&str>,
    format: rfc_core::DraftFormat,
    bytes: &[u8],
) -> Result<Value> {
    let registry: Value = serde_json::from_str(REGISTRY)?;
    let day = date.get(..10).ok_or("invalid Draft submission date")?;
    let mut regime = None;
    let mut transition = false;
    for row in registry["regimes"]
        .as_array()
        .ok_or("invalid Draft policy registry")?
    {
        let effective = row[0].as_str().ok_or("invalid Draft policy date")?;
        if day >= effective {
            regime = row[1].as_str();
            transition = effective == day;
        }
    }
    const NOTICE_SEARCH: usize = 64 * 1024;
    let regions = [
        &bytes[..bytes.len().min(NOTICE_SEARCH)],
        &bytes[bytes.len().saturating_sub(NOTICE_SEARCH)..],
    ];
    let compact: Vec<_> = regions
        .into_iter()
        .map(|region| {
            let text = String::from_utf8_lossy(region).to_ascii_lowercase();
            text.split_ascii_whitespace().collect::<Vec<_>>().join(" ")
        })
        .collect();
    let landmarks = [
        (
            "no_derivatives",
            "derivative works of it may not be created",
        ),
        (
            "internet_draft_only",
            "it may not be published except as an internet-draft",
        ),
        (
            "pre_5378",
            "material from ietf documents or ietf contributions published or made publicly available before november 10, 2008",
        ),
        ("code_markers", "<code begins>"),
    ];
    let indicators: Vec<_> = landmarks
        .iter()
        .filter_map(|(legend, needle)| {
            compact
                .iter()
                .any(|region| region.contains(needle))
                .then_some(*legend)
        })
        .collect();
    Ok(
        json!({"format":format.extension(),"regime_candidate":regime,
        "transition_boundary":transition,"stream_evidence":stream,"notice_indicators":indicators,
        "decision":"review_required"}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn historic_and_ambiguous_evidence_remains_a_proposal() {
        let legacy = proposal(
            "1999-08-10T01:02:03Z",
            None,
            rfc_core::DraftFormat::Txt,
            b"Original notices unavailable",
        )
        .unwrap();
        assert_eq!(legacy["regime_candidate"], "RFC 2026 section 10");
        let transition = proposal("2015-03-25T00:00:00Z", Some("ietf"), rfc_core::DraftFormat::Txt,
            b"Derivative works of it may not be created, and it may not be published except as an Internet-Draft.\r\n<CODE BEGINS>").unwrap();
        assert_eq!(transition["decision"], "review_required");
        assert_eq!(transition["transition_boundary"], true);
        assert_eq!(
            transition["notice_indicators"],
            json!(["no_derivatives", "internet_draft_only", "code_markers"])
        );
        let provisional = proposal("2026-12-02T01:02:03Z", Some("ietf"),
            rfc_core::DraftFormat::Txt, b"Material from IETF Documents or IETF Contributions published or made publicly available before November 10, 2008").unwrap();
        assert_eq!(provisional["regime_candidate"], "TLP 5.0");
        assert_eq!(provisional["notice_indicators"], json!(["pre_5378"]));
    }
}
