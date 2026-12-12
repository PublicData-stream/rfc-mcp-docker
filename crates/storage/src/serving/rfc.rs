//! Reconstruct Private RFC approvals from immutable, source-checked rows.

use super::{ApprovalCorpus, PrivateApproval, Representation, ValidatedMember};
use crate::{blob::BlobWriter, manifest::Manifest, postgres::Result};
use rfc_core::{BlobDigest, GenerationId, ServingMode};
use serde_json::{Value, json};
use tokio_postgres::{GenericClient, Row};

pub const FORMAT: i32 = 6;

#[derive(serde::Serialize)]
pub struct ApprovalSet {
    count: u64,
    digest: String,
}

pub async fn record(
    db: &impl GenericClient,
    generation: GenerationId,
    mirror: &BlobWriter,
) -> Result<ApprovalSet> {
    compute(db, generation, Some(mirror)).await
}

pub async fn verify(db: &impl GenericClient, generation: GenerationId) -> Result<ApprovalSet> {
    compute(db, generation, None).await
}

async fn compute(
    db: &impl GenericClient,
    generation: GenerationId,
    recording: Option<&BlobWriter>,
) -> Result<ApprovalSet> {
    let id = i64::try_from(generation.get())?;
    let mut after = 0;
    let mut count = 0u64;
    let mut hasher = blake3::Hasher::new_derive_key("rfc-mcp private RFC approval manifest v1");
    loop {
        let rows = db.query(
            "SELECT rfc_id::integer,title,stream,publication_date::text,publication_month::text,
                current_status,metadata_identity::bytea,catalog_observation::bytea,txt_observation::bytea,
                rfcxml_observation::bytea,txt_digest::bytea,byte_length::bigint,classification::bytea,
                xml_digest::bytea,xml_length::bigint
             FROM rfc.private_rfc_members WHERE generation_id=$1 AND rfc_id>$2::integer
             ORDER BY rfc_id LIMIT 256",
            &[&id, &after],
        ).await?;
        if rows.is_empty() {
            break;
        }
        let before = after;
        let mut approvals = Vec::with_capacity(rows.len() * 3);
        for row in rows {
            after = row.try_get(0)?;
            for member in validated_members(&row, generation, after)? {
                if let Some(mirror) = recording
                    && member.representation != Representation::Metadata
                {
                    mirror.verify_durable(member.digest, i64::try_from(member.byte_length)?)?;
                }
                let approval = PrivateApproval::for_member(ServingMode::Private, &member)
                    .ok_or("verified member cannot be bound to a Private RFC approval")?;
                let digest = approval.identity()?;
                hasher.update(digest.as_bytes());
                count = count
                    .checked_add(1)
                    .ok_or("Private RFC approval count exceeded its bound")?;
                approvals.push((approval, digest));
            }
        }
        if recording.is_some() {
            store_batch(db, id, &approvals).await?;
        } else {
            verify_batch(db, id, before, after, approvals).await?;
        }
    }
    let stored: i64 = db
        .query_one(
            "SELECT count(*) FROM rfc.private_rfc_approvals WHERE generation_id=$1",
            &[&id],
        )
        .await?
        .try_get(0)?;
    let selected: i64 = db.query_one(
        "SELECT count(*) FROM rfc.generation_documents m WHERE m.generation_id=$1 AND NOT EXISTS (
            SELECT FROM rfc.private_rfc_members v WHERE (v.generation_id,v.rfc_id)=(m.generation_id,m.rfc_id)
         )", &[&id],
    ).await?.try_get(0)?;
    if count == 0 || u64::try_from(stored)? != count || selected != 0 {
        return Err(
            "Private RFC approvals differ from the complete verified generation membership".into(),
        );
    }
    Ok(ApprovalSet {
        count,
        digest: hasher.finalize().to_hex().to_string(),
    })
}

async fn store_batch(
    db: &impl GenericClient,
    generation: i64,
    approvals: &[(PrivateApproval, BlobDigest)],
) -> Result<()> {
    let payload = serde_json::to_string(&approvals.iter().map(|(approval,digest)| {
        json!({"approval":approval,"approval_digest":digest.to_string()})
    }).collect::<Vec<_>>())?;
    let inserted = db.execute(
        "INSERT INTO rfc.private_rfc_approvals
         SELECT $1,(a->>'upstream_id')::integer,a->>'representation',decode(a->>'digest','hex'),
                (a->>'byte_length')::bigint,decode(a->>'observation','hex'),decode(a->>'classification','hex'),
                decode(item->>'approval_digest','hex'),a
         FROM jsonb_array_elements($2::text::jsonb) AS item CROSS JOIN LATERAL (SELECT item->'approval' AS a) fields",
        &[&generation,&payload],
    ).await?;
    if usize::try_from(inserted)? != approvals.len() {
        return Err("Private RFC approval batch is incomplete".into());
    }
    Ok(())
}

async fn verify_batch(
    db: &impl GenericClient,
    generation: i64,
    before: i32,
    after: i32,
    expected: Vec<(PrivateApproval, BlobDigest)>,
) -> Result<()> {
    let rows = db.query(
        "SELECT approval::text,approval_digest::bytea,digest::bytea,byte_length::bigint,
                observation::bytea,classification::bytea
         FROM rfc.private_rfc_approvals WHERE generation_id=$1 AND rfc_id>$2::integer AND rfc_id<=$3::integer
         ORDER BY rfc_id,representation COLLATE \"C\"",
        &[&generation,&before,&after],
    ).await?;
    if rows.len() != expected.len() {
        return Err("Private RFC approvals are incomplete or contain an unexpected member".into());
    }
    for (row, (approval, digest)) in rows.iter().zip(expected) {
        let stored: PrivateApproval = serde_json::from_str(row.try_get(0)?)?;
        if stored != approval
            || self::digest(row.try_get(1)?) != Some(digest)
            || self::digest(row.try_get(2)?)
                .map(|digest| digest.to_string())
                .as_deref()
                != Some(&approval.digest)
            || u64::try_from(row.try_get::<_, i64>(3)?)? != approval.byte_length
            || self::digest(row.try_get(4)?)
                .map(|digest| digest.to_string())
                .as_deref()
                != Some(&approval.observation)
            || row
                .try_get::<_, Option<&[u8]>>(5)?
                .and_then(self::digest)
                .map(|digest| digest.to_string())
                != approval.classification
        {
            return Err("Private RFC approval differs from verified membership".into());
        }
    }
    Ok(())
}

fn validated_members(row: &Row, generation: GenerationId, id: i32) -> Result<Vec<ValidatedMember>> {
    let mandatory_digest = |column| -> Result<_> {
        digest(row.try_get(column)?).ok_or_else(|| "invalid Private RFC source identity".into())
    };
    let optional_digest = |column| -> Result<_> {
        row.try_get::<_, Option<&[u8]>>(column)?
            .map(|bytes| digest(bytes).ok_or_else(|| "invalid Private RFC source identity".into()))
            .transpose()
    };
    let metadata = mandatory_digest(6)?;
    let catalog = mandatory_digest(7)?;
    let txt = mandatory_digest(8)?;
    let xml = optional_digest(9)?;
    let v1 = crate::manifest::identity(
        "rfc-catalog-metadata-v1",
        &(
            catalog.to_string(),
            txt.to_string(),
            row.try_get::<_, &str>(1)?,
            row.try_get::<_, Option<&str>>(2)?,
            row.try_get::<_, Option<&str>>(3)?,
            row.try_get::<_, Option<&str>>(5)?,
        ),
    )?;
    let facts = serde_json::to_vec(&(
        "rfc-catalog-metadata-v2",
        &(
            v1.to_string(),
            row.try_get::<_, Option<&str>>(4)?,
            xml.map(|digest| digest.to_string()),
        ),
    ))?;
    if BlobDigest::hash(&facts) != metadata {
        return Err("Private RFC metadata differs from its catalog evidence".into());
    }
    let member =
        |representation, digest, byte_length, observation, classification| ValidatedMember {
            generation,
            corpus: ApprovalCorpus::Rfc,
            upstream_id: id.to_string(),
            representation,
            digest,
            byte_length,
            observation,
            classification,
        };
    let mut members = vec![
        member(
            Representation::Metadata,
            metadata,
            facts.len() as u64,
            catalog,
            None,
        ),
        member(
            Representation::Txt,
            mandatory_digest(10)?,
            u64::try_from(row.try_get::<_, i64>(11)?)?,
            txt,
            optional_digest(12)?,
        ),
    ];
    if let Some(xml) = xml {
        members.push(member(
            Representation::Xml,
            mandatory_digest(13)?,
            u64::try_from(row.try_get::<_, i64>(14)?)?,
            xml,
            None,
        ));
    }
    Ok(members)
}

fn digest(value: &[u8]) -> Option<BlobDigest> {
    Some(BlobDigest::from_bytes(value.try_into().ok()?))
}

pub fn encode(
    manifest: Manifest,
    generation: GenerationId,
    approvals: ApprovalSet,
) -> Result<(Vec<u8>, BlobDigest)> {
    if manifest.version() != crate::manifest::SOURCE_FORMAT_VERSION {
        return Err("Private RFC generation requires the audited source manifest".into());
    }
    let (source, _) = manifest.encode();
    let source: Value = serde_json::from_slice(&source)?;
    let bytes = serde_json::to_vec(&(
        FORMAT,
        "rfc",
        "private",
        generation.get(),
        source,
        approvals,
    ))?;
    let digest = BlobDigest::hash(&bytes);
    Ok((bytes, digest))
}
