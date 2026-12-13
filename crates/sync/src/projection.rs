//! Prepare the served subset of a generation while holding the coordinator.

use crate::Writer;
use rfc_core::{BlobDigest, GenerationId, ServingMode};
use rfc_storage::{
    blob::BlobWriter,
    postgres::{Result, mirror_root},
};
use tokio_postgres::GenericClient;

const UNREFERENCED_LINKS: &str = "SELECT b.digest::bytea,b.byte_length::bigint FROM rfc.blobs b
    WHERE b.digest=ANY($1::bytea[])
      AND NOT EXISTS (
        SELECT FROM rfc.document_versions d JOIN rfc.generation_documents m ON m.document_version=d.identity
        JOIN rfc.generations g ON g.id=m.generation_id
        LEFT JOIN rfc.source_observations xml ON xml.identity=m.rfcxml_observation
        WHERE (d.txt_digest=b.digest OR (g.serving_mode='private' AND xml.raw_digest=b.digest))
            AND g.serving_mode=$2 AND g.state IN ('ready','published','retained')
      ) AND NOT EXISTS (
        SELECT FROM rfc.draft_artifact_versions d JOIN rfc.draft_generation_artifacts m ON m.artifact=d.identity
        JOIN rfc.draft_generations g ON g.id=m.generation_id
        WHERE d.digest=b.digest AND m.format='txt' AND g.serving_mode=$2
            AND g.state IN ('ready','published','retained')
      )";

#[derive(Clone, Copy)]
pub(crate) enum Corpus {
    Rfc,
    Draft,
}

impl Corpus {
    fn generations(self) -> &'static str {
        match self {
            Self::Rfc => "rfc.generations",
            Self::Draft => "rfc.draft_generations",
        }
    }

    fn originals(self) -> &'static str {
        match self {
            Self::Rfc => {
                "SELECT DISTINCT b.digest::bytea,b.byte_length::bigint,b.integrity_state
                 FROM rfc.generations g
                 JOIN rfc.generation_documents m ON m.generation_id=g.id
                 JOIN rfc.document_versions d ON d.identity=m.document_version
                 LEFT JOIN rfc.source_observations xml ON xml.identity=m.rfcxml_observation
                      AND g.serving_mode='private'
                 JOIN rfc.blobs b ON b.digest IN (d.txt_digest,xml.raw_digest)
                 WHERE g.id=$1 AND g.serving_mode=$2 ORDER BY 1"
            }
            Self::Draft => {
                "SELECT DISTINCT b.digest::bytea,b.byte_length::bigint,b.integrity_state
                 FROM rfc.draft_generations g
                 JOIN rfc.draft_generation_artifacts m ON m.generation_id=g.id
                 JOIN rfc.draft_artifact_versions a ON a.identity=m.artifact
                 JOIN rfc.blobs b ON b.digest=a.digest
                 WHERE g.id=$1 AND g.serving_mode=$2 AND m.format='txt' ORDER BY 1"
            }
        }
    }
}

pub(crate) async fn prepare_generation(
    db: &impl GenericClient,
    mirror: &BlobWriter,
    mode: ServingMode,
    corpus: Corpus,
    generation: GenerationId,
) -> Result<()> {
    if !mirror.projection_exists(mode)? {
        return match mode {
            ServingMode::Public => Ok(()),
            ServingMode::Private => Err("Private serving projection is missing".into()),
        };
    }
    let id = i64::try_from(generation.get())?;
    let owner = db
        .query_one(
            &format!(
                "SELECT serving_mode FROM {} WHERE id=$1",
                corpus.generations()
            ),
            &[&id],
        )
        .await?;
    if owner.try_get::<_, &str>(0)? != mode.as_str() {
        return Err("projection generation belongs to a different mode".into());
    }
    let rows = db.query(corpus.originals(), &[&id, &mode.as_str()]).await?;
    let mut originals = Vec::with_capacity(rows.len());
    for row in rows {
        if row.try_get::<_, &str>(2)? != "verified" {
            return Err("projection source is not verified".into());
        }
        let digest = BlobDigest::from_bytes(row.try_get::<_, &[u8]>(0)?.try_into()?);
        originals.push(mirror.verify_durable(digest, row.try_get(1)?)?);
    }
    mirror.project_generation(mode, generation, &originals)?;
    Ok(())
}

/// Prepare the empty Public mount and reconstruct protected generations on
/// startup, migration and restore. The mode marker is checked by Serve.
pub async fn prepare_public() -> Result<()> {
    prepare(ServingMode::Public).await
}

pub async fn prepare_private() -> Result<()> {
    let config = crate::config::SyncConfig::load()?;
    if !config.serves(ServingMode::Private) {
        return Err("Private projection requires Private Sync configuration".into());
    }
    prepare(ServingMode::Private).await
}

pub(crate) async fn prepare(mode: ServingMode) -> Result<()> {
    let mut writer = Writer::connect().await?;
    let _coordinator = writer.acquire_coordinator().await?;
    if mode == ServingMode::Private {
        let tx = writer.client.transaction().await?;
        crate::draft_acquisition::ledger::verify_private_journal(&tx).await?;
        let lanes: i64 = tx
            .query_one(
                "SELECT count(*) FROM rfc.private_publication_lanes WHERE enabled",
                &[],
            )
            .await?
            .try_get(0)?;
        if lanes != 2 {
            return Err("Private RFC and Draft database lanes must be provisioned".into());
        }
        tx.commit().await?;
    }
    let mirror = BlobWriter::open(&mirror_root())?;
    mirror.prepare_projection(mode)?;
    for corpus in [Corpus::Rfc, Corpus::Draft] {
        let mut after = 0;
        loop {
            let generations = writer
                .client
                .query(
                    &format!(
                        "SELECT id,state FROM {} WHERE serving_mode=$1
                 AND state IN ('ready','published','retained') AND id>$2 ORDER BY id LIMIT 32",
                        corpus.generations()
                    ),
                    &[&mode.as_str(), &after],
                )
                .await?;
            if generations.is_empty() {
                break;
            }
            for row in generations {
                after = row.try_get(0)?;
                let generation =
                    GenerationId::new(after).ok_or("invalid projection generation ID")?;
                if row.try_get::<_, &str>(1)? == "ready" {
                    mirror.prepare_generation_fence(generation)?;
                } else {
                    mirror.verify_generation_fence(generation)?;
                }
                prepare_generation(&writer.client, &mirror, mode, corpus, generation).await?;
            }
        }
    }
    Ok(())
}

/// Remove projection links that no generation in the mode can use. Retirement
/// has already fenced and removed membership before this runs. Blobs whose
/// registry rows have been pruned are handled by the canonical deletion queue.
pub(crate) async fn recover_links(db: &impl GenericClient, mirror: &BlobWriter) -> Result<()> {
    for mode in [ServingMode::Public, ServingMode::Private] {
        if !mirror.projection_exists(mode)? {
            continue;
        }
        for shard in 0..=u8::MAX {
            let inventory = mirror.projection_inventory_shard(mode, shard)?;
            for digests in inventory.chunks(64) {
                let refs: Vec<_> = digests
                    .iter()
                    .map(|digest| digest.as_bytes().as_slice())
                    .collect();
                for row in db
                    .query(UNREFERENCED_LINKS, &[&refs, &mode.as_str()])
                    .await?
                {
                    let digest = BlobDigest::from_bytes(row.try_get::<_, &[u8]>(0)?.try_into()?);
                    mirror.remove_projection_blob(mode, digest, row.try_get(1)?)?;
                }
            }
        }
    }
    Ok(())
}
