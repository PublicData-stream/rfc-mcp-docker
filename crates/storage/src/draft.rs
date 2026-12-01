//! Manifest and read fences for the private Internet-Draft generation store.

use crate::{
    blob::{BlobReader, BlobWriter},
    postgres::{Result, mirror_root},
};
use rfc_core::{BlobDigest, ByteRange, DraftFormat, DraftRevisionId, GenerationId};
use serde_json::Value;
use tokio_postgres::{Client, GenericClient};

pub const MANIFEST_FORMAT: i32 = 6;

// Format 6 includes a fixed sequence of arrays. The last array is the
// complete transitive source, metadata, relationship, and rights evidence.
const MANIFEST_OBSERVATIONS: usize = 13;

pub async fn manifest(db: &impl GenericClient, generation: GenerationId) -> Result<DraftManifest> {
    let id = i64::try_from(generation.get())?;
    let payload: Value = serde_json::from_str(
        db.query_one("SELECT rfc.draft_manifest_payload($1)::text", &[&id])
            .await?
            .try_get(0)?,
    )?;
    if payload[0].as_i64() != Some(i64::from(MANIFEST_FORMAT))
        || payload[1].as_str() != Some("internet-draft")
        || payload[2].as_i64() != Some(id)
    {
        return Err("incorrect Draft manifest format, corpus, or generation".into());
    }
    let bytes = serde_json::to_vec(&payload)?;
    Ok(DraftManifest {
        digest: BlobDigest::hash(&bytes),
        bytes,
        payload,
    })
}

pub struct DraftManifest {
    pub bytes: Vec<u8>,
    pub digest: BlobDigest,
    payload: Value,
}

impl DraftManifest {
    pub async fn verify_stored(db: &impl GenericClient, generation: GenerationId) -> Result<Self> {
        let actual = manifest(db, generation).await?;
        let stored = db
            .query_one(
                "SELECT manifest_format, manifest_bytes, manifest_digest::bytea
             FROM rfc.draft_generations WHERE id = $1",
                &[&i64::try_from(generation.get())?],
            )
            .await?;
        if stored.try_get::<_, i32>(0)? != MANIFEST_FORMAT
            || stored.try_get::<_, &[u8]>(1)? != actual.bytes
            || stored.try_get::<_, &[u8]>(2)? != actual.digest.as_bytes()
        {
            return Err("stored Draft generation manifest differs from its inputs".into());
        }
        Ok(actual)
    }

    pub async fn verify_originals(
        &self,
        db: &impl GenericClient,
        mirror: &BlobWriter,
    ) -> Result<()> {
        let mut blobs = std::collections::BTreeMap::new();
        for observation in self.payload[MANIFEST_OBSERVATIONS]
            .as_array()
            .ok_or("Draft manifest has no evidence array")?
        {
            if let Some(raw) = observation["digest"].as_str() {
                let digest = raw
                    .strip_prefix("\\x")
                    .and_then(BlobDigest::from_hex)
                    .ok_or("invalid Draft evidence digest")?;
                let length = observation["byte_length"]
                    .as_i64()
                    .ok_or("invalid Draft evidence length")?;
                if blobs
                    .insert(digest, length)
                    .is_some_and(|prior| prior != length)
                {
                    return Err("Draft evidence disagrees about byte length".into());
                }
            }
        }
        let digests: Vec<_> = blobs
            .keys()
            .map(|digest| digest.as_bytes().as_slice())
            .collect();
        let verified = db.query(
            "SELECT digest::bytea FROM rfc.blobs WHERE digest = ANY($1::bytea[]) AND integrity_state = 'verified'",
            &[&digests],
        ).await?;
        if verified.len() != blobs.len() {
            return Err("Draft source or evidence bytes are unverified".into());
        }
        for (digest, length) in blobs {
            mirror.verify_durable(digest, length)?;
        }
        Ok(())
    }
}

/// A private reader usable by Sync and the fixture driver. Both fences stay
/// live until the authorized caller finishes reading or drops the guard.
pub struct DraftReadGuard<'a> {
    tx: tokio_postgres::Transaction<'a>,
    mirror: BlobReader,
    generation: GenerationId,
    _fence: std::fs::File,
}

impl<'a> DraftReadGuard<'a> {
    pub async fn pinned(client: &'a mut Client, generation: GenerationId) -> Result<Self> {
        let id = i64::try_from(generation.get())?;
        let tx = client.build_transaction().read_only(true).start().await?;
        tx.batch_execute("SET LOCAL statement_timeout = '15s'")
            .await?;
        if !tx
            .query_one("SELECT rfc.draft_read_lock($1)", &[&id])
            .await?
            .try_get::<_, bool>(0)?
        {
            return Err("Draft generation is unavailable".into());
        }
        let mirror = BlobReader::open(&mirror_root(), false)?;
        let fence = mirror.generation_fence(generation)?;
        tx.query_one(
            "SELECT id FROM rfc.draft_generations WHERE id = $1 AND state IN ('published', 'retained')",
            &[&id],
        ).await?;
        Ok(Self {
            tx,
            mirror,
            generation,
            _fence: fence,
        })
    }

    /// Reads a known exact range in a private fixture. This guard never
    /// authorizes public disclosure from the Phase 10 rights receipts.
    pub async fn read_range(
        &self,
        revision: &DraftRevisionId,
        format: DraftFormat,
        range: ByteRange,
        limit: usize,
    ) -> Result<Vec<u8>> {
        let row = self
            .tx
            .query_one(
                "SELECT a.digest::bytea, a.byte_length::bigint
             FROM rfc.draft_generation_artifacts m
             JOIN rfc.draft_artifact_versions a ON a.identity=m.artifact
             JOIN rfc.blobs b ON b.digest=a.digest
             WHERE m.generation_id=$1 AND m.name=$2 AND m.revision=$3 AND m.format=$4
               AND b.integrity_state='verified'",
                &[
                    &i64::try_from(self.generation.get())?,
                    &revision.name().as_str(),
                    &i16::from(revision.revision().get()),
                    &format.extension(),
                ],
            )
            .await?;
        let digest = BlobDigest::from_bytes(row.try_get::<_, &[u8]>(0)?.try_into()?);
        if !range.fits(u64::try_from(row.try_get::<_, i64>(1)?)?) {
            return Err("Draft range exceeds original byte length".into());
        }
        Ok(self.mirror.read_range(digest, range, limit)?)
    }
}
