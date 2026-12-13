use crate::Writer;
use crate::daemon::finish_published_job;
use crate::diagnostics::{self, Diagnostic, Level, Phase};
use rfc_core::{BlobDigest, GenerationId, ServingMode};
use rfc_storage::{
    blob::BlobWriter,
    postgres::{Result, mirror_root, verify_stored_manifest},
};
use tokio_postgres::GenericClient;

pub(crate) async fn lane_pointer(
    db: &impl GenericClient,
    mode: ServingMode,
) -> Result<(Option<i64>, i64)> {
    let table = lane_table(mode);
    let row = db
        .query_one(
            &format!("SELECT generation_id,publication_sequence FROM {table}"),
            &[],
        )
        .await?;
    Ok((row.try_get(0)?, row.try_get(1)?))
}

pub(crate) fn lane_table(mode: ServingMode) -> &'static str {
    match mode {
        ServingMode::Public => "rfc.active_generation WHERE singleton",
        ServingMode::Private => "rfc.private_publication_lanes WHERE corpus='rfc' AND enabled",
    }
}

/// Promote a verified full candidate or roll back to a retained generation.
pub async fn promote(generation: GenerationId, expected: i64, rollback: bool) -> Result<i64> {
    promote_mode(generation, expected, rollback, ServingMode::Public).await
}

pub async fn promote_mode(
    generation: GenerationId,
    expected: i64,
    rollback: bool,
    mode: ServingMode,
) -> Result<i64> {
    if expected < 0 {
        return Err("publication sequence must be nonnegative".into());
    }
    if mode == ServingMode::Private && !crate::config::SyncConfig::load()?.serves(mode) {
        return Err("Private RFC publication requires an enabled Private configuration".into());
    }
    let mut writer = Writer::connect().await?;
    let _coordinator = writer.acquire_coordinator().await?;
    let result = match mode {
        ServingMode::Public => {
            promote_locked(&mut writer, generation, expected, rollback, None).await
        }
        ServingMode::Private => {
            promote_private_locked(&mut writer, generation, expected, rollback, None).await
        }
    };
    diagnostics::event(
        if result.is_ok() {
            Level::Info
        } else {
            Level::Warn
        },
        if rollback {
            "rollback_finished"
        } else {
            "promotion_finished"
        },
        || {
            serde_json::json!({
                "generation_id": generation.get(), "expected_sequence": expected,
                "publication_sequence": result.as_ref().ok(),
                "diagnostic": result.as_ref().err().map(|error| Diagnostic::failure(Phase::Publication, &**error)),
            })
        },
    );
    result
}

pub(crate) async fn promote_locked(
    writer: &mut Writer,
    generation: GenerationId,
    expected: i64,
    rollback: bool,
    job: Option<i64>,
) -> Result<i64> {
    let mirror = BlobWriter::open(&mirror_root())?;
    let id = i64::try_from(generation.get())?;
    let target_state = if rollback { "retained" } else { "ready" };

    let tx = writer
        .client
        .build_transaction()
        .read_only(true)
        .start()
        .await?;
    tx.batch_execute("SET LOCAL statement_timeout = '120s'")
        .await?;
    let sequence: i64 = tx
        .query_one(
            "SELECT publication_sequence FROM rfc.active_generation WHERE singleton",
            &[],
        )
        .await?
        .try_get(0)?;
    if sequence != expected {
        return Err(format!("publication sequence conflict (current {sequence})").into());
    }
    tx.query_opt(
        "SELECT g.id FROM rfc.generations g JOIN rfc.generation_ingestion i ON i.generation_id = g.id
         WHERE g.id = $1 AND g.state = $2 AND i.scope = 'full'
           AND EXISTS (SELECT FROM rfc.generation_documents WHERE generation_id = g.id)", &[&id, &target_state],
    ).await?.ok_or("generation is not eligible for promotion")?;
    if !rollback {
        let row = tx.query_opt(
            "SELECT expected_sequence, expires_us > extract(epoch FROM clock_timestamp()) * 1000000
             FROM rfc.generation_audit WHERE generation_id = $1", &[&id],
        ).await?.ok_or("candidate lacks HTTPS-first audit evidence; reconcile again")?;
        if row.try_get::<_, i64>(0)? != expected {
            return Err("candidate publication sequence changed; reconcile again".into());
        }
        if !row.try_get::<_, bool>(1)? {
            return Err("candidate audit cycle expired; reconcile again".into());
        }
        let format: i32 = tx
            .query_one(
                "SELECT manifest_format FROM rfc.generations WHERE id = $1",
                &[&id],
            )
            .await?
            .try_get(0)?;
        if format != rfc_storage::manifest::SOURCE_FORMAT_VERSION {
            return Err(
                "candidate lacks current HTTPS-first source evidence; reconcile again".into(),
            );
        }
    }
    verify_stored_manifest(&tx, generation).await?;
    let blobs = tx
        .query(
            "SELECT b.digest::bytea, b.byte_length::bigint, b.integrity_state
         FROM rfc.generation_blobs($1) AS reachable(digest) JOIN rfc.blobs b USING (digest)
         ORDER BY b.digest",
            &[&id],
        )
        .await?;
    tx.commit().await?;
    if blobs.is_empty() {
        return Err("candidate has no source blobs".into());
    }
    for row in blobs {
        let digest = BlobDigest::from_bytes(row.try_get::<_, &[u8]>(0)?.try_into()?);
        if row.try_get::<_, &str>(2)? != "verified" {
            return Err(format!("blob {digest} is not verified").into());
        }
        mirror
            .verify_durable(digest, row.try_get(1)?)
            .map_err(|error| {
                std::io::Error::new(
                    error.kind(),
                    format!("blob {digest} failed verification: {error}"),
                )
            })?;
    }
    if rollback {
        mirror.verify_generation_fence(generation)?;
    } else {
        mirror.prepare_generation_fence(generation)?;
    }
    crate::projection::prepare_generation(
        &writer.client,
        &mirror,
        rfc_core::ServingMode::Public,
        crate::projection::Corpus::Rfc,
        generation,
    )
    .await?;
    rfc_storage::fixture_boundary("before_promotion");
    let tx = writer.client.transaction().await?;
    tx.batch_execute("SET LOCAL synchronous_commit = on; SET LOCAL statement_timeout = '120s'")
        .await?;
    let sequence = tx
        .query_one(
            "SELECT rfc.promote_generation($1, $2, $3)",
            &[&id, &expected, &rollback],
        )
        .await?
        .try_get(0)?;
    if let Some(job) = job {
        finish_published_job(&tx, job).await?;
    }
    rfc_storage::fixture_boundary("before_publication_commit");
    tx.commit().await?;
    rfc_storage::fixture_boundary("after_publication_commit");
    Ok(sequence)
}

pub(crate) async fn promote_private_locked(
    writer: &mut Writer,
    generation: GenerationId,
    expected: i64,
    rollback: bool,
    job: Option<i64>,
) -> Result<i64> {
    let id = i64::try_from(generation.get())?;
    let target_state = if rollback { "retained" } else { "ready" };
    let tx = writer
        .client
        .build_transaction()
        .read_only(true)
        .start()
        .await?;
    tx.batch_execute("SET LOCAL statement_timeout='120s'")
        .await?;
    crate::draft_acquisition::ledger::verify_private_journal(&tx).await?;
    let (_, current) = lane_pointer(&tx, ServingMode::Private).await?;
    if current != expected {
        let next = expected
            .checked_add(1)
            .ok_or("invalid Private publication sequence")?;
        let action = if rollback { "rollback" } else { "publish" };
        let committed = tx.query_opt(
            "SELECT event.publication_sequence FROM rfc.private_rfc_outbox event
             JOIN rfc.generations g ON (g.id,g.manifest_digest)=(event.generation_id,event.manifest_digest)
             WHERE event.publication_sequence=$1 AND event.generation_id=$2 AND event.action=$3
               AND g.serving_mode='private'",
            &[&next,&id,&action],
        ).await?;
        return committed
            .map(|row| row.try_get(0))
            .transpose()?
            .ok_or_else(|| "Private publication sequence conflict".into());
    }
    let snapshot = tx
        .query_one(
            "SELECT manifest_digest::bytea FROM rfc.generations
         WHERE id=$1 AND serving_mode='private' AND manifest_format=6 AND state=$2",
            &[&id, &target_state],
        )
        .await?;
    let digest = verify_stored_manifest(&tx, generation).await?;
    if snapshot.try_get::<_, &[u8]>(0)? != digest.as_bytes() {
        return Err("Private RFC manifest differs from its validated inputs".into());
    }
    let mirror = BlobWriter::open(&mirror_root())?;
    let originals = tx
        .query(
            "SELECT b.digest::bytea,b.byte_length::bigint,b.integrity_state
         FROM rfc.generation_blobs($1) AS root(digest) JOIN rfc.blobs b USING (digest)
         ORDER BY b.digest",
            &[&id],
        )
        .await?;
    for row in originals {
        if row.try_get::<_, &str>(2)? != "verified" {
            return Err("Private RFC source blob is not verified".into());
        }
        let digest = BlobDigest::from_bytes(row.try_get::<_, &[u8]>(0)?.try_into()?);
        mirror.verify_durable(digest, row.try_get(1)?)?;
    }
    if rollback {
        mirror.verify_generation_fence(generation)?;
    } else {
        mirror.prepare_generation_fence(generation)?;
    }
    crate::projection::prepare_generation(
        &tx,
        &mirror,
        ServingMode::Private,
        crate::projection::Corpus::Rfc,
        generation,
    )
    .await?;
    tx.commit().await?;

    let tx = writer.client.transaction().await?;
    tx.batch_execute("SET LOCAL synchronous_commit=on; SET LOCAL statement_timeout='120s'")
        .await?;
    crate::draft_acquisition::ledger::verify_private_journal(&tx).await?;
    let sequence = tx
        .query_one(
            "SELECT rfc.promote_private_rfc($1,$2,$3,$4)",
            &[&id, &expected, &rollback, &digest.as_bytes().as_slice()],
        )
        .await?
        .try_get(0)?;
    if let Some(job) = job {
        finish_published_job(&tx, job).await?;
    }
    rfc_storage::fixture_boundary("before_private_rfc_publication_commit");
    tx.commit().await?;
    rfc_storage::fixture_boundary("after_private_rfc_publication_commit");
    Ok(sequence)
}
