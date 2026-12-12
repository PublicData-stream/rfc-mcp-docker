//! Low-priority index work. Publication and feed delivery never wait for it.

use std::{sync::Arc, time::Duration};

use rfc_core::{BlobDigest, GenerationId};
use rfc_storage::{
    blob::BlobReader,
    byte_index::verified_grams,
    postgres::{Result, mirror_root},
};
use serde_json::json;
use tokio::{
    sync::Semaphore,
    time::{sleep, timeout},
};

use crate::{
    Writer,
    diagnostics::{self, Level},
    shutdown::Shutdown,
    upstream::TXT_LIMIT,
};

const BATCH: usize = 4096;

pub(crate) async fn run(shutdown: Shutdown) {
    let mut writer = None;
    let reader = Arc::new(Semaphore::new(1));
    loop {
        let work = async {
            if writer.is_none() {
                writer = Some(Writer::connect().await?);
            }
            sweep(
                writer.as_mut().expect("connected writer"),
                &shutdown,
                &reader,
            )
            .await
        };
        let delay = tokio::select! {
            _ = shutdown.cancelled() => return,
            outcome = timeout(Duration::from_secs(45), work) => match outcome {
                Ok(Ok(())) => Duration::from_secs(4),
                _ => {
                    writer = None;
                    diagnostics::event(Level::Warn, "byte_index_worker_retry", || json!({}));
                    Duration::from_secs(15)
                }
            }
        };
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = sleep(delay) => {}
        }
    }
}

async fn sweep(writer: &mut Writer, shutdown: &Shutdown, reader: &Arc<Semaphore>) -> Result<()> {
    if !writer.byte_index_available().await? {
        return Ok(());
    }
    let mirror = BlobReader::open_canonical(&mirror_root())?;
    let pending = writer
        .client
        .query("SELECT * FROM rfc.byte_index_next()", &[])
        .await?;
    for row in pending {
        shutdown.check()?;
        if !build_one(writer, &mirror, reader, row).await? {
            break;
        }
        sleep(Duration::from_millis(250)).await;
    }
    Ok(())
}

async fn build_one(
    writer: &mut Writer,
    mirror: &BlobReader,
    reader: &Arc<Semaphore>,
    row: tokio_postgres::Row,
) -> Result<bool> {
    let generation = GenerationId::new(row.try_get(0)?).ok_or("invalid generation")?;
    let digest = BlobDigest::from_bytes(row.try_get::<_, &[u8]>(1)?.try_into()?);
    let length: i64 = row.try_get(2)?;
    let target = digest.as_bytes().as_slice();
    let grams = if !(0..=TXT_LIMIT as i64).contains(&length) {
        Ok(None)
    } else {
        // Both retirement and garbage collection respect this file lock.
        let permit = reader.clone().acquire_owned().await?;
        let fence = mirror.generation_fence(generation)?;
        let original = mirror.open_blob(digest);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _fence = fence;
            verified_grams(original?, length as u64, digest)
        })
        .await?
    };
    let grams = match grams {
        Ok(Some(grams)) => grams,
        result => {
            writer
                .client
                .query_one(
                    "SELECT rfc.byte_index_defer($1,$2,$3)",
                    &[&target, &length, &result.is_ok()],
                )
                .await?;
            return Ok(true);
        }
    };
    // Stop before taking the staging lock if no durable disk budget is available.
    let tx = writer.client.transaction().await?;
    let count = i32::try_from(grams.len())?;
    let id: Option<i64> = tx
        .query_one(
            "SELECT rfc.byte_index_begin($1,$2,$3)",
            &[&target, &length, &count],
        )
        .await?
        .try_get(0)?;
    let Some(id) = id else {
        tx.rollback().await?;
        return Ok(false);
    };
    for batch in grams.chunks(BATCH) {
        tx.query_one("SELECT rfc.byte_index_append($1,$2)", &[&id, &batch])
            .await?;
    }
    let sealed: bool = tx
        .query_one("SELECT rfc.byte_index_seal($1,$2)", &[&id, &grams])
        .await?
        .try_get(0)?;
    if sealed {
        tx.commit().await?;
    } else {
        tx.rollback().await?;
    }
    Ok(sealed)
}
