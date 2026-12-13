//! A bounded, consistent view of the durable operator records.

use super::Availability;
use crate::{Writer, diagnostics::Diagnostic};
use rfc_storage::postgres::Result;
use serde::Serialize;
use std::{collections::BTreeMap, time::Duration};
use tokio::time::timeout;
use tokio_postgres::{IsolationLevel, Row};

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum JobState {
    Pending,
    Running,
    Succeeded,
    Failed,
}

impl JobState {
    pub fn label(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
        }
    }
}

#[derive(Serialize)]
pub(super) struct Job {
    pub id: i64,
    pub state: JobState,
    pub generation_id: Option<i64>,
    pub retries: i32,
    pub next_attempt_ms: Option<i64>,
    pub started_at_ms: Option<i64>,
    pub finished_at_ms: Option<i64>,
    pub outcome: Option<&'static str>,
    pub diagnostic: Option<Diagnostic>,
}

impl Job {
    fn read(row: Row) -> Result<Self> {
        let state = match row.try_get::<_, &str>("state")? {
            "pending" => JobState::Pending,
            "running" => JobState::Running,
            "succeeded" => JobState::Succeeded,
            "failed" => JobState::Failed,
            _ => return Err("unexpected Sync job state".into()),
        };
        let outcome = match row.try_get::<_, Option<&str>>("outcome")? {
            Some("published") => Some("published"),
            Some("acquisition_deferred") => Some("acquisition_deferred"),
            Some("reconciliation_failed") => Some("reconciliation_failed"),
            _ => None,
        };
        Ok(Self {
            id: row.try_get("id")?,
            state,
            generation_id: row.try_get("generation_id")?,
            retries: row.try_get("retries")?,
            next_attempt_ms: matches!(state, JobState::Pending | JobState::Running)
                .then(|| row.try_get("next_attempt_ms"))
                .transpose()?,
            started_at_ms: row.try_get("started_at_ms")?,
            finished_at_ms: row.try_get("finished_at_ms")?,
            outcome,
            diagnostic: row
                .try_get::<_, Option<&str>>("diagnostic")?
                .and_then(|raw| serde_json::from_str(raw).ok()),
        })
    }
}

#[derive(Serialize)]
pub(super) struct Notification {
    pub publication_sequence: i64,
    pub generation_id: i64,
    pub attempts: i32,
    pub next_attempt_ms: i64,
}

#[derive(Serialize)]
pub(super) struct DraftSnapshot {
    pub generation_id: Option<i64>,
    pub publication_sequence: i64,
    pub public_format_ready: bool,
    pub published_ms: Option<i64>,
    pub latest_window_ms: Option<i64>,
    pub first_window_ms: Option<i64>,
    pub refresh: &'static str,
    pub last_verified_ms: Option<i64>,
    pub next_attempt_ms: Option<i64>,
    pub staged_job: Option<serde_json::Value>,
    pub pending_notifications: Option<i64>,
    pub archive: Option<serde_json::Value>,
}

impl DraftSnapshot {
    pub fn stale(&self, sampled_at_ms: i64) -> bool {
        self.last_verified_ms
            .or(self.first_window_ms)
            .is_some_and(|last| sampled_at_ms.saturating_sub(last) >= 86_400_000)
    }
}

async fn draft_snapshot(tx: &tokio_postgres::Transaction<'_>) -> Result<Option<DraftSnapshot>> {
    let schema: i32 = tx
        .query_one("SELECT max(version) FROM rfc.schema_migrations", &[])
        .await?
        .try_get(0)?;
    if schema < 19 {
        return Ok(None);
    }
    let row = tx.query_one(
        "SELECT a.generation_id,a.publication_sequence,coalesce(g.manifest_format IN (8,9),false),
                (extract(epoch FROM published.committed_at)*1000)::bigint,
                w.started_us/1000,
                CASE WHEN w.started_us IS NULL THEN 'pending'
                     WHEN w.state->'result'->>'incomplete' = 'true' THEN 'incomplete'
                     WHEN w.state->'result'->>'incomplete' = 'false' THEN 'verified'
                     ELSE 'in_progress' END,
                (SELECT coalesce((state->>'closing_us')::bigint,started_us)/1000
                 FROM rfc.draft_acquisition_windows
                 WHERE state->'result'->>'incomplete'='false'
                 ORDER BY started_us DESC LIMIT 1),
                CASE WHEN (w.state->>'cooldown_us')::bigint > 0
                     THEN (w.state->>'cooldown_us')::bigint/1000 END,
                (SELECT jsonb_build_object('generation_id',j.generation_id,'state',j.state)::text
                 FROM rfc.draft_jobs j ORDER BY j.generation_id DESC LIMIT 1),
                (SELECT count(*) FROM rfc.draft_outbox WHERE delivered_at IS NULL),
                (SELECT min(started_us)/1000 FROM rfc.draft_acquisition_windows)
         FROM rfc.draft_active_generation a
         LEFT JOIN rfc.draft_generations g ON g.id=a.generation_id
         LEFT JOIN rfc.draft_outbox published ON published.publication_sequence=a.publication_sequence
         LEFT JOIN LATERAL (
             SELECT started_us,state FROM rfc.draft_acquisition_windows
             ORDER BY started_us DESC LIMIT 1
         ) w ON true", &[],
    ).await?;
    Ok(Some(DraftSnapshot {
        generation_id: row.try_get(0)?,
        publication_sequence: row.try_get(1)?,
        public_format_ready: row.try_get(2)?,
        published_ms: row.try_get(3)?,
        latest_window_ms: row.try_get(4)?,
        first_window_ms: row.try_get(10)?,
        refresh: match row.try_get::<_, &str>(5)? {
            "verified" => "verified",
            "incomplete" => "incomplete",
            "in_progress" => "in_progress",
            _ => "pending",
        },
        last_verified_ms: row.try_get(6)?,
        next_attempt_ms: row.try_get(7)?,
        staged_job: row
            .try_get::<_, Option<&str>>(8)?
            .map(serde_json::from_str)
            .transpose()?,
        pending_notifications: row.try_get(9)?,
        archive: if schema >= 20 {
            Some(crate::draft_acquisition::archive::status(tx).await?)
        } else {
            None
        },
    }))
}

#[derive(Serialize)]
pub(super) struct PrivateRfcSnapshot {
    pub generation_id: Option<i64>,
    pub publication_sequence: i64,
    pub jobs: Vec<Job>,
    pub pending_notifications: i64,
}

#[derive(Serialize)]
pub(super) struct Snapshot {
    pub sampled_at_ms: i64,
    pub active_generation_id: Option<i64>,
    pub publication_sequence: i64,
    pub running_job: Option<Job>,
    pub pending_job: Option<Job>,
    pub last_terminal_job: Option<Job>,
    pub oldest_pending_notification: Option<Notification>,
    pub rights_epoch: i64,
    pub policy_documents: BTreeMap<String, i64>,
    pub draft: Option<DraftSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub private_rfc: Option<PrivateRfcSnapshot>,
}

pub(super) async fn read() -> std::result::Result<Snapshot, Availability> {
    match timeout(Duration::from_secs(12), snapshot()).await {
        Ok(Ok(snapshot)) => Ok(snapshot),
        Ok(Err(_)) => Err(Availability::Unavailable),
        Err(_) => Err(Availability::TimedOut),
    }
}

async fn snapshot() -> Result<Snapshot> {
    let mut writer = Writer::connect().await?;
    let tx = writer
        .client
        .build_transaction()
        .read_only(true)
        .isolation_level(IsolationLevel::RepeatableRead)
        .start()
        .await?;
    let pointer = tx.query_one(
        "SELECT generation_id, publication_sequence, (extract(epoch FROM transaction_timestamp()) * 1000)::bigint,
                EXISTS (SELECT FROM rfc.schema_migrations WHERE version=23)
         FROM rfc.active_generation WHERE singleton", &[],
    ).await?;
    let rows = tx
        .query(
            "WITH jobs AS (
            SELECT *,coalesce(to_jsonb(j)->>'serving_mode','public') AS mode FROM rfc.sync_jobs j
         ), selected AS (
            SELECT id FROM jobs WHERE state IN ('pending', 'running')
            UNION ALL
            (SELECT DISTINCT ON (mode) id FROM jobs
             WHERE state IN ('succeeded', 'failed') ORDER BY mode,id DESC)
         )
         SELECT j.id,j.mode, j.state, j.generation_id, j.retries, j.outcome, j.diagnostic,
            (extract(epoch FROM j.next_attempt_at) * 1000)::bigint AS next_attempt_ms,
            (extract(epoch FROM j.started_at) * 1000)::bigint AS started_at_ms,
            (extract(epoch FROM j.finished_at) * 1000)::bigint AS finished_at_ms
         FROM selected JOIN jobs j USING (id) ORDER BY j.id",
            &[],
        )
        .await?;
    let notification = tx.query_opt(
        "SELECT publication_sequence, generation_id, attempts, (extract(epoch FROM next_attempt_at) * 1000)::bigint
         FROM rfc.notification_outbox WHERE delivery_state = 'pending' ORDER BY publication_sequence LIMIT 1", &[],
    ).await?;
    let epoch = tx
        .query_one(
            "SELECT rights_epoch FROM rfc.policy_state WHERE singleton",
            &[],
        )
        .await?
        .try_get(0)?;
    let active: Option<i64> = pointer.try_get(0)?;
    let policy_documents = tx.query(
        "SELECT effective, count(*) FROM (
            SELECT CASE
                WHEN (coalesce(cap.denied,0) & 4) = 0 AND CASE WHEN jsonb_typeof(sr.evidence->'quotes') = 'array' THEN jsonb_array_length(sr.evidence->'quotes') > 0 ELSE false END THEN 'excerpt_allowed'
                WHEN (coalesce(cap.denied,0) & 1) = 0 AND jsonb_typeof(sr.evidence->'whole') = 'object'
                    THEN CASE WHEN (coalesce(cap.denied,0) & 2) = 0 AND sr.evidence->>'pages' = 'true'
                        THEN 'whole_paginated' ELSE 'whole_only' END
                ELSE 'metadata_only' END AS effective
            FROM rfc.generation_documents m
            LEFT JOIN rfc.source_rights sr ON (sr.generation_id,sr.rfc_id) = (m.generation_id,m.rfc_id)
            LEFT JOIN rfc.source_restrictions cap ON cap.rfc_id=m.rfc_id
            WHERE m.generation_id = $1
        ) counted GROUP BY effective", &[&active],
    ).await?.into_iter().map(|row| Ok((row.try_get(0)?, row.try_get(1)?)))
        .collect::<Result<_>>()?;
    let draft = draft_snapshot(&tx).await?;
    let private_rfc = if pointer.try_get(3)? {
        tx.query_opt(
            "SELECT generation_id,publication_sequence,
                    (SELECT count(*) FROM rfc.private_rfc_outbox WHERE delivered_at IS NULL)
             FROM rfc.private_publication_lanes
             WHERE corpus='rfc' AND enabled",
            &[],
        )
        .await?
        .map(|row| -> Result<_> {
            Ok(PrivateRfcSnapshot {
                generation_id: row.try_get(0)?,
                publication_sequence: row.try_get(1)?,
                jobs: Vec::new(),
                pending_notifications: row.try_get(2)?,
            })
        })
        .transpose()?
    } else {
        None
    };
    tx.commit().await?;

    let mut snapshot = Snapshot {
        sampled_at_ms: pointer.try_get(2)?,
        active_generation_id: pointer.try_get(0)?,
        publication_sequence: pointer.try_get(1)?,
        running_job: None,
        pending_job: None,
        last_terminal_job: None,
        oldest_pending_notification: None,
        rights_epoch: epoch,
        policy_documents,
        draft,
        private_rfc,
    };
    for row in rows {
        let private = row.try_get::<_, &str>("mode")? == "private";
        let job = Job::read(row)?;
        if private {
            if let Some(lane) = &mut snapshot.private_rfc {
                lane.jobs.push(job);
            }
            continue;
        }
        match job.state {
            JobState::Pending => snapshot.pending_job = Some(job),
            JobState::Running => snapshot.running_job = Some(job),
            JobState::Succeeded | JobState::Failed => snapshot.last_terminal_job = Some(job),
        }
    }
    if let Some(notification) = notification {
        snapshot.oldest_pending_notification = Some(Notification {
            publication_sequence: notification.try_get(0)?,
            generation_id: notification.try_get(1)?,
            attempts: notification.try_get(2)?,
            next_attempt_ms: notification.try_get(3)?,
        });
    }
    Ok(snapshot)
}
