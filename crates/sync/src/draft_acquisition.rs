//! Durable, private Internet-Draft acquisition evidence.

pub(crate) mod archive;
pub(crate) mod ledger;
mod source;
mod staging;
mod tracker;
mod xml;

use crate::{
    Writer,
    config::Draft,
    shutdown::Shutdown,
    upstream::{Upstream, now_us},
};
use reqwest::Url;
use rfc_core::{BlobDigest, DraftFormat, DraftRevisionId};
use rfc_storage::postgres::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeMap, os::unix::fs::MetadataExt, time::Duration};
use tokio_postgres::GenericClient;

pub(crate) fn sweep(staging_enabled: bool) -> Result<()> {
    source::sweep()?;
    if !staging_enabled {
        staging::clear_disabled()?;
    }
    Ok(())
}
const DAY_US: i64 = 86_400_000_000;
const TRANSPORT_BUDGET: u64 = 32 * 1024 * 1024;
pub(crate) const PEER_CAPACITY_RESERVE: u64 = source::FILE_LIMIT + 2 * TRANSPORT_BUDGET;
const FILE_FORMATS: [DraftFormat; 2] = [DraftFormat::Txt, DraftFormat::Xml];

#[derive(Serialize, Deserialize)]
struct Window {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    private: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    archive: Option<i64>,
    revisions: Vec<String>,
    https_starts: u8,
    lists: u8,
    https_bytes: u64,
    rsync_bytes: u64,
    cooldown_us: i64,
    opening: Option<BTreeMap<String, source::Entry>>,
    opening_us: Option<i64>,
    closing_us: Option<i64>,
    #[serde(default)]
    closing: Option<String>,
    #[serde(default)]
    inventory_error: Option<String>,
    artifacts: BTreeMap<String, Artifact>,
    tracker: tracker::Tracker,
    result: Option<Value>,
    #[serde(default)]
    stage_approved: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inspection_basis: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct Artifact {
    outcome: String,
    https_status: Option<u16>,
    https_digest: Option<String>,
    rsync_digest: Option<String>,
    observed_us: i64,
    bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    policy: Option<Value>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    staged: bool,
}

impl Artifact {
    fn new(outcome: &str) -> Result<Self> {
        Ok(Self {
            outcome: outcome.to_owned(),
            https_status: None,
            https_digest: None,
            rsync_digest: None,
            observed_us: now_us()?,
            bytes: 0,
            policy: None,
            staged: false,
        })
    }
}

impl Window {
    fn new(revisions: Vec<String>, cooldown_us: i64) -> Self {
        Self {
            private: false,
            archive: None,
            revisions,
            https_starts: 0,
            lists: 0,
            https_bytes: 0,
            rsync_bytes: 0,
            cooldown_us,
            opening: None,
            opening_us: None,
            closing_us: None,
            closing: None,
            inventory_error: None,
            artifacts: BTreeMap::new(),
            tracker: tracker::Tracker::default(),
            result: None,
            stage_approved: false,
            inspection_basis: None,
        }
    }

    fn delay(&mut self, duration: Duration) -> Result<()> {
        let jitter = rfc_mcp_docker::control::jitter(Duration::from_secs(5));
        let delay = duration.saturating_add(jitter);
        self.cooldown_us =
            now_us()?.saturating_add(i64::try_from(delay.as_micros()).unwrap_or(i64::MAX));
        Ok(())
    }
}

async fn save(db: &impl GenericClient, started: i64, window: &Window) -> Result<()> {
    if let Some(target) = window.archive {
        let state = serde_json::to_string(window)?;
        let table = archive::control_table(window.private);
        let changed = db.execute(
            &format!("WITH cooldown AS (
                 UPDATE {table} SET budget=jsonb_set(budget,'{{cooldown_us}}',to_jsonb($4::bigint))
                 WHERE coalesce((budget->>'cooldown_us')::bigint,0)<$4
             )
             UPDATE rfc.draft_archive_runs SET pending=jsonb_build_object('started',$2::bigint,'window',$3::text::jsonb)
             WHERE generation_id=$1 AND pending->>'started'=$2::bigint::text"),
            &[&target,&started,&state,&window.cooldown_us],
        ).await?;
        if changed != 1 {
            return Err("Draft archive checkpoint was replaced".into());
        }
        return Ok(());
    }
    db.execute(
        "UPDATE rfc.draft_acquisition_windows SET state=$2::text::jsonb WHERE started_us=$1",
        &[&started, &serde_json::to_string(window)?],
    )
    .await?;
    Ok(())
}

async fn latest(db: &impl GenericClient) -> Result<Option<(i64, Window)>> {
    db.query_opt("SELECT started_us,state::text FROM rfc.draft_acquisition_windows ORDER BY started_us DESC LIMIT 1", &[])
        .await?.map(|row| Ok((row.try_get(0)?, serde_json::from_str(row.try_get(1)?)?))).transpose()
}

pub(crate) fn check_capacity(accepted: u64, staging: bool) -> Result<()> {
    // One pending peer capture may overlap the privately retained window.
    let spool = source::FILE_LIMIT + if staging { TRANSPORT_BUDGET } else { 0 };
    let mut shared_mirror = 0;
    if staging {
        let root = rfc_storage::postgres::mirror_root();
        let (bytes, inodes, device) = rfc_storage::blob::BlobWriter::available(&root)?;
        if bytes < accepted + TRANSPORT_BUDGET || inodes < 40_016 + 64 {
            return Err(crate::diagnostics::CapacityPressure(
                "Draft staging would reduce the RFC mirror reserve".into(),
            )
            .into());
        }
        if std::fs::metadata(crate::egress::ROOT)?.dev() == device {
            shared_mirror = accepted + TRANSPORT_BUDGET;
        }
    }
    crate::egress::preflight_with(
        accepted,
        spool + shared_mirror,
        if shared_mirror > 0 { 128 } else { 64 },
    )?;
    Ok(())
}

pub(crate) async fn run(
    config: &Draft,
    upstream: &Upstream,
    stop: &Shutdown,
    accepted: Option<u64>,
) -> Result<()> {
    if let Some(budget) = &config.archive {
        return archive::run(config, budget, upstream, stop, accepted, false).await;
    }
    if !upstream.is_fixture() && config.inspection_review_ref.is_none() {
        return Err("official Draft inspection requires a documented review reference".into());
    }
    if let Some(accepted) = accepted {
        check_capacity(accepted, config.stage_approved)?;
    }
    let mut writer = Writer::connect().await?;
    writer
        .client
        .batch_execute(
            "SET synchronous_commit=on; SET statement_timeout='5s'; SET lock_timeout='2s'",
        )
        .await?;
    let mut names = config.sample_revisions.clone();
    names.sort_unstable();
    let revisions = names
        .iter()
        .map(|id| exact(id))
        .collect::<Result<Vec<_>>>()?;
    let scope = filenames(&revisions);
    let inspection_basis = config
        .inspection_review_ref
        .as_ref()
        .map(|reference| {
            rfc_storage::manifest::identity(
                "internet-draft-inspection-basis-v1",
                &(&names, reference),
            )
            .map(|digest| digest.to_string())
        })
        .transpose()?;
    let previous = latest(&writer.client).await?;
    let now = now_us()?;
    let (started, mut window) = match previous {
        Some((started, window)) if now < started.saturating_add(DAY_US) => {
            if window.revisions != names || window.inspection_basis != inspection_basis {
                return Ok(());
            }
            (started, window)
        }
        old => {
            let mut window = Window::new(names, old.map_or(0, |(_, window)| window.cooldown_us));
            window.stage_approved = config.stage_approved;
            window.inspection_basis = inspection_basis;
            writer
                .client
                .execute(
                    "INSERT INTO rfc.draft_acquisition_windows VALUES ($1,$2::text::jsonb)",
                    &[&now, &serde_json::to_string(&window)?],
                )
                .await?;
            writer
                .client
                .execute(
                    "DELETE FROM rfc.draft_acquisition_windows WHERE started_us < $1",
                    &[&now.saturating_sub(30 * DAY_US)],
                )
                .await?;
            (now, window)
        }
    };
    let spool = if config.stage_approved && window.stage_approved {
        Some(staging::Spool::open(started)?)
    } else {
        staging::clear_disabled()?;
        None
    };
    process(
        &mut writer,
        started,
        &mut window,
        &revisions,
        &scope,
        spool.as_ref(),
        upstream,
        stop,
        accepted,
    )
    .await?;
    if let Some(spool) = spool.filter(|_| window.result.is_some()) {
        if let Some(generation) = staging::complete(
            &writer,
            started,
            &window,
            &revisions,
            &spool,
            (stop, accepted),
        )
        .await?
        {
            staging::discard_superseded(&writer, generation, stop).await?;
        }
        spool.clear()?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn process(
    writer: &mut Writer,
    started: i64,
    window: &mut Window,
    revisions: &[DraftRevisionId],
    scope: &BTreeMap<String, String>,
    spool: Option<&staging::Spool>,
    upstream: &Upstream,
    stop: &Shutdown,
    accepted: Option<u64>,
) -> Result<()> {
    while window.result.is_none() && now_us()? < started.saturating_add(DAY_US) {
        stop.check()?;
        if window.archive.is_some() && archive::paused(&writer.client, window.private).await? {
            break;
        }
        if now_us()? < window.cooldown_us {
            break;
        }
        if let Some(accepted) = accepted {
            check_capacity(accepted, spool.is_some())?;
        }
        if let Some(reason) = window.closing.clone() {
            finish(writer, started, window, revisions, &reason).await?;
            break;
        }
        if window.opening.is_none() {
            if window.lists != 0 {
                return finish(
                    writer,
                    started,
                    window,
                    revisions,
                    "opening_inventory_unavailable",
                )
                .await;
            }
            window.lists += 1;
            save(&writer.client, started, window).await?;
            match source::listing(upstream, scope, stop).await {
                Ok(inventory) => {
                    window.opening = Some(inventory);
                    window.opening_us = Some(now_us()?);
                }
                Err(error) if stop.check().is_err() => return Err(error),
                Err(error) => {
                    window.inventory_error = Some(source::inventory_diagnostic(&*error).to_owned());
                    return finish(
                        writer,
                        started,
                        window,
                        revisions,
                        "opening_inventory_unavailable",
                    )
                    .await;
                }
            }
        } else if let Some(url) = window.tracker.url(revisions)? {
            if window.https_starts >= 48 {
                window.tracker.fail("https_request_budget");
            } else {
                window.https_starts += 1;
                save(&writer.client, started, window).await?;
                match source::https(upstream, url.clone(), tracker::BODY_LIMIT, stop).await {
                    Ok(capture) if capture.retry.is_some() => {
                        window.delay(capture.retry.unwrap())?
                    }
                    Ok(capture)
                        if capture.status.is_success() && capture.media == "application/json" =>
                    {
                        window.tracker.accept(&url, &capture.body);
                    }
                    Ok(_) => window.tracker.fail("tracker_status_or_media"),
                    Err(error) if stop.check().is_err() => return Err(error),
                    Err(_) => window.tracker.fail("tracker_transport"),
                }
            }
        } else if let Some((id, format)) = revisions
            .iter()
            .flat_map(|id| FILE_FORMATS.into_iter().map(move |format| (id, format)))
            .find(|(id, format)| !window.artifacts.contains_key(&id.filename(*format)))
        {
            let reused = if let (Some(target), Some(spool)) = (window.archive, spool) {
                archive::reuse(&mut writer.client, target, window, id, format, spool).await?
            } else {
                None
            };
            let artifact = if reused.is_some() {
                reused
            } else {
                acquire(
                    &mut writer.client,
                    (started, spool),
                    window,
                    id,
                    format,
                    upstream,
                    stop,
                )
                .await?
            };
            if let Some(mut artifact) = artifact {
                if inspection_denied(&writer.client, id, window.private).await? {
                    artifact = Artifact::new("restricted")?;
                }
                #[cfg(feature = "phase3-fixtures")]
                if artifact.outcome == "confirmed_fixture_tombstone" {
                    record_fixture_removal(writer, id, &artifact).await?;
                }
                window.artifacts.insert(id.filename(format), artifact);
                save(&writer.client, started, window).await?;
                #[cfg(feature = "phase3-fixtures")]
                if upstream.is_fixture() {
                    rfc_storage::fixture_boundary("draft_acquisition_artifact_committed");
                }
            }
        } else {
            if window.archive.is_some() {
                window.closing_us = Some(now_us()?);
                finish(writer, started, window, revisions, "stable").await?;
                break;
            }
            if window.lists != 1 {
                return finish(
                    writer,
                    started,
                    window,
                    revisions,
                    "closing_inventory_unavailable",
                )
                .await;
            }
            window.lists += 1;
            save(&writer.client, started, window).await?;
            let reason = match source::listing(upstream, scope, stop).await {
                Ok(closing) if Some(&closing) == window.opening.as_ref() => {
                    window.closing_us = Some(now_us()?);
                    "stable"
                }
                Ok(_) => "inventory_drift",
                Err(error) if stop.check().is_err() => return Err(error),
                Err(error) => {
                    window.inventory_error = Some(source::inventory_diagnostic(&*error).to_owned());
                    "closing_inventory_unavailable"
                }
            };
            window.closing = Some(reason.to_owned());
        }
        save(&writer.client, started, window).await?;
    }
    Ok(())
}

fn filenames(revisions: &[DraftRevisionId]) -> BTreeMap<String, String> {
    let mut result = BTreeMap::new();
    for id in revisions {
        for format in FILE_FORMATS {
            let filename = id.filename(format);
            result.insert(format!("{id}.{}", format.extension()), filename.clone());
            result.insert(filename.clone(), filename);
        }
    }
    result
}

async fn acquire(
    db: &mut tokio_postgres::Client,
    staging: (i64, Option<&staging::Spool>),
    window: &mut Window,
    id: &DraftRevisionId,
    format: DraftFormat,
    upstream: &Upstream,
    stop: &Shutdown,
) -> Result<Option<Artifact>> {
    let (started, spool) = staging;
    let filename = id.filename(format);
    let mut artifact = Artifact::new("transport_error")?;
    if inspection_denied(db, id, window.private).await? {
        artifact.outcome = "restricted".into();
        return Ok(Some(artifact));
    }
    let listed = window
        .opening
        .as_ref()
        .and_then(|entries| entries.get(&filename));
    let size = listed.map(|entry| entry.size);
    let bound = size.unwrap_or(source::FILE_LIMIT);
    let remaining =
        (TRANSPORT_BUDGET - window.https_bytes).min(TRANSPORT_BUDGET - window.rsync_bytes);
    if bound == 0 || bound > source::FILE_LIMIT || bound > remaining || window.https_starts >= 48 {
        artifact.outcome = "artifact_budget".into();
        return Ok(Some(artifact));
    }
    window.https_starts += 1;
    window.https_bytes += bound;
    save(db, started, window).await?;
    let url = Url::parse(&format!(
        "https://{}/archive/id/{filename}",
        source::ARCHIVE
    ))?;
    let capture = match source::https(upstream, url, bound, stop).await {
        Ok(capture) => capture,
        Err(error) if stop.check().is_err() => return Err(error),
        Err(_) => return Ok(Some(artifact)),
    };
    window.https_bytes -= bound - capture.body.len() as u64;
    if let Some(retry) = capture.retry {
        window.delay(retry)?;
        return Ok(None);
    }
    artifact.https_status = Some(capture.status.as_u16());
    if size.is_none() {
        artifact.outcome = if matches!(capture.status.as_u16(), 404 | 410) {
            "absent"
        } else {
            "inventory_conflict"
        }
        .into();
        return Ok(Some(artifact));
    }
    if capture.status.as_u16() != 200 || capture.body.len() as u64 != bound {
        artifact.outcome = "archive_conflict".into();
        return Ok(Some(artifact));
    }
    artifact.https_digest = Some(digest(&capture.body));
    if inspection_denied(db, id, window.private).await? {
        return Ok(Some(Artifact::new("restricted")?));
    }
    window.rsync_bytes += bound;
    save(db, started, window).await?;
    let peer = match source::peer(upstream, &filename, bound, stop).await {
        Ok(peer) => peer,
        Err(error) if stop.check().is_err() => return Err(error),
        Err(_) => return Ok(Some(artifact)),
    };
    window.rsync_bytes -= bound - peer.len() as u64;
    artifact.rsync_digest = Some(digest(&peer));
    artifact.bytes = capture.body.len() as u64;
    artifact.outcome = if capture.body != peer {
        "byte_disagreement"
    } else if cfg!(feature = "phase3-fixtures")
        && upstream.is_fixture()
        && peer
            == format!(
                "Synthetic tombstone: Internet-Draft {id} removed from the Public I-D Archive.\n"
            )
            .as_bytes()
    {
        "confirmed_fixture_tombstone"
    } else if suspicious_removal(&peer) {
        "removal_review"
    } else if valid_artifact(id, format, &capture.media, &peer) {
        "verified"
    } else {
        "unexpected_format"
    }
    .into();
    if artifact.outcome == "verified" {
        artifact.policy = window
            .tracker
            .submission(id)
            .map(|submission| {
                crate::draft_policy::proposal(submission.time, submission.stream, format, &peer)
            })
            .transpose()?;
        if let Some(spool) = spool {
            let tx = db.transaction().await?;
            let epoch: i64 = tx
                .query_one(
                    "SELECT rights_epoch FROM rfc.policy_state WHERE singleton",
                    &[],
                )
                .await?
                .try_get(0)?;
            let current: bool = tx
                .query_one("SELECT rfc.draft_response_allowed($1)", &[&epoch])
                .await?
                .try_get(0)?;
            // The window is still provisional. This is private, retention-approved staging.
            if current
                && !inspection_denied(&tx, id, window.private).await?
                && staging::retention(&tx, window, id, format, &artifact)
                    .await?
                    .is_some()
            {
                spool.save(id, format, &peer)?;
                artifact.staged = true;
            }
            tx.commit().await?;
        }
    }
    Ok(Some(artifact))
}

fn digest(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

fn suspicious_removal(bytes: &[u8]) -> bool {
    bytes.len() <= 4096
        && std::str::from_utf8(bytes).is_ok_and(|text| {
            let lower = text.to_ascii_lowercase();
            lower.contains("removed from")
                && (lower.contains("internet-draft") || lower.contains("public i-d archive"))
        })
}

fn valid_artifact(id: &DraftRevisionId, format: DraftFormat, media: &str, bytes: &[u8]) -> bool {
    match format {
        DraftFormat::Txt => {
            let header = &bytes[..bytes.len().min(32 * 1024)];
            let prefix = String::from_utf8_lossy(&header[..header.len().min(256)]);
            media == "text/plain"
                && !bytes.contains(&0)
                && !prefix.trim_start().starts_with('<')
                && header.split(|&b| b == b'\n').take(150).any(|line| {
                    line.trim_ascii()
                        .eq_ignore_ascii_case(id.to_string().as_bytes())
                })
        }
        DraftFormat::Xml => {
            ["application/xml", "text/xml", "application/octet-stream"].contains(&media)
                && xml::valid(bytes, &id.to_string())
        }
    }
}

async fn finish(
    writer: &mut Writer,
    started: i64,
    window: &mut Window,
    revisions: &[DraftRevisionId],
    inventory: &str,
) -> Result<()> {
    let tx = writer.client.transaction().await?;
    crate::policy_cli::fence(&tx).await?;
    let mut incomplete = inventory != "stable" || window.tracker.incomplete;
    let mut coverage = Vec::new();
    if inventory == "stable" {
        for id in revisions {
            if !window.tracker.has_submission(id) {
                incomplete = true;
            }
            for format in FILE_FORMATS {
                let filename = id.filename(format);
                let artifact = window
                    .artifacts
                    .get_mut(&filename)
                    .ok_or("missing selected Draft outcome")?;
                if inspection_denied(&tx, id, window.private).await? {
                    artifact.outcome = "restricted".into();
                } else if artifact.outcome == "verified" {
                    let digest = artifact
                        .https_digest
                        .as_deref()
                        .ok_or("missing compared digest")?;
                    if !accept_digest(&tx, id, format, digest).await? {
                        artifact.outcome = "correction_review".into();
                    }
                }
                if !matches!(
                    artifact.outcome.as_str(),
                    "verified" | "absent" | "restricted"
                ) {
                    incomplete = true;
                }
            }
            coverage.push(
                json!({"revision": id.to_string(), "submission": window.tracker.has_submission(id),
                "txt": window.artifacts[&id.filename(DraftFormat::Txt)].outcome,
                "xml": window.artifacts[&id.filename(DraftFormat::Xml)].outcome}),
            );
        }
    }
    let seal = rfc_storage::manifest::identity(
        "internet-draft-acquisition-window-v1",
        &(
            started,
            &window.revisions,
            &window.opening,
            window.opening_us,
            window.closing_us,
            &window.artifacts,
            &window.tracker.outcomes,
            &window.inspection_basis,
            &coverage,
            inventory,
            incomplete,
        ),
    )?;
    window.result = Some(
        json!({"inventory":inventory,"metadata_scope":if window.archive.is_some() {"archive_batch"} else {"named_sample"},
        "coverage":coverage,"incomplete":incomplete,"selection_seal":seal.to_string()}),
    );
    save(&tx, started, window).await?;
    tx.commit().await?;
    crate::diagnostics::event(
        if incomplete {
            crate::diagnostics::Level::Warn
        } else {
            crate::diagnostics::Level::Info
        },
        "draft_refresh_finished",
        || {
            json!({"window_started_us":started,"incomplete":incomplete,"inventory":inventory,
            "https_starts":window.https_starts,"https_bytes":window.https_bytes,
            "rsync_lists":window.lists,"rsync_bytes":window.rsync_bytes})
        },
    );
    Ok(())
}

async fn accept_digest(
    db: &impl GenericClient,
    id: &DraftRevisionId,
    format: DraftFormat,
    digest: &str,
) -> Result<bool> {
    let name = id.name().as_str();
    let rev = i16::from(id.revision().get());
    let ext = format.extension();
    let prior = db.query_opt(
        "SELECT encode(digest,'hex') FROM rfc.draft_acquisition_baselines WHERE (name,revision,format)=($1,$2,$3)",
        &[&name, &rev, &ext],
    ).await?.map(|row| row.get::<_, String>(0));
    if let Some(prior) = prior
        && prior != digest
        && !db.query_one(
            "SELECT EXISTS (SELECT FROM rfc.draft_correction_approvals WHERE (name,revision,format)=($1,$2,$3)
                AND old_digest=decode($4,'hex') AND new_digest=decode($5,'hex'))",
            &[&name, &rev, &ext, &prior, &digest],
        ).await?.get::<_, bool>(0)
    {
        return Ok(false);
    }
    db.execute(
        "INSERT INTO rfc.draft_acquisition_baselines VALUES ($1,$2,$3,decode($4,'hex'))
         ON CONFLICT (name,revision,format) DO UPDATE SET digest=excluded.digest",
        &[&name, &rev, &ext, &digest],
    )
    .await?;
    Ok(true)
}

async fn inspection_denied(
    db: &impl GenericClient,
    id: &DraftRevisionId,
    private: bool,
) -> Result<bool> {
    use rfc_storage::draft_policy::Operation;
    if private {
        return Ok(private_denied(db, id).await?
            & (Operation::Inspection.mask() | Operation::Retention.mask())
            != 0);
    }
    if db
        .query_one(
            "SELECT to_regclass('rfc.draft_policy_restrictions') IS NOT NULL",
            &[],
        )
        .await?
        .try_get::<_, bool>(0)?
    {
        return Ok(crate::draft_policy::denied(db, id).await?
            & rfc_storage::draft_policy::Operation::Inspection.mask()
            != 0);
    }
    restricted(db, id).await
}

pub(crate) async fn private_denied(db: &impl GenericClient, id: &DraftRevisionId) -> Result<i32> {
    Ok(db
        .query_one(
            "SELECT rfc.private_draft_denied($1,$2)",
            &[&id.name().as_str(), &i16::from(id.revision().get())],
        )
        .await?
        .try_get(0)?)
}

pub(crate) async fn run_private(
    config: &Draft,
    upstream: &Upstream,
    stop: &Shutdown,
    accepted: u64,
) -> Result<()> {
    let limits = config
        .archive
        .as_ref()
        .ok_or("Private Draft archive budget is required")?;
    archive::run(config, limits, upstream, stop, Some(accepted), true).await
}

impl Window {
    fn metadata(&self, id: &DraftRevisionId) -> Option<Value> {
        self.result.as_ref()?;
        self.tracker.metadata(
            id,
            &self.artifacts.get(&id.filename(DraftFormat::Txt))?.outcome,
            &self.artifacts.get(&id.filename(DraftFormat::Xml))?.outcome,
        )
    }
}

impl Window {
    fn policy_observation(&self, started: i64, id: &DraftRevisionId) -> Result<Value> {
        let Some(submission) = self.tracker.submission(id) else {
            return Ok(Value::Null);
        };
        let artifacts: BTreeMap<_, _> = FILE_FORMATS
            .into_iter()
            .filter_map(|format| {
                self.artifacts
                    .get(&id.filename(format))
                    .map(|value| (format.extension(), value))
            })
            .collect();
        Ok(json!({"window":started,"submission":submission,
            "evidence":staging::evidence(id,&submission)?.to_string(),"artifacts":artifacts,
            "metadata":self.metadata(id)}))
    }
}

pub(crate) async fn policy_observation(
    db: &impl GenericClient,
    id: &DraftRevisionId,
) -> Result<Value> {
    let sample = latest(db).await?;
    if db
        .query_one("SELECT max(version)>=20 FROM rfc.schema_migrations", &[])
        .await?
        .try_get::<_, bool>(0)?
        && let Some(row) = db
            .query_opt(
                "SELECT observation::text FROM rfc.draft_archive_work w
             JOIN rfc.draft_archive_runs a USING (generation_id)
             WHERE item=$1 AND observation IS NOT NULL AND observation<>'null'
               AND a.started_us>=$2 ORDER BY a.started_us DESC LIMIT 1",
                &[
                    &id.to_string(),
                    &sample.as_ref().map_or(0, |(started, _)| *started),
                ],
            )
            .await?
    {
        return Ok(serde_json::from_str(row.try_get(0)?)?);
    }
    sample.map_or(Ok(Value::Null), |(started, window)| {
        window.policy_observation(started, id)
    })
}

pub(crate) async fn restricted(db: &impl GenericClient, id: &DraftRevisionId) -> Result<bool> {
    Ok(db.query_one(
        "SELECT CASE WHEN to_regclass('rfc.draft_restrictions') IS NULL THEN false ELSE true END", &[],
    ).await?.get::<_, bool>(0) && db.query_one(
        "SELECT EXISTS (SELECT FROM rfc.draft_restrictions WHERE (name,revision)=($1,$2))",
        &[&id.name().as_str(), &i16::from(id.revision().get())],
    ).await?.get::<_, bool>(0))
}

fn exact(revision: &str) -> Result<DraftRevisionId> {
    DraftRevisionId::new(revision).ok_or_else(|| "expected an exact Draft revision ID".into())
}

/// Run one bounded acquisition window with the same reconciler against disposable fixtures.
#[cfg(feature = "phase3-fixtures")]
pub async fn fixture(revisions: &[String], official: bool) -> Result<()> {
    if revisions.is_empty() || revisions.len() > 8 {
        return Err("fixture requires one to eight revisions".into());
    }
    let lease = crate::egress::Lease::acquire()?;
    let leader = Writer::connect().await?;
    leader.acquire_egress_leader().await?;
    let settings = crate::config::Https::default();
    let upstream = if official {
        Upstream::official(settings)?
    } else {
        Upstream::discovery_fixture(settings)?
    }
    .with_lease(&lease)?;
    run(
        &Draft {
            enabled: true,
            sample_revisions: revisions.to_vec(),
            archive: None,
            stage_approved: !official && std::env::var_os("RFC_DRAFT_FIXTURE_STAGE").is_some(),
            inspection_review_ref: std::env::var("RFC_DRAFT_INSPECTION_REVIEW_REF").ok(),
        },
        &upstream,
        &Shutdown::new(),
        None,
    )
    .await
}

/// Run one archive worker step against the synthetic fixture upstream.
#[cfg(feature = "phase3-fixtures")]
pub async fn fixture_archive() -> Result<()> {
    run_fixture_archive(false).await
}

/// Run one Private archive worker step against the synthetic fixture upstream.
#[cfg(feature = "phase3-fixtures")]
pub async fn fixture_private_archive() -> Result<()> {
    run_fixture_archive(true).await
}

#[cfg(feature = "phase3-fixtures")]
async fn run_fixture_archive(private: bool) -> Result<()> {
    let lease = crate::egress::Lease::acquire()?;
    let leader = Writer::connect().await?;
    leader.acquire_egress_leader().await?;
    let upstream =
        Upstream::discovery_fixture(crate::config::Https::default())?.with_lease(&lease)?;
    let reference = if private {
        "Phase 16 synthetic archive"
    } else {
        "Phase 15 synthetic archive"
    };
    let config = Draft {
        enabled: true,
        inspection_review_ref: Some(reference.into()),
        archive: Some(crate::config::DraftArchive {
            budget_ref: reference.into(),
            daily_https_starts: 480,
            daily_rsync_listings: 12,
            daily_https_bytes: 512 * 1024 * 1024,
            daily_rsync_bytes: 2048 * 1024 * 1024,
            daily_runtime_seconds: 4200,
            projected_storage_bytes: 1024 * 1024,
        }),
        ..Draft::default()
    };
    let stop = Shutdown::new();
    if private {
        run_private(&config, &upstream, &stop, 64 * 1024 * 1024).await
    } else {
        run(&config, &upstream, &stop, None).await
    }
}

#[cfg(feature = "phase3-fixtures")]
async fn record_fixture_removal(
    writer: &mut Writer,
    id: &DraftRevisionId,
    artifact: &Artifact,
) -> Result<()> {
    let tx = writer.client.transaction().await?;
    crate::policy_cli::fence(&tx).await?;
    ledger::verify_journal(&tx).await?;
    let expected = tx
        .query_one(
            "SELECT rights_epoch FROM rfc.policy_state WHERE singleton",
            &[],
        )
        .await?
        .get::<_, i64>(0);
    let reference = format!(
        "fixture:dual-source-tombstone:{}",
        artifact
            .https_digest
            .as_deref()
            .ok_or("missing fixture marker proof")?
    );
    tx.query_one(
        "SELECT rfc.restrict_draft($1,$2,$3,$4)",
        &[
            &id.name().as_str(),
            &i16::from(id.revision().get()),
            &reference,
            &expected,
        ],
    )
    .await?;
    ledger::commit_policy(tx).await?;
    Ok(())
}

pub async fn command(args: &[String]) -> Result<()> {
    let (args, private) = if let [rest @ .., flag, mode] = args
        && flag == "--mode"
        && mode == "private"
    {
        let config = crate::config::SyncConfig::load()?;
        if !config.serves(rfc_core::ServingMode::Private) {
            return Err("Private Draft operations require an enabled Private configuration".into());
        }
        (rest, true)
    } else {
        (args, false)
    };
    if private
        && !matches!(
            args.first().map(String::as_str),
            Some("rollback" | "archive" | "status")
        )
    {
        return Err("expected a Private Draft rollback, status or archive operation".into());
    }
    match args {
        [verb, generation, flag, expected]
            if matches!(verb.as_str(), "publish" | "rollback") && flag == "--expect-sequence" =>
        {
            let generation = rfc_core::GenerationId::new(generation.parse()?)
                .ok_or("invalid Draft generation ID")?;
            let sequence = if private {
                crate::draft::promote_private(&mut Writer::connect().await?, generation,
                    expected.parse()?, true, &Shutdown::new()).await?
            } else {
                crate::draft::promote_reviewed(generation, expected.parse()?, verb == "rollback").await?
            };
            println!("{}", json!({"generation_id":generation.get(),"publication_sequence":sequence}));
        }
        [verb, generation] if verb == "discard" => {
            let generation = rfc_core::GenerationId::new(generation.parse()?)
                .ok_or("invalid Draft generation ID")?;
            crate::maintain_drafts(crate::Maintenance::Discard(generation)).await?;
        }
        [verb] if verb == "gc" => crate::maintain_drafts(crate::Maintenance::Collect).await?,
        [status, json] if status == "status" && json == "--json" => {
            let writer = Writer::connect().await?;
            if private {
                println!("{}", archive::private_status(&writer.client).await?);
                return Ok(());
            }
            let result = latest(&writer.client).await?;
            let mut output = match result {
                Some((started, window)) => {
                    let generation = if window.stage_approved {
                        writer.client.query_opt(
                            "SELECT w.generation_id,g.state FROM rfc.draft_policy_windows w
                             JOIN rfc.draft_generations g ON g.id=w.generation_id WHERE w.started_us=$1",
                            &[&started],
                        ).await?.map(|row| json!({"id":row.get::<_,i64>(0),"state":row.get::<_,String>(1)}))
                    } else { None };
                    json!({"started_us":started,"window":window,"staging":generation})
                }
                None => json!({"window":null}),
            };
            if writer.client.query_one(
                "SELECT max(version)>=20 FROM rfc.schema_migrations",&[],
            ).await?.try_get::<_,bool>(0)? {
                output["archive"] = archive::status(&writer.client).await?;
            }
            println!("{output}");
        }
        [scope, verb] if scope == "archive" && matches!(verb.as_str(),"pause" | "resume") => {
            let writer = Writer::connect().await?;
            let table = archive::control_table(private);
            writer.client.execute(&format!("UPDATE {table} SET paused=$1"),
                &[&(verb == "pause")]).await?;
        }
        [scope, verb, item] if scope == "archive" && verb == "retry" => {
            let item = exact(item)?.to_string();
            let writer = Writer::connect().await?;
            let _coordinator = writer.acquire_coordinator().await?;
            let row = writer.client.query_opt(
                "SELECT w.generation_id FROM rfc.draft_archive_work w
                 JOIN rfc.draft_generations g ON g.id=w.generation_id
                 WHERE w.item=$1 AND g.state='building'
                   AND coalesce(to_jsonb(g)->>'serving_mode','public')=$2 ORDER BY w.generation_id DESC LIMIT 1",
                &[&item,&if private {"private"}else{"public"}],
            ).await?.ok_or("Draft revision is outside the building archive")?;
            writer.client.query_one("SELECT rfc.draft_archive_reset_item($1,$2,true)",
                &[&row.try_get::<_,i64>(0)?,&item]).await?;
        }
        [scope, verb, item, digest, reference] if scope == "archive" && verb == "review-gap" => {
            let digest = BlobDigest::from_hex(digest).ok_or("invalid Draft archive review evidence")?;
            let writer = Writer::connect().await?;
            let table = if private {"rfc.private_draft_archive_reviews"}else{"rfc.draft_archive_reviews"};
            let inserted = writer.client.execute(
                &format!("INSERT INTO {table}
                 SELECT $1,$2::bytea,$3 WHERE EXISTS (SELECT FROM rfc.draft_archive_work w
                    JOIN rfc.draft_generations g ON g.id=w.generation_id
                    WHERE w.item=$1 AND w.outcome->>'review_evidence'=encode($2::bytea,'hex')
                      AND coalesce(to_jsonb(g)->>'serving_mode','public')=$4)
                 ON CONFLICT DO NOTHING"),
                &[&item,&digest.as_bytes().as_slice(),&reference,&if private {"private"}else{"public"}],
            ).await?;
            if inserted == 0 && !writer.client.query_one(
                &format!("SELECT EXISTS (SELECT FROM {table} WHERE item=$1 AND evidence=$2::bytea AND review_ref=$3)"),
                &[&item,&digest.as_bytes().as_slice(),&reference],
            ).await?.try_get::<_,bool>(0)? {
                return Err("Draft archive gap evidence or review reference differs".into());
            }
        }
        [verb, id, reference, expected] if verb == "confirm-removal" => {
            let id = exact(id)?;
            let url = Url::parse(reference)?;
            if url.scheme() != "https" || !matches!(url.host_str(), Some(source::ARCHIVE | source::TRACKER))
                || url.port_or_known_default() != Some(443) || !url.username().is_empty() || url.password().is_some()
            {
                return Err("removal review requires an official HTTPS evidence reference".into());
            }
            let expected: i64 = expected.parse()?;
            let mut writer = Writer::connect().await?;
            let tx = writer.client.transaction().await?;
            tx.batch_execute("SET LOCAL synchronous_commit=on; SET LOCAL statement_timeout='5s'").await?;
            crate::policy_cli::fence(&tx).await?;
            ledger::verify_journal(&tx).await?;
            let epoch = tx.query_one("SELECT rfc.restrict_draft($1,$2,$3,$4)",
                &[&id.name().as_str(), &i16::from(id.revision().get()), &reference, &expected]).await?.get::<_, i64>(0);
            ledger::commit_policy(tx).await?;
            println!("{}", json!({"revision":id.to_string(),"rights_epoch":epoch}));
        }
        [verb, id, format, old, new, reference] if verb == "approve-correction" => {
            let id = exact(id)?;
            if !matches!(format.as_str(), "txt" | "xml") { return Err("expected txt or xml".into()); }
            let old = BlobDigest::from_hex(old).ok_or("invalid old digest")?;
            let new = BlobDigest::from_hex(new).ok_or("invalid new digest")?;
            let writer = Writer::connect().await?;
            writer.client.execute("INSERT INTO rfc.draft_correction_approvals
                VALUES ($1,$2,$3,$4::bytea,$5::bytea,$6) ON CONFLICT DO NOTHING",
                &[&id.name().as_str(), &i16::from(id.revision().get()), &format,
                  &old.as_bytes().as_slice(), &new.as_bytes().as_slice(), &reference]).await?;
        }
        [verb] if verb == "export-ledger" => ledger::export().await?,
        [verb, epoch] if verb == "replay-ledger" => ledger::replay(epoch.parse()?).await?,
        _ => return Err("expected draft status --json, archive pause, archive resume, archive retry REVISION, archive review-gap ITEM EVIDENCE REVIEW-REF, publish or rollback GENERATION --expect-sequence SEQUENCE, discard GENERATION, gc, confirm-removal REVISION OFFICIAL-REF EXPECTED-EPOCH, approve-correction REVISION FORMAT OLD-DIGEST NEW-DIGEST REVIEW-REF, export-ledger, or replay-ledger FINAL-EPOCH".into()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_independent_formats_and_marks_removal_suspicion() {
        let id = exact("draft-example-00").unwrap();
        assert!(valid_artifact(
            &id,
            DraftFormat::Txt,
            "text/plain",
            b" heading\r\n draft-example-00\r\n\x0c"
        ));
        assert!(!valid_artifact(
            &id,
            DraftFormat::Txt,
            "text/plain",
            b"<html>\ndraft-example-00\n"
        ));
        assert!(valid_artifact(
            &id,
            DraftFormat::Xml,
            "text/xml",
            br#"<rfc docName="draft-example-00"/>"#
        ));
        assert!(valid_artifact(
            &id,
            DraftFormat::Xml,
            "text/xml",
            br#"<!DOCTYPE rfc SYSTEM "about:blank"><rfc docName="draft-example-00"/>"#
        ));
        assert!(suspicious_removal(
            b"This Internet-Draft was removed from the Public I-D Archive."
        ));
        assert!(!suspicious_removal(b"This draft is expired."));
    }
}
