//! Durable, private Internet-Draft acquisition evidence.

mod ledger;
mod source;
mod tracker;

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
use std::{collections::BTreeMap, time::Duration};
use tokio_postgres::GenericClient;

pub(crate) use source::sweep;
const DAY_US: i64 = 86_400_000_000;
const TRANSPORT_BUDGET: u64 = 32 * 1024 * 1024;
const FILE_FORMATS: [DraftFormat; 2] = [DraftFormat::Txt, DraftFormat::Xml];

#[derive(Serialize, Deserialize)]
struct Window {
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
}

#[derive(Serialize, Deserialize)]
struct Artifact {
    outcome: String,
    https_status: Option<u16>,
    https_digest: Option<String>,
    rsync_digest: Option<String>,
    observed_us: i64,
    bytes: u64,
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
        })
    }
}

impl Window {
    fn new(revisions: Vec<String>, cooldown_us: i64) -> Self {
        Self {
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

pub(crate) async fn run(config: &Draft, upstream: &Upstream, stop: &Shutdown) -> Result<()> {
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
    let previous = latest(&writer.client).await?;
    let now = now_us()?;
    let (started, mut window) = match previous {
        Some((started, window)) if now < started.saturating_add(DAY_US) => {
            if window.result.is_some() || window.revisions != names {
                return Ok(());
            }
            (started, window)
        }
        old => {
            let window = Window::new(names, old.map_or(0, |(_, window)| window.cooldown_us));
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
    while window.result.is_none() && now_us()? < started.saturating_add(DAY_US) {
        stop.check()?;
        if now_us()? < window.cooldown_us {
            break;
        }
        if let Some(reason) = window.closing.clone() {
            return finish(&mut writer, started, &mut window, &revisions, &reason).await;
        }
        if window.opening.is_none() {
            if window.lists != 0 {
                return finish(
                    &mut writer,
                    started,
                    &mut window,
                    &revisions,
                    "opening_inventory_unavailable",
                )
                .await;
            }
            window.lists += 1;
            save(&writer.client, started, &window).await?;
            match source::listing(upstream, &scope, stop).await {
                Ok(inventory) => {
                    window.opening = Some(inventory);
                    window.opening_us = Some(now_us()?);
                }
                Err(error) if stop.check().is_err() => return Err(error),
                Err(error) => {
                    window.inventory_error = Some(source::inventory_diagnostic(&*error).to_owned());
                    return finish(
                        &mut writer,
                        started,
                        &mut window,
                        &revisions,
                        "opening_inventory_unavailable",
                    )
                    .await;
                }
            }
        } else if let Some((id, format)) = revisions
            .iter()
            .flat_map(|id| FILE_FORMATS.into_iter().map(move |format| (id, format)))
            .find(|(id, format)| !window.artifacts.contains_key(&id.filename(*format)))
        {
            let artifact = acquire(
                &writer.client,
                started,
                &mut window,
                id,
                format,
                upstream,
                stop,
            )
            .await?;
            if let Some(mut artifact) = artifact {
                if restricted(&writer.client, id).await? {
                    artifact = Artifact::new("restricted")?;
                }
                #[cfg(feature = "phase3-fixtures")]
                if artifact.outcome == "confirmed_fixture_tombstone" {
                    record_fixture_removal(&mut writer, id, &artifact).await?;
                }
                window.artifacts.insert(id.filename(format), artifact);
                save(&writer.client, started, &window).await?;
                #[cfg(feature = "phase3-fixtures")]
                if upstream.is_fixture() {
                    rfc_storage::fixture_boundary("draft_acquisition_artifact_committed");
                }
            }
        } else if let Some(url) = window.tracker.url(&revisions)? {
            if window.https_starts >= 48 {
                window.tracker.fail("https_request_budget");
            } else {
                window.https_starts += 1;
                save(&writer.client, started, &window).await?;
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
        } else {
            if window.lists != 1 {
                return finish(
                    &mut writer,
                    started,
                    &mut window,
                    &revisions,
                    "closing_inventory_unavailable",
                )
                .await;
            }
            window.lists += 1;
            save(&writer.client, started, &window).await?;
            let reason = match source::listing(upstream, &scope, stop).await {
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
        save(&writer.client, started, &window).await?;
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
    db: &impl GenericClient,
    started: i64,
    window: &mut Window,
    id: &DraftRevisionId,
    format: DraftFormat,
    upstream: &Upstream,
    stop: &Shutdown,
) -> Result<Option<Artifact>> {
    let filename = id.filename(format);
    let mut artifact = Artifact::new("transport_error")?;
    if restricted(db, id).await? {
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
    if restricted(db, id).await? {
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
                && crate::xml::parse(bytes, source::FILE_LIMIT as usize, 200_000).is_ok_and(|doc| {
                    let root = doc.root_element();
                    root.has_tag_name("rfc")
                        && root
                            .attribute("docName")
                            .is_some_and(|name| name == id.to_string())
                        && !root.descendants().any(|node| {
                            node.has_tag_name(("http://www.w3.org/2001/XInclude", "include"))
                        })
                })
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
                if restricted(&tx, id).await? {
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
            &coverage,
            inventory,
            incomplete,
        ),
    )?;
    window.result = Some(
        json!({"inventory":inventory,"metadata_scope":"named_sample",
        "coverage":coverage,"incomplete":incomplete,"selection_seal":seal.to_string()}),
    );
    save(&tx, started, window).await?;
    tx.commit().await?;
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
        },
        &upstream,
        &Shutdown::new(),
    )
    .await
}

#[cfg(feature = "phase3-fixtures")]
async fn record_fixture_removal(
    writer: &mut Writer,
    id: &DraftRevisionId,
    artifact: &Artifact,
) -> Result<()> {
    let tx = writer.client.transaction().await?;
    crate::policy_cli::fence(&tx).await?;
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
    tx.commit().await?;
    Ok(())
}

pub async fn command(args: &[String]) -> Result<()> {
    match args {
        [status, json] if status == "status" && json == "--json" => {
            let writer = Writer::connect().await?;
            let result = latest(&writer.client).await?;
            println!("{}", match result {
                Some((started, window)) => json!({"started_us":started,"window":window}),
                None => json!({"window":null}),
            });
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
            let epoch = tx.query_one("SELECT rfc.restrict_draft($1,$2,$3,$4)",
                &[&id.name().as_str(), &i16::from(id.revision().get()), &reference, &expected]).await?.get::<_, i64>(0);
            tx.commit().await?;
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
        _ => return Err("expected draft status --json, draft confirm-removal REVISION OFFICIAL-REF EXPECTED-EPOCH, or draft approve-correction REVISION FORMAT OLD-DIGEST NEW-DIGEST REVIEW-REF, draft export-ledger, or draft replay-ledger FINAL-EPOCH".into()),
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
        assert!(!valid_artifact(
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
