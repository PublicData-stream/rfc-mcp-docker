//! Persistent archive queue and daily admission limits for the Draft worker.

use super::{
    DAY_US, TRANSPORT_BUDGET, Window, exact, filenames, process, source, staging, tracker,
};
use crate::{
    Writer,
    config::{Draft, DraftArchive},
    shutdown::Shutdown,
    upstream::{Upstream, now_us},
};
use rfc_core::{BlobDigest, DraftRevisionId, GenerationId};
use rfc_storage::{
    blob::BlobWriter,
    draft::manifest,
    manifest::identity,
    postgres::{Result, mirror_root},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};
use tokio_postgres::GenericClient;

const BATCH_STARTS: u64 = 48;
const BATCH_HTTPS_BYTES: u64 = TRANSPORT_BUDGET + BATCH_STARTS * tracker::BODY_LIMIT;
const BATCH_SECONDS: u64 = 300;
const LISTING_SECONDS: u64 = 180;

type Inventory = BTreeMap<String, source::Entry>;

#[derive(Default, Deserialize, Serialize)]
struct Usage {
    started_us: i64,
    https_starts: u64,
    https_bytes: u64,
    rsync_bytes: u64,
    listings: u64,
    seconds: u64,
    cooldown_us: i64,
}

async fn reserve(
    db: &mut tokio_postgres::Client,
    limits: &DraftArchive,
    listing: bool,
    private: bool,
) -> Result<bool> {
    let tx = db.transaction().await?;
    let table = control_table(private);
    let control = tx
        .query_one(
            &format!("SELECT paused,budget::text FROM {table} FOR UPDATE"),
            &[],
        )
        .await?;
    if control.try_get::<_, bool>(0)? {
        return Ok(false);
    }
    let now = now_us()?;
    let raw: &str = control.try_get(1)?;
    let mut used: Usage = if raw == "{}" {
        Usage::default()
    } else {
        serde_json::from_str(raw)?
    };
    if now < used.cooldown_us {
        return Ok(false);
    }
    if now >= used.started_us.saturating_add(DAY_US) {
        used = Usage {
            started_us: now,
            ..Usage::default()
        };
    }
    if listing {
        used.listings += 1;
        used.rsync_bytes += 128 * 1024 * 1024;
        used.seconds += LISTING_SECONDS;
    } else {
        used.https_starts += BATCH_STARTS;
        used.https_bytes += BATCH_HTTPS_BYTES;
        used.rsync_bytes += TRANSPORT_BUDGET;
        used.seconds += BATCH_SECONDS;
    }
    if used.https_starts > limits.daily_https_starts
        || used.https_bytes > limits.daily_https_bytes
        || used.rsync_bytes > limits.daily_rsync_bytes
        || used.listings > limits.daily_rsync_listings
        || used.seconds > limits.daily_runtime_seconds
    {
        return Ok(false);
    }
    tx.execute(
        &format!("UPDATE {table} SET budget=$1::text::jsonb"),
        &[&serde_json::to_string(&used)?],
    )
    .await?;
    tx.commit().await?;
    Ok(true)
}

fn item_for(filename: &str) -> Option<DraftRevisionId> {
    use rfc_core::DraftFormat;
    let (revision, extension) = filename.rsplit_once('.')?;
    let format = match extension {
        "txt" => DraftFormat::Txt,
        "xml" => DraftFormat::Xml,
        _ => return None,
    };
    let canonical = if filename == "draft-albanna-iana-IPv4-mcast-guidelines-00.txt" {
        "draft-albanna-iana-ipv4-mcast-guidelines-00"
    } else {
        revision
    };
    let id = DraftRevisionId::new(canonical)?;
    // The migration reviewed TXT aliases for the historical punctuation.
    if format == DraftFormat::Xml && id.name().as_str().contains(['.', '_']) {
        return None;
    }
    (id.filename(format) == filename).then_some(id)
}

fn queue(inventory: &Inventory) -> BTreeMap<String, Inventory> {
    let mut items = BTreeMap::<String, Inventory>::new();
    for (filename, entry) in inventory {
        let item = item_for(filename).map_or_else(|| filename.clone(), |id| id.to_string());
        items
            .entry(item)
            .or_default()
            .insert(filename.clone(), entry.clone());
    }
    items
}

async fn install_inventory(
    db: &mut tokio_postgres::Client,
    target: i64,
    inventory: &Inventory,
) -> Result<()> {
    let items = queue(inventory);
    let tx = db.transaction().await?;
    for chunk in items.iter().collect::<Vec<_>>().chunks(256) {
        let rows = chunk
            .iter()
            .map(|(item, files)| {
                let revision = DraftRevisionId::new(item).is_some();
                let evidence = identity("internet-draft-unmapped-filename-v1", &(item, files))?;
                let outcome = (!revision).then(|| {
                    json!({
                        "class":"unmapped_filename", "review_evidence":evidence.to_string()
                    })
                });
                Ok(json!({"item":item,"files":files,"revision":revision,"outcome":outcome}))
            })
            .collect::<Result<Vec<_>>>()?;
        tx.execute(
            "INSERT INTO rfc.draft_archive_work
             SELECT $1,item,files,revision,outcome FROM jsonb_to_recordset($2::text::jsonb)
             AS entries(item text, files jsonb, revision boolean, outcome jsonb)
             ON CONFLICT (generation_id,item) DO UPDATE SET files=EXCLUDED.files,outcome=EXCLUDED.outcome,observation=NULL
             WHERE draft_archive_work.files IS DISTINCT FROM EXCLUDED.files",
            &[&target,&serde_json::to_string(&rows)?],
        ).await?;
    }
    tx.execute(
        "INSERT INTO rfc.draft_archive_work (generation_id,item,files,revision)
         SELECT $1,item,'{}',true FROM rfc.draft_archive_work
         WHERE revision AND generation_id=(
            SELECT a.generation_id FROM rfc.draft_archive_runs a
            JOIN rfc.draft_generations g ON g.id=a.generation_id
            WHERE a.generation_id<$1 AND g.state IN ('published','retained','ready')
              AND g.serving_mode=(SELECT serving_mode FROM rfc.draft_generations WHERE id=$1)
            ORDER BY a.generation_id DESC LIMIT 1
         ) ON CONFLICT DO NOTHING",
        &[&target],
    )
    .await?;
    let seal = identity("internet-draft-archive-inventory-v1", inventory)?;
    tx.execute(
        "UPDATE rfc.draft_archive_runs SET inventory=$2::text::jsonb,inventory_seal=$3::bytea
         WHERE generation_id=$1",
        &[
            &target,
            &serde_json::to_string(inventory)?,
            &seal.as_bytes().as_slice(),
        ],
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

#[derive(Deserialize)]
struct Pending {
    started: i64,
    window: Window,
}

async fn new_run(writer: &mut Writer, basis: BlobDigest, now: i64, private: bool) -> Result<i64> {
    let _coordinator = writer.acquire_coordinator().await?;
    let tx = writer.client.transaction().await?;
    let row = tx
        .query_one(
            if private {
                "SELECT rfc.draft_begin_private(publication_sequence)
                 FROM rfc.private_publication_lanes WHERE corpus='internet_draft' AND enabled"
            } else {
                "SELECT rfc.draft_begin(publication_sequence) FROM rfc.draft_active_generation"
            },
            &[],
        )
        .await?;
    let target = row.try_get::<_, i64>(0)?;
    let empty = identity("internet-draft-archive-inventory-v1", &Inventory::new())?;
    tx.execute("INSERT INTO rfc.draft_archive_runs (generation_id,started_us,inspection_basis,inventory,inventory_seal)
                VALUES ($1,$2,$3::bytea,'{}',$4::bytea)",
               &[&target,&now,&basis.as_bytes().as_slice(),&empty.as_bytes().as_slice()]).await?;
    tx.execute(
        "INSERT INTO rfc.draft_policy_windows VALUES ($1,$2,$3::bytea)",
        &[&target, &now, &basis.as_bytes().as_slice()],
    )
    .await?;
    tx.commit().await?;
    Ok(target)
}

async fn start_batch(
    writer: &mut Writer,
    target: i64,
    limits: &DraftArchive,
    basis: BlobDigest,
    private: bool,
) -> Result<Option<Pending>> {
    let rows = writer
        .client
        .query(
            "SELECT item,files::text FROM rfc.draft_archive_work
         WHERE generation_id=$1 AND revision AND outcome IS NULL ORDER BY item LIMIT 8",
            &[&target],
        )
        .await?;
    if rows.is_empty() || !reserve(&mut writer.client, limits, false, private).await? {
        return Ok(None);
    }
    let mut names = Vec::new();
    let mut entries = Inventory::new();
    for row in rows {
        let files: Inventory = serde_json::from_str(row.try_get(1)?)?;
        // Leave room for the HTTPS absence check of the other format.
        let bytes = files
            .values()
            .map(|entry| entry.size.min(source::FILE_LIMIT))
            .sum::<u64>()
            + (2usize.saturating_sub(files.len()) as u64 * source::FILE_LIMIT);
        if !names.is_empty()
            && bytes
                + entries
                    .values()
                    .map(|entry| entry.size.min(source::FILE_LIMIT))
                    .sum::<u64>()
                + (names.len() * 2 - entries.len()) as u64 * source::FILE_LIMIT
                > TRANSPORT_BUDGET
        {
            break;
        }
        names.push(row.try_get(0)?);
        entries.extend(files);
    }
    let started = now_us()?;
    let mut window = Window::new(names, 0);
    window.private = private;
    window.archive = Some(target);
    window.opening = Some(entries);
    window.opening_us = Some(started);
    window.stage_approved = true;
    window.inspection_basis = Some(basis.to_string());
    writer.client.execute(
        "UPDATE rfc.draft_archive_runs SET pending=jsonb_build_object('started',$2::bigint,'window',$3::text::jsonb)
         WHERE generation_id=$1 AND pending IS NULL",
        &[&target,&started,&serde_json::to_string(&window)?],
    ).await?;
    Ok(Some(Pending { started, window }))
}

async fn record_outcomes(
    writer: &mut Writer,
    target: i64,
    pending: &Pending,
    staged: bool,
) -> Result<()> {
    let window = &pending.window;
    let tx = writer.client.transaction().await?;
    for id in &window.revisions {
        let revision = exact(id)?;
        let metadata = window.metadata(&revision);
        let observation = window.policy_observation(pending.started, &revision)?;
        let metadata_approved = if let Some(facts) = &metadata {
            if window.private {
                tx.query_one(
                    "SELECT EXISTS (SELECT FROM rfc.private_draft_approvals WHERE generation_id=$1 AND name=$2
                        AND revision=$3 AND representation='metadata' AND facts=$4::text::jsonb)",
                    &[&target,&revision.name().as_str(),&i16::from(revision.revision().get()),&facts.to_string()],
                ).await?.try_get(0)?
            } else {
                let digest = crate::draft_policy::metadata_identity(&revision, facts)?;
                tx.query_one(
                    "SELECT EXISTS (SELECT FROM rfc.draft_metadata_members WHERE generation_id=$1 AND approval=$2::bytea)",
                    &[&target,&digest.as_bytes().as_slice()],
                ).await?.try_get(0)?
            }
        } else {
            false
        };
        let retained = if staged {
            tx.query(
                "SELECT format FROM rfc.draft_generation_artifacts
                 WHERE (generation_id,name,revision)=($1,$2,$3)",
                &[
                    &target,
                    &revision.name().as_str(),
                    &i16::from(revision.revision().get()),
                ],
            )
            .await?
            .iter()
            .map(|row| row.try_get::<_, String>(0))
            .collect::<std::result::Result<Vec<_>, _>>()?
        } else {
            Vec::new()
        };
        let formats = super::FILE_FORMATS.map(|format| {
            let artifact = &window.artifacts[&revision.filename(format)];
            json!({"outcome":artifact.outcome,"digest":artifact.https_digest,
                   "retained":retained.iter().any(|stored| stored==format.extension()),"bytes":artifact.bytes})
        });
        let review = !metadata_approved
            || formats.iter().any(|entry| {
                !matches!(entry["outcome"].as_str(), Some("absent" | "restricted"))
                    && entry["retained"] != true
            });
        let class = if review {
            "review_required"
        } else if formats.iter().any(|entry| entry["retained"] == true) {
            "verified"
        } else {
            "metadata_only"
        };
        let outcome = json!({
            "class":class, "metadata":metadata_approved, "txt":formats[0], "xml":formats[1],
            "metadata_coverage":window.tracker.outcomes,
        });
        let review_evidence = identity(
            "internet-draft-archive-coverage-v1",
            &(
                id,
                window.opening.as_ref().map(|entries| {
                    super::FILE_FORMATS.map(|format| entries.get(&revision.filename(format)))
                }),
                &outcome,
            ),
        )?;
        let mut outcome = outcome;
        if review {
            outcome["review_evidence"] = json!(review_evidence.to_string());
        }
        tx.execute(
            "UPDATE rfc.draft_archive_work SET outcome=$3::text::jsonb,observation=$4::text::jsonb WHERE generation_id=$1 AND item=$2",
            &[&target,id,&serde_json::to_string(&outcome)?,&serde_json::to_string(&observation)?],
        ).await?;
    }
    let known = window
        .tracker
        .known_revisions()
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    tx.execute(
        "INSERT INTO rfc.draft_archive_work (generation_id,item,files,revision)
         SELECT $1,item,'{}',true FROM unnest($2::text[]) AS item
         ON CONFLICT DO NOTHING",
        &[&target, &known],
    )
    .await?;
    tx.execute(
        "UPDATE rfc.draft_archive_runs SET pending=NULL WHERE generation_id=$1",
        &[&target],
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

pub(super) async fn run(
    config: &Draft,
    limits: &DraftArchive,
    upstream: &Upstream,
    stop: &Shutdown,
    accepted: Option<u64>,
    private: bool,
) -> Result<()> {
    let reference = config
        .inspection_review_ref
        .as_deref()
        .ok_or("missing archive inspection basis")?;
    if let Some(accepted) = accepted {
        super::check_capacity(accepted, true)?;
    }
    check_storage(limits.projected_storage_bytes)?;
    let basis = identity("internet-draft-archive-inspection-v1", &(reference, limits))?;
    let mut writer = Writer::connect().await?;
    writer
        .client
        .batch_execute(
            "SET synchronous_commit=on; SET statement_timeout='15s'; SET lock_timeout='2s'",
        )
        .await?;
    if paused(&writer.client, private).await? {
        return Ok(());
    }
    if private {
        let tx = writer.client.transaction().await?;
        super::ledger::verify_private_journal(&tx).await?;
        tx.commit().await?;
    }
    let lane = if private {
        "rfc.private_publication_lanes WHERE corpus='internet_draft' AND enabled"
    } else {
        "rfc.draft_active_generation"
    };
    let mode = if private { "private" } else { "public" };
    let latest = writer.client.query_opt(
        &format!("SELECT a.generation_id,a.started_us,a.inspection_basis::bytea,a.inventory='{{}}'::jsonb,a.pending::text,g.state,
                a.closing_us,g.expected_sequence=(SELECT publication_sequence FROM {lane}),g.expected_sequence,
                a.rights_epoch
         FROM rfc.draft_archive_runs a JOIN rfc.draft_generations g ON g.id=a.generation_id
         WHERE g.serving_mode=$1 ORDER BY a.started_us DESC LIMIT 1"),
        &[&mode],
    ).await?;
    let now = now_us()?;
    let (target, empty, mut pending) = if let Some(row) = latest.as_ref()
        && row.try_get::<_, &str>(5)? == "building"
        && row.try_get::<_, bool>(7)?
        && row.try_get::<_, &[u8]>(2)? == basis.as_bytes()
    {
        (
            row.try_get(0)?,
            row.try_get(3)?,
            row.try_get::<_, Option<&str>>(4)?
                .map(serde_json::from_str::<Pending>)
                .transpose()?,
        )
    } else {
        if let Some(row) = latest {
            let last: i64 = row.try_get(1)?;
            let ready = row.try_get::<_, &str>(5)? == "ready"
                && row
                    .try_get::<_, Option<i64>>(6)?
                    .is_some_and(|closing| now < closing.saturating_add(DAY_US));
            if private
                && ready
                && row.try_get::<_, bool>(7)?
                && row.try_get::<_, &[u8]>(2)? == basis.as_bytes()
            {
                let safety: i64 = writer
                    .client
                    .query_one("SELECT safety_epoch FROM rfc.private_safety_state", &[])
                    .await?
                    .try_get(0)?;
                if row.try_get::<_, Option<i64>>(9)? == Some(safety) {
                    let generation = GenerationId::new(row.try_get(0)?)
                        .ok_or("invalid Private Draft generation")?;
                    crate::draft::promote_private(
                        &mut writer,
                        generation,
                        row.try_get(8)?,
                        false,
                        stop,
                    )
                    .await?;
                    return Ok(());
                }
            }
            let interval = DAY_US;
            #[cfg(feature = "phase6-fixtures")]
            let interval = if private && crate::daemon::acquisition_fixture() {
                match std::env::var("RFC_PHASE6_PRIVATE_ARCHIVE_INTERVAL_SECS") {
                    Ok(value) => {
                        let seconds: i64 = value.parse()?;
                        if !(1..=DAY_US / 1_000_000).contains(&seconds) {
                            return Err("invalid fixture Private archive interval".into());
                        }
                        seconds * 1_000_000
                    }
                    Err(std::env::VarError::NotPresent) => interval,
                    Err(error) => return Err(error.into()),
                }
            } else {
                interval
            };
            if now < last.saturating_add(interval) {
                return Ok(());
            }
            if !private && ready {
                return Ok(());
            }
            if row.try_get::<_, &str>(5)? == "building" {
                let id: i64 = row.try_get(0)?;
                let _coordinator = writer.acquire_coordinator().await?;
                writer
                    .client
                    .query_one("SELECT rfc.draft_fail($1)", &[&id])
                    .await?;
            }
        }
        (new_run(&mut writer, basis, now, private).await?, true, None)
    };
    if empty {
        if reserve(&mut writer.client, limits, true, private).await? {
            let inventory = source::archive_listing(upstream, stop).await?;
            if inventory.is_empty() {
                return Err("Draft archive inventory contains no entries".into());
            }
            install_inventory(&mut writer.client, target, &inventory).await?;
        }
        return Ok(());
    }
    if pending.as_ref().is_some_and(|batch| {
        now >= batch
            .started
            .saturating_add((BATCH_SECONDS as i64) * 1_000_000)
            && batch.window.result.is_none()
    }) {
        writer
            .client
            .execute(
                "UPDATE rfc.draft_archive_runs SET pending=NULL WHERE generation_id=$1",
                &[&target],
            )
            .await?;
        return Ok(());
    }
    if pending.is_none() {
        pending = start_batch(&mut writer, target, limits, basis, private).await?;
    }
    if let Some(mut batch) = pending {
        let revisions = batch
            .window
            .revisions
            .iter()
            .map(|revision| exact(revision))
            .collect::<Result<Vec<_>>>()?;
        let scope = filenames(&revisions);
        if batch.window.private != private {
            return Err("Draft checkpoint belongs to a different serving mode".into());
        }
        let spool = staging::Spool::open_for(batch.started, private)?;
        let remaining = batch
            .started
            .saturating_add((BATCH_SECONDS as i64) * 1_000_000)
            .saturating_sub(now_us()?)
            .max(0) as u64;
        let deadline = tokio::time::Instant::now() + Duration::from_micros(remaining);
        if batch.window.result.is_none() {
            stop.until(
                deadline,
                process(
                    &mut writer,
                    batch.started,
                    &mut batch.window,
                    &revisions,
                    &scope,
                    Some(&spool),
                    upstream,
                    stop,
                    accepted,
                ),
            )
            .await?;
        }
        if batch.window.result.is_some() {
            let staged = staging::complete(
                &writer,
                batch.started,
                &batch.window,
                &revisions,
                &spool,
                (stop, accepted),
            )
            .await?
            .is_some();
            record_outcomes(&mut writer, target, &batch, staged).await?;
            spool.clear()?;
        }
        return Ok(());
    }
    let opening: Inventory = serde_json::from_str(
        writer
            .client
            .query_one(
                "SELECT inventory::text FROM rfc.draft_archive_runs WHERE generation_id=$1",
                &[&target],
            )
            .await?
            .try_get(0)?,
    )?;
    finish(writer, target, &opening, limits, upstream, stop, private).await
}

fn check_storage(projected: u64) -> Result<()> {
    use std::os::unix::ffi::OsStrExt;
    for path in [mirror_root(), std::path::PathBuf::from(crate::egress::ROOT)] {
        let path = std::ffi::CString::new(path.as_os_str().as_bytes())?;
        let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
        // The buffer is initialized by the successful statvfs call.
        if unsafe { libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let stat = unsafe { stat.assume_init() };
        if u128::from(stat.f_bavail) * u128::from(stat.f_frsize)
            < u128::from(stat.f_blocks) * u128::from(stat.f_frsize) / 4 + u128::from(projected)
        {
            return Err(crate::diagnostics::CapacityPressure(
                "Draft archive would consume the projected disk reserve".into(),
            )
            .into());
        }
    }
    Ok(())
}

async fn finish(
    mut writer: Writer,
    target: i64,
    opening: &Inventory,
    limits: &DraftArchive,
    upstream: &Upstream,
    stop: &Shutdown,
    private: bool,
) -> Result<()> {
    // A durable denial can arrive while the candidate is still accumulating.
    // Remove its affected batch before recomputing rights at the new epoch.
    let denied = writer
        .client
        .query_opt(
            if private {
                "SELECT name || '-' || lpad(revision::text,2,'0') FROM rfc.private_draft_approvals
                 WHERE generation_id=$1 AND (rfc.private_draft_denied(name,revision) &
                    CASE WHEN representation='metadata' THEN 64 WHEN indexes IS NULL THEN 48 ELSE 56 END)<>0
                 LIMIT 1"
            } else {"SELECT name || '-' || lpad(revision::text,2,'0') FROM (
            SELECT name,revision,operations FROM rfc.draft_policy_members WHERE generation_id=$1
            UNION ALL SELECT name,revision,64 FROM rfc.draft_metadata_members WHERE generation_id=$1
         ) members WHERE (operations & rfc.draft_denied(name,revision))<>0 LIMIT 1"},
            &[&target],
        )
        .await?;
    if let Some(denied) = denied {
        let item: &str = denied.try_get(0)?;
        let _coordinator = writer.acquire_coordinator().await?;
        writer
            .client
            .query_one(
                "SELECT rfc.draft_archive_reset_item($1,$2,true)",
                &[&target, &item],
            )
            .await?;
        return Ok(());
    }
    let summary = writer
        .client
        .query_one(
            if private {
                "SELECT rfc.draft_archive_summary($1)::text,safety_epoch FROM rfc.private_safety_state"
            } else {
                "SELECT rfc.draft_archive_summary($1)::text,rights_epoch FROM rfc.policy_state"
            },
            &[&target],
        )
        .await?;
    let Some(summary_json) = summary.try_get::<_, Option<&str>>(0)? else {
        return Ok(());
    };
    let epoch: i64 = summary.try_get(1)?;
    let after: i64 = writer
        .client
        .query_one(
            "SELECT verified_after FROM rfc.draft_archive_runs WHERE generation_id=$1",
            &[&target],
        )
        .await?
        .try_get(0)?;
    if let Some(verified) = verify_page(&writer.client, target, after, stop).await? {
        writer.client.execute(
            "UPDATE rfc.draft_archive_runs SET verified_after=$3 WHERE generation_id=$1 AND verified_after=$2",
            &[&target,&after,&verified],
        ).await?;
        if writer.client.query_one(
            "SELECT EXISTS (SELECT FROM rfc.draft_archive_batches WHERE generation_id=$1 AND started_us>$2)",
            &[&target,&verified],
        ).await?.try_get::<_,bool>(0)? {
            return Ok(());
        }
    }
    if !reserve(&mut writer.client, limits, true, private).await? {
        return Ok(());
    }
    let closing = source::archive_listing(upstream, stop).await?;
    if closing != *opening {
        reconcile(&mut writer, target, opening, &closing, stop).await?;
        return Ok(());
    }
    let closed = now_us()?;
    let generation = GenerationId::new(target).ok_or("invalid Draft archive generation")?;
    let _coordinator = writer.acquire_coordinator().await?;
    let tx = writer.client.transaction().await?;
    tx.execute(
        "UPDATE rfc.draft_archive_runs SET closing_us=$2,rights_epoch=$3,summary=$4::text::jsonb
                WHERE generation_id=$1",
        &[&target, &closed, &epoch, &summary_json],
    )
    .await?;
    let root = manifest(&tx, generation).await?;
    BlobWriter::open(&mirror_root())?.prepare_generation_fence(generation)?;
    tx.query_one(
        "SELECT rfc.draft_archive_seal($1,$2,$3)",
        &[&target, &root.bytes, &root.digest.as_bytes().as_slice()],
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

async fn reconcile(
    writer: &mut Writer,
    target: i64,
    opening: &Inventory,
    closing: &Inventory,
    stop: &Shutdown,
) -> Result<()> {
    if closing.is_empty() {
        return Err("closing Draft archive inventory contains no entries".into());
    }
    let before = queue(opening);
    let after = queue(closing);
    let observed = before
        .keys()
        .chain(after.keys())
        .collect::<std::collections::BTreeSet<_>>();
    for item in observed {
        stop.check()?;
        if before.get(item) != after.get(item) {
            let _coordinator = writer.acquire_coordinator().await?;
            writer
                .client
                .query_one(
                    "SELECT rfc.draft_archive_reset_item($1,$2,$3)",
                    &[&target, item, &after.contains_key(item)],
                )
                .await?;
        }
    }
    install_inventory(&mut writer.client, target, closing).await
}

pub(crate) async fn verify_originals(
    db: &impl GenericClient,
    target: i64,
    stop: &Shutdown,
) -> Result<()> {
    let mut after = 0;
    while let Some(verified) = verify_page(db, target, after, stop).await? {
        after = verified;
    }
    Ok(())
}

async fn verify_page(
    db: &impl GenericClient,
    target: i64,
    after: i64,
    stop: &Shutdown,
) -> Result<Option<i64>> {
    stop.check()?;
    let rows = db
        .query(
            "SELECT started_us,receipt=rfc.draft_archive_batch_digest($1,members,selection),
            rfc.draft_archive_batch_originals($1,members)::text
            FROM rfc.draft_archive_batches WHERE generation_id=$1 AND started_us>$2
            ORDER BY started_us LIMIT 16",
            &[&target, &after],
        )
        .await?;
    if rows.is_empty() {
        return Ok(None);
    }
    let mirror = rfc_storage::blob::BlobReader::open_canonical(&mirror_root())?;
    let mut verified = after;
    for row in rows {
        stop.check()?;
        if !row.try_get::<_, bool>(1)? {
            return Err("Draft archive batch differs from its receipt".into());
        }
        let originals: Vec<(String, i64, bool)> = serde_json::from_str(row.try_get(2)?)?;
        for (digest, length, registered) in originals {
            stop.check()?;
            let digest = BlobDigest::from_hex(&digest).ok_or("invalid archive original digest")?;
            if !registered {
                return Err("Draft archive original has no verified blob record".into());
            }
            mirror.verify_blob(digest, length)?;
        }
        verified = row.try_get(0)?;
    }
    Ok(Some(verified))
}

pub(super) fn control_table(private: bool) -> &'static str {
    if private {
        "rfc.private_draft_archive_control"
    } else {
        "rfc.draft_archive_control"
    }
}

pub(super) async fn paused(db: &impl GenericClient, private: bool) -> Result<bool> {
    let table = control_table(private);
    Ok(db
        .query_one(&format!("SELECT paused FROM {table}"), &[])
        .await?
        .try_get(0)?)
}

pub(super) async fn reuse(
    db: &mut tokio_postgres::Client,
    target: i64,
    window: &Window,
    id: &DraftRevisionId,
    format: rfc_core::DraftFormat,
    spool: &staging::Spool,
) -> Result<Option<super::Artifact>> {
    use std::io::Read;
    let filename = id.filename(format);
    let Some(entry) = window
        .opening
        .as_ref()
        .and_then(|inventory| inventory.get(&filename))
    else {
        return Ok(None);
    };
    if super::inspection_denied(db, id, window.private).await? || entry.size > source::FILE_LIMIT {
        return Ok(None);
    }
    let row = db
        .query_opt(
            "SELECT encode(a.digest,'hex'),a.byte_length,h.observed_us
         FROM rfc.draft_generations g
         JOIN rfc.draft_archive_runs run ON run.generation_id=g.id
         JOIN rfc.draft_archive_work w ON w.generation_id=g.id AND w.item=$2
         JOIN rfc.draft_generation_artifacts m ON m.generation_id=w.generation_id
           AND (m.name,m.revision,m.format)=($3,$4,$5)
         JOIN rfc.draft_artifact_versions a ON a.identity=m.artifact
         JOIN rfc.draft_source_proofs p ON p.identity=m.source_proof
         JOIN rfc.draft_observations h ON h.identity=p.https_observation AND h.digest=a.digest
         JOIN rfc.draft_observations r ON r.identity=p.rsync_observation AND r.digest=a.digest
         WHERE g.id<>$1 AND g.state IN ('ready','published','retained')
           AND g.serving_mode=(SELECT serving_mode FROM rfc.draft_generations WHERE id=$1)
           AND w.files->$6=$7::text::jsonb
         ORDER BY run.started_us DESC LIMIT 1",
            &[
                &target,
                &id.to_string(),
                &id.name().as_str(),
                &i16::from(id.revision().get()),
                &format.extension(),
                &filename,
                &serde_json::to_string(entry)?,
            ],
        )
        .await?;
    let Some(row) = row else { return Ok(None) };
    let mut observation = super::Artifact::new("verified")?;
    observation.bytes = u64::try_from(row.try_get::<_, i64>(1)?)?;
    if observation.bytes != entry.size {
        return Ok(None);
    }
    let digest: String = row.try_get(0)?;
    let expected = BlobDigest::from_hex(&digest).ok_or("invalid archived digest")?;
    observation.https_digest = Some(digest.clone());
    observation.rsync_digest = Some(digest);
    observation.observed_us = row.try_get(2)?;
    let tx = db.transaction().await?;
    crate::policy_cli::fence(&tx).await?;
    if super::inspection_denied(&tx, id, window.private).await?
        || staging::retention(&tx, window, id, format, &observation)
            .await?
            .is_none()
    {
        return Ok(None);
    }
    let reader = rfc_storage::blob::BlobReader::open_canonical(&mirror_root())?;
    let mut bytes = Vec::new();
    reader
        .open_blob(expected)?
        .take(entry.size + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 != entry.size || BlobDigest::hash(&bytes) != expected {
        return Ok(None);
    }
    spool.save(id, format, &bytes)?;
    tx.commit().await?;
    observation.staged = true;
    Ok(Some(observation))
}

pub(crate) async fn status(db: &impl GenericClient) -> Result<Value> {
    let row = db
        .query_one("SELECT rfc.draft_archive_status()::text", &[])
        .await?;
    Ok(serde_json::from_str(row.try_get(0)?)?)
}

pub(crate) async fn private_status(db: &impl GenericClient) -> Result<Value> {
    let row = db.query_one(
        "WITH latest AS (
            SELECT g.id,g.state FROM rfc.draft_generations g JOIN rfc.draft_archive_runs r ON r.generation_id=g.id
            WHERE g.serving_mode='private' ORDER BY r.started_us DESC LIMIT 1
         )
         SELECT jsonb_build_object('serving_mode','private','generation_id',lane.generation_id,
            'publication_sequence',lane.publication_sequence,'paused',control.paused,'budget',control.budget,
            'pending_notifications',(SELECT count(*) FROM rfc.private_draft_outbox WHERE delivered_at IS NULL),
            'candidate_generation_id',latest.id,'candidate_state',latest.state,
            'backlog',(SELECT count(*) FROM rfc.draft_archive_work WHERE generation_id=latest.id AND outcome IS NULL),
            'review_items',coalesce((SELECT jsonb_agg(to_jsonb(gap) ORDER BY item) FROM (
                SELECT item,outcome->>'review_evidence' AS evidence FROM rfc.draft_archive_work w
                WHERE generation_id=latest.id AND outcome ? 'review_evidence' AND NOT EXISTS (
                    SELECT FROM rfc.private_draft_archive_reviews r WHERE r.item=w.item
                      AND encode(r.evidence,'hex')=w.outcome->>'review_evidence'
                ) ORDER BY item LIMIT 128
            ) gap),'[]'::jsonb))::text
         FROM rfc.private_publication_lanes lane CROSS JOIN rfc.private_draft_archive_control control
         LEFT JOIN latest ON true WHERE lane.corpus='internet_draft'",
        &[],
    ).await?;
    Ok(serde_json::from_str(row.try_get(0)?)?)
}

#[cfg(test)]
mod tests {
    use super::item_for;

    #[test]
    fn archive_admits_only_exact_reviewed_historical_filenames() {
        for filename in [
            "draft-example-00.xml",
            "draft-albanna-iana-IPv4-mcast-guidelines-00.txt",
            "draft-bradner-1240.his-00.txt",
        ] {
            assert!(item_for(filename).is_some(), "{filename}");
        }
        for filename in [
            "draft-albanna-iana-ipv4-mcast-guidelines-00.txt",
            "draft-bradner-1240.his-00.xml",
            "draft-bradner-1240.his-01.txt",
            "draft-../x-00.txt",
            "draft-EXAMPLE-00.txt",
        ] {
            assert!(item_for(filename).is_none(), "{filename}");
        }
    }
}
