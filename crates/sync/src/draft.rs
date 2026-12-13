//! Private candidate construction and sequence-checked Draft publication.

use crate::{Writer, register_blob, shutdown::Shutdown};
use rfc_core::{
    BlobDigest, Coverage, DraftFormat, DraftName, DraftRevisionId, GenerationId, RfcNumber,
};
use rfc_storage::{
    blob::{BlobWriter, DurableBlob},
    draft::{DraftManifest, manifest},
    manifest::identity,
    postgres::{Result, mirror_root},
};
use std::collections::{BTreeMap, BTreeSet};
use tokio_postgres::GenericClient;

const DURABLE_WRITE: &str =
    "SET LOCAL synchronous_commit = on; SET LOCAL statement_timeout = '120s'";
const QUARANTINE_HOURS: i32 = 24;
const MAX_BATCH_REVISIONS: usize = 8;
const MAX_TRANSPORT_BYTES: usize = 32 * 1024 * 1024;

pub struct Evidence<'a> {
    pub locator: &'a str,
    pub observed_us: i64,
}

#[derive(Clone, Copy)]
pub enum ArchiveState {
    Unknown,
    Available,
    Absent,
    Removed,
}

impl ArchiveState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Available => "available",
            Self::Absent => "absent",
            Self::Removed => "removed",
        }
    }
}

#[derive(Default)]
pub struct Lifecycle {
    pub latest_known: Option<bool>,
    pub active: Option<bool>,
    pub superseded: Option<bool>,
    pub replaced: Option<bool>,
    pub withdrawn: Option<bool>,
    pub published_as_rfc: Option<bool>,
}

pub struct Revision<'a> {
    pub id: DraftRevisionId,
    pub series_tracker: Evidence<'a>,
    pub tracker: Evidence<'a>,
    pub submission: Option<(i64, Evidence<'a>)>,
    pub lifecycle: Lifecycle,
    pub archive: ArchiveState,
    pub archive_evidence: Option<Evidence<'a>>,
    pub artifacts: Vec<Artifact<'a>>,
}

pub struct Artifact<'a> {
    pub format: DraftFormat,
    pub https: &'a [u8],
    pub rsync: &'a [u8],
    pub observed_us: i64,
    pub expires_us: i64,
    pub rights_evidence: Evidence<'a>,
    pub correction: Option<(BlobDigest, Evidence<'a>)>,
}

pub enum Endpoint<'a> {
    Series(&'a DraftName),
    Revision(&'a DraftRevisionId),
    Rfc(RfcNumber),
    Unparsed(&'a str),
}

pub enum LinkKind {
    Replaces,
    Succeeds,
    PublishedAs,
    Normative,
    Informative,
    Unclassified,
}

impl LinkKind {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Replaces => "replaces",
            Self::Succeeds => "succeeds",
            Self::PublishedAs => "published-as",
            Self::Normative => "normative",
            Self::Informative => "informative",
            Self::Unclassified => "unclassified",
        }
    }
}

pub struct Link<'a> {
    pub source: &'a DraftName,
    pub source_revision: Option<&'a DraftRevisionId>,
    pub kind: LinkKind,
    pub target: Endpoint<'a>,
    pub resolved: bool,
    pub evidence: Evidence<'a>,
}

pub struct Candidate<'a> {
    pub expected_sequence: i64,
    pub inventory: Evidence<'a>,
    pub coverage: Coverage,
    pub revisions: Vec<Revision<'a>>,
    pub links: Vec<Link<'a>>,
}

/// Stage a bounded, privately authorized batch. The callers own upstream
/// observation and rights assessment. Phase 10 calls this only from fixtures.
pub async fn stage(candidate: Candidate<'_>) -> Result<GenerationId> {
    stage_inner(candidate, None, &Shutdown::new()).await
}

pub(crate) struct ReviewedWindow {
    pub private: bool,
    pub archive: Option<i64>,
    pub started: i64,
    pub selection: BlobDigest,
    pub approvals: BTreeMap<String, (Option<BlobDigest>, Option<serde_json::Value>)>,
    pub metadata: BTreeMap<DraftRevisionId, serde_json::Value>,
}

pub(crate) async fn stage_reviewed(
    candidate: Candidate<'_>,
    window: ReviewedWindow,
    stop: &Shutdown,
    accepted: Option<u64>,
) -> Result<GenerationId> {
    stop.until(
        tokio::time::Instant::now() + std::time::Duration::from_secs(15),
        async {
            if let Some(accepted) = accepted {
                crate::draft_acquisition::check_capacity(accepted, true)?;
            }
            stage_inner(candidate, Some(window), stop).await
        },
    )
    .await
}

async fn stage_inner(
    candidate: Candidate<'_>,
    reviewed: Option<ReviewedWindow>,
    stop: &Shutdown,
) -> Result<GenerationId> {
    if !(1..=MAX_BATCH_REVISIONS).contains(&candidate.revisions.len())
        || candidate
            .revisions
            .iter()
            .any(|revision| revision.artifacts.len() > 2)
    {
        return Err("Draft staging batch exceeds revision or format bounds".into());
    }
    let artifacts = candidate
        .revisions
        .iter()
        .flat_map(|revision| &revision.artifacts);
    let (https, rsync) = artifacts.fold((0usize, 0usize), |(https, rsync), artifact| {
        (
            https.saturating_add(artifact.https.len()),
            rsync.saturating_add(artifact.rsync.len()),
        )
    });
    if https.max(rsync) > MAX_TRANSPORT_BYTES {
        return Err("Draft staging batch exceeds byte limits".into());
    }
    let mut writer = Writer::connect().await?;
    let _coordinator = writer.acquire_coordinator().await?;
    let mirror = BlobWriter::open(&mirror_root())?;
    let tx = writer.client.transaction().await?;
    tx.batch_execute(if reviewed.is_some() {
        "SET LOCAL synchronous_commit = on; SET LOCAL statement_timeout = '5s'; SET LOCAL lock_timeout = '2s'"
    } else {
        DURABLE_WRITE
    }).await?;
    if tx
        .query_one(
            "SELECT to_regclass('rfc.draft_restrictions') IS NOT NULL",
            &[],
        )
        .await?
        .get::<_, bool>(0)
    {
        crate::policy_cli::fence(&tx).await?;
    }
    let archive = reviewed.as_ref().and_then(|window| window.archive);
    let private = reviewed.as_ref().is_some_and(|window| window.private);
    if let Some(window) = &reviewed
        && archive.is_none()
        && let Some(row) = tx.query_opt(
            "SELECT generation_id FROM rfc.draft_policy_windows WHERE started_us=$1 AND selection_seal=$2::bytea",
            &[&window.started, &window.selection.as_bytes().as_slice()],
        ).await?
    {
        return GenerationId::new(row.try_get(0)?).ok_or_else(|| "invalid ready Draft generation ID".into());
    }
    for revision in &candidate.revisions {
        if !revision.artifacts.is_empty()
            && crate::draft_acquisition::restricted(&tx, &revision.id).await?
        {
            return Err("restricted Draft originals cannot be staged".into());
        }
    }
    let generation: i64 = if let Some(target) = archive {
        let window = reviewed.as_ref().ok_or("missing archive batch")?;
        let lane = if private {
            "SELECT publication_sequence FROM rfc.private_publication_lanes WHERE corpus='internet_draft' AND enabled"
        } else {
            "SELECT publication_sequence FROM rfc.draft_active_generation"
        };
        let row = tx
            .query_one(
                &format!(
                    "SELECT g.state,b.selection::bytea FROM rfc.draft_generations g
             JOIN rfc.draft_archive_runs a ON a.generation_id=g.id
             JOIN ({lane}) active ON active.publication_sequence=g.expected_sequence
             LEFT JOIN rfc.draft_archive_batches b ON b.generation_id=g.id AND b.started_us=$2
             WHERE g.id=$1 AND a.pending->>'started'=$2::bigint::text
               AND coalesce(to_jsonb(g)->>'serving_mode','public')=$3"
                ),
                &[
                    &target,
                    &window.started,
                    &if private { "private" } else { "public" },
                ],
            )
            .await?;
        if let Some(selection) = row.try_get::<_, Option<&[u8]>>(1)? {
            if selection != window.selection.as_bytes() {
                return Err("Draft archive batch identity changed after commit".into());
            }
            return GenerationId::new(target)
                .ok_or_else(|| "invalid Draft archive generation ID".into());
        }
        if row.try_get::<_, &str>(0)? != "building" {
            return Err("Draft archive is not building".into());
        }
        target
    } else {
        tx.query_one(
            "SELECT rfc.draft_begin($1)",
            &[&candidate.expected_sequence],
        )
        .await?
        .try_get(0)?
    };
    if let Some(window) = &reviewed
        && archive.is_none()
    {
        tx.execute(
            "INSERT INTO rfc.draft_policy_windows VALUES ($1,$2,$3::bytea)",
            &[
                &generation,
                &window.started,
                &window.selection.as_bytes().as_slice(),
            ],
        )
        .await?;
    }
    if archive.is_none() {
        let inventory = record_observation(&tx, "archive", &candidate.inventory, None).await?;
        tx.execute(
            "INSERT INTO rfc.draft_coverage (generation_id, facet, coverage, evidence)
         VALUES ($1,'inventory',$2::text,$3::bytea)",
            &[
                &generation,
                &candidate.coverage.as_str(),
                &inventory.as_bytes().as_slice(),
            ],
        )
        .await?;
    }
    let metadata_supported = reviewed.is_some()
        && tx
            .query_one(
                "SELECT to_regclass('rfc.draft_metadata_approvals') IS NOT NULL",
                &[],
            )
            .await?
            .try_get::<_, bool>(0)?;
    let mut admitted = BTreeSet::new();
    let mut incomplete = false;
    for revision in candidate.revisions {
        stop.check()?;
        if !admitted.insert(revision.id.clone()) {
            return Err("Draft candidate contains a duplicate revision".into());
        }
        write_revision(&tx, generation, &revision).await?;
        if metadata_supported
            && let Some(facts) = reviewed
                .as_ref()
                .and_then(|window| window.metadata.get(&revision.id))
        {
            if private {
                if crate::draft_acquisition::private_denied(&tx, &revision.id).await? & 64 == 0 {
                    tx.query_one("SELECT rfc.record_private_draft_approval($1,$2,$3,'metadata',$4::text::jsonb,NULL)",
                        &[&generation,&revision.id.name().as_str(),&i16::from(revision.id.revision().get()),&facts.to_string()]).await?;
                }
            } else {
                let identity = crate::draft_policy::metadata_identity(&revision.id, facts)?;
                tx.execute(
                    "INSERT INTO rfc.draft_metadata_members
                SELECT $1,a.name,a.revision,a.identity FROM rfc.draft_metadata_approvals a
                WHERE a.identity=$2::bytea AND a.facts=$3::text::jsonb
                  AND (rfc.draft_denied(a.name,a.revision) & 64)=0",
                    &[
                        &generation,
                        &identity.as_bytes().as_slice(),
                        &facts.to_string(),
                    ],
                )
                .await?;
            }
        }
        for artifact in revision.artifacts {
            stop.check()?;
            let format = artifact.format.extension();
            let member = reviewed
                .as_ref()
                .map(|window| {
                    window
                        .approvals
                        .get(&revision.id.filename(artifact.format))
                        .ok_or("missing reviewed Draft member")
                })
                .transpose()?;
            let reviewed_member = if let Some((Some(approval), indexes)) = member {
                use rfc_storage::draft_policy::Operation;
                let deny = crate::draft_policy::denied(&tx, &revision.id).await?;
                let operations = Operation::Retention.mask()
                    | if indexes.is_some() {
                        Operation::InternalSearch.mask()
                    } else {
                        0
                    };
                if deny & operations != 0 || artifact.https != artifact.rsync {
                    return Err("reviewed Draft member is restricted or disagrees".into());
                }
                let digest = BlobDigest::hash(artifact.https);
                let approved: i32 = tx.query_opt("SELECT operations FROM rfc.draft_policy_approvals
                    WHERE identity=$1::bytea AND name=$2 AND revision=$3 AND format=$4 AND digest=$5::bytea
                    AND (operations & $6)=$6",
                    &[&approval.as_bytes().as_slice(), &revision.id.name().as_str(),
                      &i16::from(revision.id.revision().get()), &format, &digest.as_bytes().as_slice(),
                      &operations]).await?.ok_or("reviewed Draft member approval was not verified")?.try_get(0)?;
                Some((approval, indexes, approved & !deny))
            } else {
                None
            };
            if !write_artifact(
                &tx,
                &mirror,
                generation,
                &revision.id,
                artifact,
                reviewed.is_some(),
            )
            .await?
            {
                if reviewed.is_some() {
                    return Err("reviewed Draft source unexpectedly needs correction review".into());
                }
                incomplete = true;
            } else if private {
                let (_, indexes) = member.ok_or("missing Private Draft member")?;
                let indexes = indexes.as_ref().map(serde_json::to_string).transpose()?;
                tx.query_one(
                    "SELECT rfc.record_private_draft_approval($1,$2,$3,$4,NULL,$5::text::jsonb)",
                    &[
                        &generation,
                        &revision.id.name().as_str(),
                        &i16::from(revision.id.revision().get()),
                        &format,
                        &indexes,
                    ],
                )
                .await?;
            } else if let Some((approval, indexes, operations)) = reviewed_member {
                let indexes = indexes.as_ref().map(serde_json::to_string).transpose()?;
                tx.execute("INSERT INTO rfc.draft_policy_members VALUES ($1,$2,$3,$4,$5::bytea,$6,$7::text::jsonb)",
                    &[&generation, &revision.id.name().as_str(), &i16::from(revision.id.revision().get()),
                      &format, &approval.as_bytes().as_slice(), &operations, &indexes]).await?;
            }
        }
    }
    if incomplete {
        tx.query_one("SELECT rfc.draft_fail($1)", &[&generation])
            .await?;
        tx.commit().await?;
        return Err("Draft candidate has quarantined archive evidence".into());
    }
    for link in candidate.links {
        write_link(&tx, generation, link).await?;
    }
    stop.check()?;
    let generation_id = GenerationId::new(generation).ok_or("invalid Draft generation ID")?;
    if archive.is_some() {
        let window = reviewed.as_ref().ok_or("missing archive batch")?;
        let members = admitted.iter().map(ToString::to_string).collect::<Vec<_>>();
        tx.execute(
            "INSERT INTO rfc.draft_archive_batches (generation_id,started_us,members,receipt,selection)
             VALUES ($1,$2,$3,rfc.draft_archive_batch_digest($1,$3,$4),$4)",
            &[&generation,&window.started,&members,&window.selection.as_bytes().as_slice()],
        ).await?;
        tx.commit().await?;
        return Ok(generation_id);
    }
    mirror.prepare_generation_fence(generation_id)?;
    let seal = manifest(&tx, generation_id).await?;
    tx.query_one(
        "SELECT rfc.draft_seal($1,$2,$3)",
        &[&generation, &seal.bytes, &seal.digest.as_bytes().as_slice()],
    )
    .await?;
    tx.commit().await?;
    Ok(generation_id)
}

async fn record_observation(
    db: &impl GenericClient,
    kind: &str,
    evidence: &Evidence<'_>,
    blob: Option<DurableBlob>,
) -> Result<BlobDigest> {
    let digest = blob.map(DurableBlob::digest);
    let byte_length = blob.map(DurableBlob::byte_length);
    let id = identity(
        "internet-draft-observation-v1",
        &(
            kind,
            evidence.locator,
            evidence.observed_us,
            digest.map(|value| value.to_string()),
            byte_length,
        ),
    )?;
    db.execute(
        "INSERT INTO rfc.draft_observations (identity,kind,locator,observed_us,digest,byte_length)
         VALUES ($1::bytea,$2,$3,$4,$5::bytea,$6::bigint) ON CONFLICT DO NOTHING",
        &[
            &id.as_bytes().as_slice(),
            &kind,
            &evidence.locator,
            &evidence.observed_us,
            &digest.as_ref().map(|value| value.as_bytes().as_slice()),
            &byte_length,
        ],
    )
    .await?;
    Ok(id)
}

async fn write_revision(
    db: &impl GenericClient,
    generation: i64,
    revision: &Revision<'_>,
) -> Result<()> {
    let name = revision.id.name().as_str();
    let number = i16::from(revision.id.revision().get());
    let series_tracker = record_observation(db, "tracker", &revision.series_tracker, None).await?;
    let tracker = record_observation(db, "tracker", &revision.tracker, None).await?;
    let (submitted_us, submission) = match &revision.submission {
        Some((date, evidence)) if *date > 0 => (
            Some(*date),
            Some(record_observation(db, "tracker", evidence, None).await?),
        ),
        Some(_) => return Err("Draft submission date is invalid".into()),
        None => (None, None),
    };
    let archive = match &revision.archive_evidence {
        Some(evidence) => Some(record_observation(db, "archive", evidence, None).await?),
        None => None,
    };
    db.execute(
        "INSERT INTO rfc.draft_series VALUES ($1) ON CONFLICT DO NOTHING",
        &[&name],
    )
    .await?;
    db.execute(
        "INSERT INTO rfc.draft_revisions VALUES ($1,$2) ON CONFLICT DO NOTHING",
        &[&name, &number],
    )
    .await?;
    db.execute(
        "INSERT INTO rfc.draft_generation_series VALUES ($1,$2,$3::bytea) ON CONFLICT DO NOTHING",
        &[&generation, &name, &series_tracker.as_bytes().as_slice()],
    )
    .await?;
    db.query_one(
        "SELECT 1 FROM rfc.draft_generation_series WHERE generation_id=$1 AND name=$2 AND tracker_observation=$3::bytea",
        &[&generation, &name, &series_tracker.as_bytes().as_slice()],
    ).await?;
    let facts = &revision.lifecycle;
    db.execute(
        "INSERT INTO rfc.draft_generation_revisions
         VALUES ($1,$2,$3,$4,$5::bytea,$6::bytea,$7,$8,$9,$10,$11,$12,$13,$14::bytea)",
        &[
            &generation,
            &name,
            &number,
            &submitted_us,
            &submission.as_ref().map(|value| value.as_bytes().as_slice()),
            &tracker.as_bytes().as_slice(),
            &facts.latest_known,
            &facts.active,
            &facts.superseded,
            &facts.replaced,
            &facts.withdrawn,
            &facts.published_as_rfc,
            &revision.archive.as_str(),
            &archive.as_ref().map(|value| value.as_bytes().as_slice()),
        ],
    )
    .await?;
    Ok(())
}

async fn write_artifact(
    db: &impl GenericClient,
    mirror: &BlobWriter,
    generation: i64,
    revision: &DraftRevisionId,
    artifact: Artifact<'_>,
    require_review: bool,
) -> Result<bool> {
    let name = revision.name().as_str();
    let number = i16::from(revision.revision().get());
    let format = artifact.format.extension();
    let max_bytes = match artifact.format {
        DraftFormat::Txt => 8 * 1024 * 1024,
        DraftFormat::Xml => 16 * 1024 * 1024,
    };
    if [artifact.https, artifact.rsync]
        .iter()
        .any(|bytes| bytes.is_empty() || bytes.len() as u64 > max_bytes)
    {
        return Err("Draft source artifact is outside byte limits".into());
    }
    let prior = db
        .query_opt(
            "SELECT a.identity::bytea,a.digest::bytea FROM rfc.draft_generation_artifacts m
         JOIN rfc.draft_generations g ON g.id=m.generation_id
         JOIN rfc.draft_artifact_versions a ON a.identity=m.artifact
         WHERE m.name=$1 AND m.revision=$2 AND m.format=$3 AND g.state IN ('published','retained')
         ORDER BY g.last_publication_sequence DESC LIMIT 1",
            &[&name, &number, &format],
        )
        .await?;
    let old_digest = prior.as_ref().map(|row| read_digest(row, 1)).transpose()?;
    let digest = BlobDigest::hash(artifact.https);
    let changed = old_digest.is_some_and(|previous| previous != digest);
    let needs_review = artifact.https != artifact.rsync
        || (changed
            && !artifact
                .correction
                .as_ref()
                .is_some_and(|(prior, _)| Some(*prior) == old_digest));
    if require_review && needs_review {
        return Ok(false);
    }
    let https_blob = mirror.install(artifact.https, max_bytes)?.blob();
    let rsync_blob = if artifact.https == artifact.rsync {
        https_blob
    } else {
        mirror.install(artifact.rsync, max_bytes)?.blob()
    };
    register_blob(db, https_blob).await?;
    if rsync_blob.digest() != https_blob.digest() {
        register_blob(db, rsync_blob).await?;
    }
    let filename = revision.filename(artifact.format);
    let https = record_observation(
        db,
        "https",
        &Evidence {
            locator: &format!("https://www.ietf.org/archive/id/{filename}"),
            observed_us: artifact.observed_us,
        },
        Some(https_blob),
    )
    .await?;
    let rsync = record_observation(
        db,
        "rsync",
        &Evidence {
            locator: &format!("rsync://rsync.ietf.org/id-archive/{filename}"),
            observed_us: artifact.observed_us,
        },
        Some(rsync_blob),
    )
    .await?;
    if needs_review {
        for observation in [https, rsync] {
            let pin = identity(
                "internet-draft-quarantine-v1",
                &(revision.to_string(), format, observation.to_string()),
            )?;
            db.execute(
                "INSERT INTO rfc.draft_checkpoints (identity,name,revision,format,kind,observation,expires_at)
                 VALUES ($1::bytea,$2,$3,$4,'quarantine',$5::bytea,clock_timestamp()+make_interval(hours=>$6))
                 ON CONFLICT DO NOTHING",
                &[&pin.as_bytes().as_slice(), &name, &number, &format,
                  &observation.as_bytes().as_slice(), &QUARANTINE_HOURS],
            ).await?;
        }
        return Ok(false);
    }

    let length = https_blob.byte_length();
    let version = identity(
        "internet-draft-artifact-v1",
        &(revision.to_string(), format, digest.to_string(), length),
    )?;
    db.execute(
        "INSERT INTO rfc.draft_artifact_versions VALUES ($1::bytea,$2,$3,$4,$5::bytea,$6::bigint)
         ON CONFLICT DO NOTHING",
        &[
            &version.as_bytes().as_slice(),
            &name,
            &number,
            &format,
            &digest.as_bytes().as_slice(),
            &length,
        ],
    )
    .await?;
    if let (Some(previous), Some((prior_digest, evidence))) =
        (prior.filter(|_| changed), artifact.correction)
    {
        let prior_version = read_digest(&previous, 0)?;
        let observation = record_observation(db, "archive", &evidence, None).await?;
        db.execute(
            "INSERT INTO rfc.draft_corrections VALUES
             ($1,$2,$3,$4,$5::bytea,$6::bytea,$7::bytea,$8::bytea,$9::bytea)",
            &[
                &generation,
                &name,
                &number,
                &format,
                &prior_version.as_bytes().as_slice(),
                &prior_digest.as_bytes().as_slice(),
                &version.as_bytes().as_slice(),
                &digest.as_bytes().as_slice(),
                &observation.as_bytes().as_slice(),
            ],
        )
        .await?;
    }
    let proof = identity(
        "internet-draft-proof-v1",
        &(
            version.to_string(),
            https.to_string(),
            rsync.to_string(),
            artifact.expires_us,
        ),
    )?;
    db.execute(
        "INSERT INTO rfc.draft_source_proofs VALUES ($1::bytea,$2::bytea,$3::bytea,$4::bytea,$5) ON CONFLICT DO NOTHING",
        &[&proof.as_bytes().as_slice(), &version.as_bytes().as_slice(), &https.as_bytes().as_slice(),
          &rsync.as_bytes().as_slice(), &artifact.expires_us],
    ).await?;
    let rights = record_observation(db, "rights", &artifact.rights_evidence, None).await?;
    let receipt = identity(
        "internet-draft-rights-v1",
        &(version.to_string(), rights.to_string(), "unresolved"),
    )?;
    db.execute(
        "INSERT INTO rfc.draft_rights_receipts (identity,artifact,evidence,decision,byte_length)
         VALUES ($1::bytea,$2::bytea,$3::bytea,'unresolved',$4::bigint) ON CONFLICT DO NOTHING",
        &[
            &receipt.as_bytes().as_slice(),
            &version.as_bytes().as_slice(),
            &rights.as_bytes().as_slice(),
            &length,
        ],
    )
    .await?;
    db.execute(
        "INSERT INTO rfc.draft_generation_artifacts VALUES ($1,$2,$3,$4,$5::bytea,$6::bytea,$7::bytea)",
        &[&generation, &name, &number, &format, &version.as_bytes().as_slice(),
          &proof.as_bytes().as_slice(), &receipt.as_bytes().as_slice()],
    ).await?;
    Ok(true)
}

async fn write_link(db: &impl GenericClient, generation: i64, link: Link<'_>) -> Result<()> {
    let source = link.source.as_str();
    let source_revision = match link.source_revision {
        Some(revision) if revision.name() == link.source => {
            Some(i16::from(revision.revision().get()))
        }
        Some(_) => return Err("Draft edge source does not own its revision".into()),
        None => None,
    };
    let (target_kind, name, revision, rfc, label) = match link.target {
        Endpoint::Series(name) => ("series", Some(name.as_str()), None, None, None),
        Endpoint::Revision(id) => (
            "revision",
            Some(id.name().as_str()),
            Some(i16::from(id.revision().get())),
            None,
            None,
        ),
        Endpoint::Rfc(number) => ("rfc", None, None, Some(i32::try_from(number.get())?), None),
        Endpoint::Unparsed(label) => ("unparsed", None, None, None, Some(label)),
    };
    let kind = link.kind.as_str();
    let evidence = record_observation(db, "tracker", &link.evidence, None).await?;
    let edge = identity(
        "internet-draft-link-v1",
        &(
            source,
            source_revision,
            kind,
            target_kind,
            name,
            revision,
            rfc,
            label,
            evidence.to_string(),
        ),
    )?;
    db.execute(
        "INSERT INTO rfc.draft_relationships (generation_id,identity,source_name,source_revision,kind,
            target_kind,target_name,target_revision,target_rfc,target_label,resolved,evidence)
         VALUES ($1,$2::bytea,$3,$4,$5,$6,$7,$8,$9::integer,$10,$11,$12::bytea)",
        &[&generation, &edge.as_bytes().as_slice(), &source, &source_revision, &kind,
          &target_kind, &name, &revision, &rfc, &label, &link.resolved, &evidence.as_bytes().as_slice()],
    ).await?;
    Ok(())
}

fn read_digest(row: &tokio_postgres::Row, column: usize) -> Result<BlobDigest> {
    Ok(BlobDigest::from_bytes(
        row.try_get::<_, &[u8]>(column)?.try_into()?,
    ))
}

pub async fn promote(generation: GenerationId, expected: i64, rollback: bool) -> Result<i64> {
    promote_inner(generation, expected, rollback, false).await
}

pub(crate) async fn promote_reviewed(
    generation: GenerationId,
    expected: i64,
    rollback: bool,
) -> Result<i64> {
    promote_inner(generation, expected, rollback, true).await
}

async fn promote_inner(
    generation: GenerationId,
    expected: i64,
    rollback: bool,
    reviewed: bool,
) -> Result<i64> {
    let sequence = expected
        .checked_add(1)
        .filter(|_| expected >= 0)
        .ok_or("invalid Draft publication sequence")?;
    let id = i64::try_from(generation.get())?;
    let action = if rollback { "rollback" } else { "publish" };
    let event = identity("internet-draft-publication-v1", &(sequence, id, action))?;
    let mut writer = Writer::connect().await?;
    let archive = writer
        .client
        .query_opt(
            "SELECT manifest_format=9 FROM rfc.draft_generations WHERE id=$1",
            &[&id],
        )
        .await?
        .map(|row| row.try_get::<_, Option<bool>>(0))
        .transpose()?
        .flatten()
        .unwrap_or(false);
    if archive {
        crate::draft_acquisition::archive::verify_originals(&writer.client, id, &Shutdown::new())
            .await?;
    }
    let _coordinator = writer.acquire_coordinator().await?;
    let tx = writer.client.transaction().await?;
    tx.batch_execute(DURABLE_WRITE).await?;
    let pointer: i64 = tx
        .query_one(
            "SELECT publication_sequence FROM rfc.draft_active_generation",
            &[],
        )
        .await?
        .try_get(0)?;
    if pointer != expected {
        let committed = tx.query_opt(
            "SELECT publication_sequence FROM rfc.draft_outbox
             WHERE publication_sequence=$1 AND event_identity=$2::bytea AND generation_id=$3 AND action=$4",
            &[&sequence, &event.as_bytes().as_slice(), &id, &action],
        ).await?;
        return committed
            .map(|row| row.try_get(0))
            .transpose()?
            .ok_or_else(|| "Draft publication sequence conflict".into());
    }
    let mirror = BlobWriter::open(&mirror_root())?;
    if reviewed
        && !archive
        && !tx
            .query_one(
                "SELECT EXISTS (SELECT FROM rfc.draft_policy_windows WHERE generation_id=$1)",
                &[&id],
            )
            .await?
            .try_get::<_, bool>(0)?
    {
        return Err("Draft generation lacks a reviewed staging window".into());
    }
    let stored = DraftManifest::verify_stored(&tx, generation).await?;
    if !archive {
        stored.verify_originals(&tx, &mirror).await?;
    }
    mirror.verify_generation_fence(generation)?;
    crate::projection::prepare_generation(
        &tx,
        &mirror,
        rfc_core::ServingMode::Public,
        crate::projection::Corpus::Draft,
        generation,
    )
    .await?;
    let assigned = tx
        .query_one(
            "SELECT rfc.draft_promote($1,$2,$3,$4,$5)",
            &[
                &id,
                &expected,
                &rollback,
                &stored.digest.as_bytes().as_slice(),
                &event.as_bytes().as_slice(),
            ],
        )
        .await?
        .try_get(0)?;
    rfc_storage::fixture_boundary("before_draft_publication_commit");
    tx.commit().await?;
    rfc_storage::fixture_boundary("after_draft_publication_commit");
    Ok(assigned)
}

pub(crate) async fn promote_private(
    writer: &mut Writer,
    generation: GenerationId,
    expected: i64,
    rollback: bool,
    stop: &Shutdown,
) -> Result<i64> {
    let id = i64::try_from(generation.get())?;
    let _coordinator = writer.acquire_coordinator().await?;
    let stored = DraftManifest::verify_stored(&writer.client, generation).await?;
    crate::draft_acquisition::archive::verify_originals(&writer.client, id, stop).await?;
    let tx = writer.client.transaction().await?;
    tx.batch_execute(DURABLE_WRITE).await?;
    crate::draft_acquisition::ledger::verify_private_journal(&tx).await?;
    let mirror = BlobWriter::open(&mirror_root())?;
    mirror.verify_generation_fence(generation)?;
    crate::projection::prepare_generation(
        &tx,
        &mirror,
        rfc_core::ServingMode::Private,
        crate::projection::Corpus::Draft,
        generation,
    )
    .await?;
    stop.check()?;
    let sequence = tx
        .query_one(
            "SELECT rfc.draft_promote_private($1,$2,$3,$4)",
            &[
                &id,
                &expected,
                &rollback,
                &stored.digest.as_bytes().as_slice(),
            ],
        )
        .await?
        .try_get(0)?;
    rfc_storage::fixture_boundary("before_private_draft_publication_commit");
    tx.commit().await?;
    rfc_storage::fixture_boundary("after_private_draft_publication_commit");
    Ok(sequence)
}
