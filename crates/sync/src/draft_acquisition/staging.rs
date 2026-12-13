//! Prepare rights-approved candidate inputs from a sealed Phase 11 window.

use super::{Artifact as Observation, Window, tracker::Submission};
use crate::{
    Writer,
    draft::{self, ArchiveState, Artifact, Candidate, Evidence, ReviewedWindow, Revision},
    draft_policy,
    parse::{Budget, DOCUMENT_BYTES},
    shutdown::Shutdown,
};
use rfc_core::{BlobDigest, Coverage, DraftFormat, DraftRevisionId, GenerationId};
use rfc_storage::{
    byte_index::verified_grams,
    draft_policy::{Approval, Operation},
    manifest::identity,
    postgres::Result,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};
use tokio_postgres::GenericClient;

pub(super) fn evidence(id: &DraftRevisionId, submission: &Submission<'_>) -> Result<BlobDigest> {
    Ok(identity(
        "internet-draft-submission-evidence-v1",
        &(id.to_string(), submission),
    )?)
}

fn staging_path() -> PathBuf {
    Path::new(crate::egress::ROOT).join("draft-reviewed")
}

pub(super) struct Spool {
    path: PathBuf,
}

impl Spool {
    pub(super) fn open(started: i64) -> Result<Self> {
        Self::open_for(started, false)
    }

    pub(super) fn open_for(started: i64, private: bool) -> Result<Self> {
        crate::egress::private_root()?;
        let root = if private {
            Path::new(crate::egress::ROOT).join("draft-private")
        } else {
            staging_path()
        };
        private_dir(&root)?;
        let path = root.join(started.to_string());
        for item in fs::read_dir(&root)? {
            let item = item?;
            if item.path() != path {
                if !item.file_type()?.is_dir() {
                    return Err("unexpected entry in private Draft spool".into());
                }
                fs::remove_dir_all(item.path())?;
            }
        }
        private_dir(&path)?;
        Ok(Self { path })
    }

    pub(super) fn save(
        &self,
        id: &DraftRevisionId,
        format: DraftFormat,
        bytes: &[u8],
    ) -> Result<()> {
        let filename = id.filename(format);
        let pending = self.path.join(format!("{filename}.pending"));
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&pending)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(pending, self.path.join(filename))?;
        fs::File::open(&self.path)?.sync_all()?;
        Ok(())
    }

    fn load(&self, filename: &str, digest: BlobDigest, length: u64) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(self.path.join(filename))?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() != length || length > super::source::FILE_LIMIT {
            return Err("staged Draft length differs from source evidence".into());
        }
        file.take(length + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 != length || BlobDigest::hash(&bytes) != digest {
            return Err("staged Draft differs from verified source evidence".into());
        }
        Ok(bytes)
    }

    pub(super) fn clear(&self) -> Result<()> {
        fs::remove_dir_all(&self.path)?;
        Ok(())
    }
}

fn private_dir(path: &Path) -> Result<()> {
    match fs::DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let metadata = fs::symlink_metadata(path)?;
            if !metadata.is_dir()
                || metadata.uid() != unsafe { libc::geteuid() }
                || metadata.permissions().mode() & 0o777 != 0o700
            {
                return Err("invalid reviewed Draft staging directory".into());
            }
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}

async fn approved(
    db: &impl GenericClient,
    window: &Window,
    id: &DraftRevisionId,
    format: DraftFormat,
    observation: &Observation,
) -> Result<Option<Approval>> {
    let Some(submission) = window.tracker.submission(id) else {
        return Ok(None);
    };
    let Some(digest) = observation
        .https_digest
        .as_deref()
        .and_then(BlobDigest::from_hex)
    else {
        return Ok(None);
    };
    let denial = draft_policy::denied(db, id).await?;
    Ok(draft_policy::approval(
        db,
        id,
        format.extension(),
        digest,
        Some(evidence(id, &submission)?),
    )
    .await?
    .filter(|approval| {
        approval.byte_length as u64 == observation.bytes
            && approval.permits(Operation::Retention, denial)
    }))
}

pub(super) struct Retention {
    digest: BlobDigest,
    approval: Option<BlobDigest>,
    review_ref: String,
    index: bool,
}

pub(super) async fn retention(
    db: &impl GenericClient,
    window: &Window,
    id: &DraftRevisionId,
    format: DraftFormat,
    observation: &Observation,
) -> Result<Option<Retention>> {
    if window.private {
        let deny = super::private_denied(db, id).await?;
        if window.tracker.submission(id).is_none()
            || deny
                & (Operation::Inspection.mask()
                    | Operation::Retention.mask()
                    | Operation::Metadata.mask())
                != 0
        {
            return Ok(None);
        }
        let digest = observation
            .https_digest
            .as_deref()
            .and_then(BlobDigest::from_hex)
            .ok_or("missing verified Private Draft digest")?;
        let basis = window
            .inspection_basis
            .as_ref()
            .ok_or("missing Private Draft inspection basis")?;
        return Ok(Some(Retention {
            digest,
            approval: None,
            review_ref: format!("private_mode_auto:{basis}"),
            index: format == DraftFormat::Txt && deny & Operation::InternalSearch.mask() == 0,
        }));
    }
    let Some(approval) = approved(db, window, id, format, observation).await? else {
        return Ok(None);
    };
    let denial = draft_policy::denied(db, id).await?;
    Ok(Some(Retention {
        digest: BlobDigest::from_hex(&approval.digest).ok_or("invalid approved digest")?,
        approval: Some(approval.identity()?),
        index: format == DraftFormat::Txt && approval.permits(Operation::InternalSearch, denial),
        review_ref: approval.review_ref,
    }))
}

async fn indexes(
    db: &impl GenericClient,
    bytes: &[u8],
    digest: BlobDigest,
    stop: &Shutdown,
) -> Result<Value> {
    let grams = verified_grams(bytes, bytes.len() as u64, digest)?;
    let budget = Budget {
        bytes: DOCUMENT_BYTES,
        shutdown: stop,
    };
    let Ok(text) = crate::text::index_with_budget(bytes, &budget) else {
        stop.check()?;
        return Ok(json!({"version":1,"structure":"deferred","trigrams":grams}));
    };
    crate::parse::validate_ranges(bytes, &text)?;
    let sections: Vec<_> = text.sections.iter().map(|section| json!({
        "body":[section.body.start(),section.body.end()],
        "heading":[section.raw_heading.start(),section.raw_heading.end()],
        "number":section.number,"depth":section.depth,"coverage":section.parse_state.as_str()
    })).collect();
    let references: Vec<_> = text
        .references
        .iter()
        .map(|reference| {
            json!({
                "kind":reference.kind.as_str(), "target_rfc":reference.target.get(),
                "range":[reference.range.start(),reference.range.end()],
            })
        })
        .collect();
    let lexemes = if text.text.is_some() {
        let chunks: Vec<_> = text.chunks.iter().map(|chunk| chunk.text).collect();
        let values = db.query(
            "SELECT DISTINCT word COLLATE \"C\" FROM unnest($1::text[]) AS chunk
             CROSS JOIN LATERAL unnest(tsvector_to_array(to_tsvector('pg_catalog.simple',chunk))) AS word
             ORDER BY 1 LIMIT 131073", &[&chunks],
        ).await?;
        if values.len() > 131072 {
            None
        } else {
            Some(
                values
                    .iter()
                    .map(|row| row.try_get::<_, String>(0))
                    .collect::<std::result::Result<Vec<_>, _>>()?,
            )
        }
    } else {
        None
    };
    let index = json!({"version":1,"structure":text.section_state.as_str(),
        "reference_coverage": if text.text.is_some() { "partial" } else { "unavailable" },
        "references":references,
        "lines": text.line_starts, "sections":sections,"lexemes":lexemes,"trigrams":grams});
    if serde_json::to_vec(&index)?.len() > 4 * 1024 * 1024 {
        return Ok(json!({"version":1,"structure":"deferred","trigrams":grams}));
    }
    Ok(index)
}

struct ApprovedBytes {
    format: DraftFormat,
    bytes: Vec<u8>,
    observed_us: i64,
    review_ref: String,
    correction: Option<(BlobDigest, String)>,
}

pub(super) async fn complete(
    writer: &Writer,
    started: i64,
    window: &Window,
    revisions: &[DraftRevisionId],
    spool: &Spool,
    (stop, accepted): (&Shutdown, Option<u64>),
) -> Result<Option<GenerationId>> {
    let Some(result) = &window.result else {
        return Ok(None);
    };
    if (result["incomplete"] != false && window.archive.is_none())
        || result["inventory"] != "stable"
    {
        return Ok(None);
    }
    let selection = result["selection_seal"]
        .as_str()
        .and_then(BlobDigest::from_hex)
        .ok_or("missing Draft selection seal")?;
    if window.archive.is_none() && let Some(row) = writer.client.query_opt(
        "SELECT generation_id FROM rfc.draft_policy_windows WHERE started_us=$1 AND selection_seal=$2::bytea",
        &[&started, &selection.as_bytes().as_slice()],
    ).await? {
        return Ok(GenerationId::new(row.try_get(0)?));
    }
    let series_observed = if let Some(target) = window.archive {
        writer
            .client
            .query_one(
                "SELECT started_us FROM rfc.draft_archive_runs WHERE generation_id=$1",
                &[&target],
            )
            .await?
            .try_get(0)?
    } else {
        window.closing_us.ok_or("no closing Draft inventory")?
    };
    let expected = writer
        .client
        .query_one(
            "SELECT publication_sequence FROM rfc.draft_active_generation",
            &[],
        )
        .await?
        .try_get(0)?;
    let closing = window.closing_us.ok_or("no closing Draft inventory")?;
    let expiry = started
        .checked_add(super::DAY_US)
        .ok_or("invalid proof expiry")?;
    if crate::upstream::now_us()? >= expiry {
        return Ok(None);
    }
    let mut stored = BTreeMap::new();
    let mut approvals = BTreeMap::new();
    let mut metadata = Vec::new();
    for id in revisions {
        stop.check()?;
        let Some(submission) = window.tracker.submission(id) else {
            if window.archive.is_some() {
                continue;
            }
            return Err("missing verified Draft submission".into());
        };
        let submitted: i64 = writer
            .client
            .query_one(
                "SELECT (extract(epoch FROM $1::text::timestamptz)*1000000)::bigint",
                &[&submission.time],
            )
            .await?
            .try_get(0)?;
        metadata.push((id, submission, submitted));
        for format in super::FILE_FORMATS {
            let filename = id.filename(format);
            let observation = &window.artifacts[&filename];
            if observation.outcome != "verified" || !observation.staged {
                continue;
            }
            let Some(retention) =
                retention(&writer.client, window, id, format, observation).await?
            else {
                continue;
            };
            let digest = retention.digest;
            let bytes = spool.load(&filename, digest, observation.bytes)?;
            let index = if retention.index {
                Some(indexes(&writer.client, &bytes, digest, stop).await?)
            } else {
                None
            };
            approvals.insert(filename.clone(), (retention.approval, index));
            let correction = prior_correction(&writer.client, id, format, digest).await?;
            stored.insert(
                filename,
                ApprovedBytes {
                    format,
                    bytes,
                    observed_us: observation.observed_us,
                    review_ref: retention.review_ref,
                    correction,
                },
            );
        }
    }
    if metadata.is_empty() {
        return Ok(None);
    }
    let inventory_url = format!("rsync://rsync.ietf.org/id-archive/#selection-{selection}");
    let members = metadata
        .iter()
        .map(|(id, submission, timestamp)| {
            let artifacts = super::FILE_FORMATS
                .iter()
                .filter_map(|format| stored.get(&id.filename(*format)))
                .map(|data| Artifact {
                    format: data.format,
                    https: &data.bytes,
                    rsync: &data.bytes,
                    observed_us: data.observed_us,
                    expires_us: expiry,
                    rights_evidence: Evidence {
                        locator: &data.review_ref,
                        observed_us: closing,
                    },
                    correction: data.correction.as_ref().map(|(digest, reference)| {
                        (
                            *digest,
                            Evidence {
                                locator: reference,
                                observed_us: closing,
                            },
                        )
                    }),
                })
                .collect();
            Revision {
                id: (*id).clone(),
                series_tracker: Evidence {
                    locator: submission.document,
                    observed_us: series_observed,
                },
                tracker: Evidence {
                    locator: submission.document,
                    observed_us: closing,
                },
                submission: Some((
                    *timestamp,
                    Evidence {
                        locator: submission.event.unwrap_or(submission.document),
                        observed_us: closing,
                    },
                )),
                lifecycle: Default::default(),
                archive: if super::FILE_FORMATS
                    .iter()
                    .any(|format| window.artifacts[&id.filename(*format)].outcome == "verified")
                {
                    ArchiveState::Available
                } else if super::FILE_FORMATS
                    .iter()
                    .all(|format| window.artifacts[&id.filename(*format)].outcome == "absent")
                {
                    ArchiveState::Absent
                } else {
                    ArchiveState::Unknown
                },
                archive_evidence: Some(Evidence {
                    locator: &inventory_url,
                    observed_us: closing,
                }),
                artifacts,
            }
        })
        .collect();
    let candidate = Candidate {
        expected_sequence: expected,
        coverage: Coverage::Partial,
        inventory: Evidence {
            locator: &inventory_url,
            observed_us: closing,
        },
        revisions: members,
        links: vec![],
    };
    let reviewed = ReviewedWindow {
        private: window.private,
        archive: window.archive,
        started,
        selection,
        approvals,
        metadata: revisions
            .iter()
            .filter_map(|id| window.metadata(id).map(|facts| (id.clone(), facts)))
            .collect(),
    };
    Ok(Some(
        draft::stage_reviewed(candidate, reviewed, stop, accepted).await?,
    ))
}

async fn prior_correction(
    db: &impl GenericClient,
    id: &DraftRevisionId,
    format: DraftFormat,
    digest: BlobDigest,
) -> Result<Option<(BlobDigest, String)>> {
    let row = db.query_opt(
        "SELECT a.digest::bytea, c.review_ref FROM rfc.draft_generation_artifacts m
         JOIN rfc.draft_generations g ON g.id=m.generation_id
         JOIN rfc.draft_artifact_versions a ON a.identity=m.artifact
         LEFT JOIN rfc.draft_correction_approvals c ON (c.name,c.revision,c.format,c.old_digest,c.new_digest)
             = (m.name,m.revision,m.format,a.digest,$4::bytea)
         WHERE (m.name,m.revision,m.format)=($1,$2,$3) AND g.state IN ('published','retained')
         ORDER BY g.last_publication_sequence DESC LIMIT 1",
        &[&id.name().as_str(), &i16::from(id.revision().get()), &format.extension(),
          &digest.as_bytes().as_slice()],
    ).await?;
    let Some(row) = row else { return Ok(None) };
    let prior = BlobDigest::from_bytes(row.try_get::<_, &[u8]>(0)?.try_into()?);
    if prior == digest {
        return Ok(None);
    }
    Ok(Some((
        prior,
        row.try_get::<_, Option<String>>(1)?
            .ok_or("missing Draft correction approval")?,
    )))
}

pub(super) fn clear_disabled() -> Result<()> {
    let path = staging_path();
    match fs::symlink_metadata(&path) {
        Ok(metadata)
            if metadata.is_dir()
                && metadata.uid() == unsafe { libc::geteuid() }
                && metadata.permissions().mode() & 0o777 == 0o700 =>
        {
            Ok(fs::remove_dir_all(path)?)
        }
        Ok(_) => Err("invalid reviewed Draft staging directory".into()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(super) async fn discard_superseded(
    writer: &Writer,
    current: GenerationId,
    stop: &Shutdown,
) -> Result<()> {
    let id = i64::try_from(current.get())?;
    let rows = writer
        .client
        .query(
            "SELECT g.id FROM rfc.draft_generations g
         JOIN rfc.draft_policy_windows w ON w.generation_id=g.id
         WHERE g.state='ready' AND w.started_us <
             (SELECT started_us FROM rfc.draft_policy_windows WHERE generation_id=$1)
         ORDER BY w.started_us LIMIT 8",
            &[&id],
        )
        .await?;
    for row in rows {
        stop.check()?;
        if let Some(id) = GenerationId::new(row.try_get(0)?) {
            crate::maintain_drafts(crate::Maintenance::Discard(id)).await?;
        }
    }
    Ok(())
}
