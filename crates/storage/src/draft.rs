//! Manifest and read fences for the private Internet-Draft generation store.

use crate::{
    blob::{BlobReader, BlobWriter},
    draft_policy::{Approval, Operation},
    postgres::{Result, mirror_root},
};
use rfc_core::{BlobDigest, ByteRange, DraftFormat, DraftRevisionId, GenerationId, ServingMode};
use serde_json::Value;
use std::io::Read;
use tokio_postgres::{Client, GenericClient};

pub const LEGACY_MANIFEST_FORMAT: i32 = 6;
pub const MANIFEST_FORMAT: i32 = 7;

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
    if !matches!(payload[0].as_i64(), Some(6..=10))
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
        if Some(i64::from(stored.try_get::<_, i32>(0)?)) != actual.payload[0].as_i64()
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
    public_sequence: Option<i64>,
    public_epoch: Option<i64>,
    mode: ServingMode,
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
        let mirror = BlobReader::open_canonical(&mirror_root())?;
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
            public_sequence: None,
            public_epoch: None,
            mode: ServingMode::Public,
        })
    }

    pub(crate) async fn serving(
        client: &'a mut Client,
        mode: ServingMode,
        pinned: Option<GenerationId>,
        allow_sample: bool,
    ) -> Result<Option<Self>> {
        let tx = client.build_transaction().read_only(true).start().await?;
        tx.batch_execute("SET LOCAL statement_timeout = '5s'")
            .await?;
        let requested = pinned.map(|id| i64::try_from(id.get())).transpose()?;
        let (generations, revisions) = match mode {
            ServingMode::Public => ("draft_public_generations", "draft_public_revisions"),
            ServingMode::Private => (
                "rfc_private_read.draft_generations",
                "rfc_private_read.draft_revisions",
            ),
        };
        let Some(row) = tx
            .query_opt(
                &format!(
                    "SELECT id,coalesce(active_sequence,last_publication_sequence)
            FROM {generations}
            WHERE (($1::bigint IS NULL AND active_sequence IS NOT NULL) OR id=$1)
                  AND (manifest_format >= 9 OR $2::boolean)"
                ),
                &[&requested, &allow_sample],
            )
            .await?
        else {
            tx.rollback().await?;
            return Ok(None);
        };
        let raw: i64 = row.try_get(0)?;
        let generation = GenerationId::new(raw).ok_or("invalid Draft generation")?;
        let sequence = row.try_get(1)?;
        if !tx
            .query_one(
                match mode {
                    ServingMode::Public => "SELECT rfc.draft_read_lock($1)",
                    ServingMode::Private => "SELECT rfc_private_read.lock_draft($1)",
                },
                &[&raw],
            )
            .await?
            .try_get::<_, bool>(0)?
        {
            tx.rollback().await?;
            return Ok(None);
        }
        let (mirror, fence) = loop {
            let result = BlobReader::open_serve(&mirror_root(), mode).and_then(|mirror| {
                let fence = mirror.generation_fence(generation)?;
                Ok((mirror, fence))
            });
            match result {
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                ready => break ready?,
            }
        };
        let row = tx
            .query_opt(
                &format!(
                    "SELECT rights_epoch FROM policy_state WHERE singleton
            AND EXISTS (SELECT FROM {generations} WHERE id=$1
                AND ($2::boolean OR active_sequence IS NOT NULL))
            AND ($2::boolean OR EXISTS (SELECT FROM {revisions} WHERE generation_id=$1))"
                ),
                &[&raw, &pinned.is_some()],
            )
            .await?;
        let Some(row) = row else {
            tx.rollback().await?;
            return Ok(None);
        };
        let epoch = row.try_get(0)?;
        let _ = super::postgres::OBSERVED_RIGHTS.try_with(|observed| observed.set(Some(epoch)));
        Ok(Some(Self {
            tx,
            mirror,
            generation,
            _fence: fence,
            public_sequence: Some(sequence),
            public_epoch: Some(epoch),
            mode,
        }))
    }

    pub fn generation(&self) -> GenerationId {
        self.generation
    }

    pub fn public_epoch(&self) -> i64 {
        self.public_epoch.expect("public Draft reader")
    }

    pub fn sequence(&self) -> i64 {
        self.public_sequence.expect("public Draft reader")
    }

    pub(crate) async fn finish(self) -> Result<()> {
        Ok(self.tx.commit().await?)
    }

    fn revisions(&self) -> &'static str {
        match self.mode {
            ServingMode::Public => "draft_public_revisions",
            ServingMode::Private => "rfc_private_read.draft_revisions",
        }
    }

    pub async fn public_members(
        &self,
        series: Option<&str>,
        after: (&str, i16),
        limit: i64,
    ) -> Result<Vec<(DraftRevisionId, Value)>> {
        let id = i64::try_from(self.generation.get())?;
        let rows = self
            .tx
            .query(
                &format!(
                    "SELECT name,revision,facts::text FROM {}
            WHERE generation_id=$1 AND ($2::text IS NULL OR name=$2)
                AND (name,revision)>($3::text,$4)
            ORDER BY name,revision LIMIT $5",
                    self.revisions()
                ),
                &[&id, &series, &after.0, &after.1, &limit],
            )
            .await?;
        rows.into_iter()
            .map(|row| {
                let name: &str = row.try_get(0)?;
                let rev: i16 = row.try_get(1)?;
                let id = DraftRevisionId::new(&format!("{name}-{rev:02}"))
                    .ok_or("invalid stored Draft ID")?;
                Ok((id, serde_json::from_str(row.try_get(2)?)?))
            })
            .collect()
    }

    pub async fn public_member(&self, id: &DraftRevisionId) -> Result<Option<Value>> {
        let generation = i64::try_from(self.generation.get())?;
        self.tx
            .query_opt(
                &format!(
                    "SELECT facts::text FROM {} WHERE (generation_id,name,revision)=($1,$2,$3)",
                    self.revisions()
                ),
                &[
                    &generation,
                    &id.name().as_str(),
                    &i16::from(id.revision().get()),
                ],
            )
            .await?
            .map(|row| Ok(serde_json::from_str(row.try_get(0)?)?))
            .transpose()
    }

    pub async fn public_length(&self, id: &DraftRevisionId) -> Result<Option<u64>> {
        let generation = i64::try_from(self.generation.get())?;
        self.tx
            .query_opt(
                match self.mode {
                    ServingMode::Public => {
                        "SELECT byte_length::bigint FROM draft_public_artifacts
                        WHERE (generation_id,name,revision,format)=($1,$2,$3,'txt')"
                    }
                    ServingMode::Private => {
                        "SELECT byte_length::bigint FROM rfc_private_read.draft_artifacts
                        WHERE (generation_id,name,revision,format)=($1,$2,$3,'txt')"
                    }
                },
                &[
                    &generation,
                    &id.name().as_str(),
                    &i16::from(id.revision().get()),
                ],
            )
            .await?
            .map(|row| Ok(u64::try_from(row.try_get::<_, i64>(0)?)?))
            .transpose()
    }

    pub fn transaction(&self) -> &tokio_postgres::Transaction<'_> {
        &self.tx
    }

    pub async fn tokens(&self, text: &str) -> Result<Vec<String>> {
        Ok(self
            .tx
            .query_one(
                "SELECT tsvector_to_array(to_tsvector('pg_catalog.simple',$1))",
                &[&text],
            )
            .await?
            .try_get(0)?)
    }

    /// Reads a known exact range in a private fixture. This guard never
    /// authorizes public disclosure from the Phase 10 rights receipts.
    #[cfg(feature = "phase3-fixtures")]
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

struct AuthorizedMember {
    approval: Option<Approval>,
    length: i64,
    private_notice: Option<(i64, i64)>,
    digest: BlobDigest,
    denied: i32,
    indexes: Option<Value>,
}

impl AuthorizedMember {
    fn permits(&self, operation: Operation) -> bool {
        self.approval.as_ref().map_or_else(
            || self.denied & operation.mask() == 0,
            |approval| approval.permits(operation, self.denied),
        )
    }
}

pub struct DraftExcerpt {
    pub bytes: Vec<u8>,
    pub range: ByteRange,
    pub notices: Vec<(ByteRange, Vec<u8>)>,
    pub attribution: String,
    pub source_url: String,
    pub license: Value,
}

impl DraftReadGuard<'_> {
    pub fn worker_fence(&self) -> Result<std::fs::File> {
        Ok(self._fence.try_clone()?)
    }

    pub async fn rights_epoch(&self) -> Result<i64> {
        Ok(self
            .tx
            .query_one("SELECT rights_epoch FROM policy_state WHERE singleton", &[])
            .await?
            .try_get(0)?)
    }

    /// Invoke the buffered response handoff under the common rights fence.
    pub async fn authorize_response<T>(
        self,
        epoch: i64,
        handoff: impl FnOnce() -> T,
    ) -> Result<Option<T>> {
        let allowed = self
            .tx
            .query_one("SELECT rfc.draft_response_allowed($1)", &[&epoch])
            .await?
            .try_get::<_, bool>(0)?;
        let response = allowed.then(handoff);
        self.tx.commit().await?;
        Ok(response)
    }

    async fn authorized_member(
        &self,
        id: &DraftRevisionId,
        format: DraftFormat,
        operation: Operation,
    ) -> Result<Option<AuthorizedMember>> {
        if self.mode == ServingMode::Private {
            return self.private_member(id, format, operation).await;
        }
        let sql = if self.public_sequence.is_some() {
            "SELECT decision::text,approval::bytea,digest::bytea,byte_length::bigint,denied,indexes::text,operations
             FROM draft_public_artifacts WHERE (generation_id,name,revision,format)=($1,$2,$3,$4)"
        } else {
            "SELECT p.decision::text, p.identity::bytea,a.digest::bytea,a.byte_length::bigint,
                    rfc.draft_denied(m.name,m.revision), m.indexes::text, m.operations
             FROM rfc.draft_policy_members m
             JOIN rfc.draft_generations g ON g.id=m.generation_id AND g.manifest_format IN (7,8)
             JOIN rfc.draft_generation_artifacts a_member USING (generation_id,name,revision,format)
             JOIN rfc.draft_artifact_versions a ON a.identity=a_member.artifact
             JOIN rfc.draft_policy_approvals p ON p.identity=m.approval
             JOIN rfc.blobs b ON b.digest=a.digest AND b.integrity_state='verified'
             WHERE (m.generation_id,m.name,m.revision,m.format)=($1,$2,$3,$4)"
        };
        let Some(row) = self
            .tx
            .query_opt(
                sql,
                &[
                    &i64::try_from(self.generation.get())?,
                    &id.name().as_str(),
                    &i16::from(id.revision().get()),
                    &format.extension(),
                ],
            )
            .await?
        else {
            return Ok(None);
        };
        let approval: Approval = serde_json::from_str(row.try_get(0)?)?;
        approval.validate()?;
        let digest = BlobDigest::from_bytes(row.try_get::<_, &[u8]>(2)?.try_into()?);
        if approval.identity()?.as_bytes().as_slice() != row.try_get::<_, &[u8]>(1)?
            || approval.digest != digest.to_string()
            || approval.revision != id.to_string()
            || approval.format != format.extension()
            || approval.byte_length != row.try_get::<_, i64>(3)?
        {
            return Err("Draft approval differs from its sealed member".into());
        }
        let sealed: i32 = row.try_get(6)?;
        if sealed & approval.mask() != sealed {
            return Err("Draft sealed operations exceed its approval".into());
        }
        let denied = row.try_get::<_, i32>(4)? | !sealed;
        if !approval.permits(Operation::Retention, denied) || !approval.permits(operation, denied) {
            return Ok(None);
        }
        let indexes = row
            .try_get::<_, Option<&str>>(5)?
            .map(serde_json::from_str)
            .transpose()?;
        Ok(Some(AuthorizedMember {
            length: approval.byte_length,
            approval: Some(approval),
            private_notice: None,
            digest,
            denied,
            indexes,
        }))
    }

    async fn private_member(
        &self,
        id: &DraftRevisionId,
        format: DraftFormat,
        operation: Operation,
    ) -> Result<Option<AuthorizedMember>> {
        use crate::serving::{ApprovalCorpus, PrivateApproval, Representation, ValidatedMember};
        if format != DraftFormat::Txt {
            return Ok(None);
        }
        let Some(row) = self.tx.query_opt(
            "SELECT approval::text,digest::bytea,byte_length::bigint,source_proof::bytea,rights_receipt::bytea,
                    notice_start::bigint,notice_end::bigint,denied,indexes::text
             FROM rfc_private_read.draft_artifacts WHERE (generation_id,name,revision,format)=($1,$2,$3,'txt')",
            &[&i64::try_from(self.generation.get())?,&id.name().as_str(),&i16::from(id.revision().get())],
        ).await? else {return Ok(None);};
        let denied: i32 = row.try_get(7)?;
        if denied & (Operation::Retention.mask() | operation.mask()) != 0 {
            return Ok(None);
        }
        let digest_at = |column| -> Result<BlobDigest> {
            Ok(BlobDigest::from_bytes(
                row.try_get::<_, &[u8]>(column)?.try_into()?,
            ))
        };
        let digest = digest_at(1)?;
        let length: i64 = row.try_get(2)?;
        let approval: PrivateApproval = serde_json::from_str(row.try_get(0)?)?;
        if !approval.matches(
            ServingMode::Private,
            &ValidatedMember {
                generation: self.generation,
                corpus: ApprovalCorpus::InternetDraft,
                upstream_id: id.to_string(),
                representation: Representation::Txt,
                digest,
                byte_length: u64::try_from(length)?,
                observation: digest_at(3)?,
                classification: Some(digest_at(4)?),
            },
        ) {
            return Err("Private Draft approval differs from its sealed member".into());
        }
        Ok(Some(AuthorizedMember {
            approval: None,
            length,
            digest,
            denied,
            private_notice: row.try_get::<_, Option<i64>>(5)?.zip(row.try_get(6)?),
            indexes: row
                .try_get::<_, Option<&str>>(8)?
                .map(serde_json::from_str)
                .transpose()?,
        }))
    }

    fn verified_bytes(&self, member: &AuthorizedMember) -> Result<Vec<u8>> {
        let expected = usize::try_from(member.length)?;
        let file = self.mirror.open_blob(member.digest)?;
        let mut bytes = Vec::new();
        file.take(expected as u64 + 1).read_to_end(&mut bytes)?;
        if bytes.len() != expected || BlobDigest::hash(&bytes) != member.digest {
            return Err("Draft original differs from its verified digest".into());
        }
        Ok(bytes)
    }

    pub async fn permits_excerpt(&self, id: &DraftRevisionId, range: ByteRange) -> Result<bool> {
        Ok(self
            .authorized_member(id, DraftFormat::Txt, Operation::Excerpt)
            .await?
            .is_some_and(|member| {
                member.approval.as_ref().map_or_else(
                    || range.fits(member.length as u64),
                    |approval| approval.quote(range).is_some(),
                )
            }))
    }

    pub async fn disclosure(
        &self,
        id: &DraftRevisionId,
        format: DraftFormat,
        operation: Operation,
        range: Option<ByteRange>,
        budget: usize,
    ) -> Result<Option<DraftExcerpt>> {
        if !matches!(
            operation,
            Operation::FullReproduction | Operation::Pagination | Operation::Excerpt
        ) {
            return Err("unsupported Draft text delivery operation".into());
        }
        let Some(member) = self.authorized_member(id, format, operation).await? else {
            return Ok(None);
        };
        let whole = operation == Operation::FullReproduction;
        let complete = ByteRange::new(0, member.length).ok_or("invalid Draft length")?;
        let range = match (operation, range) {
            (Operation::FullReproduction, None) => complete,
            (Operation::Pagination | Operation::Excerpt, Some(range))
                if range.start() < range.end() && range.fits(complete.end()) =>
            {
                range
            }
            _ => return Err("invalid Draft delivery range".into()),
        };
        let grant = if operation == Operation::Excerpt
            && let Some(approval) = &member.approval
        {
            let Some(grant) = approval.quote(range) else {
                return Ok(None);
            };
            Some(grant)
        } else {
            None
        };
        let mut spans = std::collections::BTreeSet::new();
        if !whole {
            spans.extend(
                member
                    .approval
                    .iter()
                    .flat_map(|approval| &approval.notices)
                    .map(|notice| (notice.start_byte, notice.end_byte)),
            );
            spans.extend(member.private_notice);
            if let Some(grant) = grant {
                spans.extend(
                    grant
                        .notices
                        .iter()
                        .map(|notice| (notice.start_byte, notice.end_byte)),
                );
            }
        }
        let filename = id.filename(format);
        let source_url = format!("https://www.ietf.org/archive/id/{filename}");
        let raw_cost = (range.end() - range.start())
            + spans
                .iter()
                .map(|(start, end)| (end - start) as u64)
                .sum::<u64>();
        let license = if let Some(approval) = &member.approval {
            serde_json::to_value(grant.map_or(&approval.license, |grant| &grant.license))?
        } else {
            serde_json::json!({"status":"unresolved"})
        };
        let attribution = member.approval.as_ref().map_or_else(
            || format!("{filename}, IETF Internet-Draft archive"),
            |approval| approval.attribution.clone(),
        );
        // JSON can escape a single input byte into six bytes.
        let upper_bound = raw_cost.saturating_mul(6).saturating_add(
            (512 * (spans.len() + 1)
                + 6 * attribution.len()
                + source_url.len()
                + serde_json::to_vec(&license)?.len()) as u64,
        );
        if upper_bound > budget as u64 {
            return Ok(None);
        }
        let bytes = self.verified_bytes(&member)?;
        let notices = spans
            .into_iter()
            .map(|(start, end)| {
                let range = ByteRange::new(start, end).ok_or("invalid Draft notice range")?;
                Ok((
                    range,
                    range
                        .select(&bytes)
                        .ok_or("invalid Draft notice range")?
                        .to_vec(),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(DraftExcerpt {
            bytes: range
                .select(&bytes)
                .ok_or("invalid Draft delivery range")?
                .to_vec(),
            range,
            notices,
            attribution,
            source_url,
            license,
        }))
    }

    /// Inputs are available only for an authorized body predicate. The caller
    /// keeps the generation guard through worker cleanup and response handoff.
    pub async fn search_bytes(&self, id: &DraftRevisionId) -> Result<Option<Vec<u8>>> {
        let Some(member) = self
            .authorized_member(id, DraftFormat::Txt, Operation::InternalSearch)
            .await?
        else {
            return Ok(None);
        };
        Ok(self.verified_bytes(&member).ok())
    }

    pub async fn permits_match_coordinates(&self, id: &DraftRevisionId) -> Result<bool> {
        Ok(self
            .authorized_member(id, DraftFormat::Txt, Operation::Metadata)
            .await?
            .is_some_and(|member| {
                member.approval.as_ref().map_or_else(
                    || member.denied & Operation::InternalSearch.mask() == 0,
                    |approval| approval.permits(Operation::InternalSearch, member.denied),
                )
            }))
    }

    pub async fn heading(
        &self,
        id: &DraftRevisionId,
        ordinal: usize,
        budget: usize,
    ) -> Result<Option<DraftExcerpt>> {
        let Some(structure) = self.structure(id).await? else {
            return Ok(None);
        };
        let heading = &structure["sections"][ordinal]["heading"];
        let Some(range) = heading[0]
            .as_i64()
            .zip(heading[1].as_i64())
            .and_then(|(start, end)| ByteRange::new(start, end))
        else {
            return Ok(None);
        };
        self.disclosure(
            id,
            DraftFormat::Txt,
            Operation::Excerpt,
            Some(range),
            budget,
        )
        .await
    }

    pub async fn exact_contains(
        &self,
        id: &DraftRevisionId,
        needle: &[u8],
    ) -> Result<Option<bool>> {
        if needle.is_empty() {
            return Err("Draft exact search requires a nonempty term".into());
        }
        let Some(member) = self
            .authorized_member(id, DraftFormat::Txt, Operation::InternalSearch)
            .await?
        else {
            return Ok(None);
        };
        let Some(bytes) = self.verified_bytes(&member).ok() else {
            return Ok(None);
        };
        let grams = member
            .indexes
            .as_ref()
            .filter(|index| index["version"] == 1)
            .and_then(|index| index["trigrams"].as_array());
        if let Some(grams) = grams {
            let missing = needle.windows(3).any(|term| {
                let gram = crate::byte_index::gram(term.try_into().expect("3 byte window"));
                grams
                    .binary_search_by_key(&i64::from(gram), |value| value.as_i64().unwrap_or(-1))
                    .is_err()
            });
            if missing {
                return Ok(Some(false));
            }
        }
        Ok(Some(
            bytes.windows(needle.len()).any(|range| range == needle),
        ))
    }

    pub async fn public_trigrams(&self, id: &DraftRevisionId) -> Result<Option<Vec<i64>>> {
        let Some(member) = self
            .authorized_member(id, DraftFormat::Txt, Operation::InternalSearch)
            .await?
        else {
            return Ok(None);
        };
        let Some(grams) = member
            .indexes
            .as_ref()
            .filter(|index| index["version"] == 1)
            .and_then(|index| index["trigrams"].as_array())
        else {
            return Ok(None);
        };
        Ok(Some(
            grams
                .iter()
                .map(|gram| gram.as_i64().ok_or("invalid Draft trigram"))
                .collect::<std::result::Result<_, _>>()?,
        ))
    }

    pub async fn public_lexemes(&self, id: &DraftRevisionId) -> Result<Option<Vec<String>>> {
        let Some(member) = self
            .authorized_member(id, DraftFormat::Txt, Operation::InternalSearch)
            .await?
        else {
            return Ok(None);
        };
        let Some(lexemes) = member
            .indexes
            .as_ref()
            .and_then(|index| index["lexemes"].as_array())
        else {
            return Ok(None);
        };
        Ok(Some(
            lexemes
                .iter()
                .map(|term| {
                    term.as_str()
                        .map(str::to_owned)
                        .ok_or("invalid Draft lexeme")
                })
                .collect::<std::result::Result<_, _>>()?,
        ))
    }

    /// Structure requires metadata disclosure and authorized processing of TXT.
    pub async fn structure(&self, id: &DraftRevisionId) -> Result<Option<Value>> {
        let Some(member) = self
            .authorized_member(id, DraftFormat::Txt, Operation::Metadata)
            .await?
        else {
            return Ok(None);
        };
        if !member.permits(Operation::InternalSearch) || self.verified_bytes(&member).is_err() {
            return Ok(None);
        }
        Ok(member.indexes.map(|index| serde_json::json!({
            "coverage": index["structure"], "lines":index["lines"],
            "sections":index["sections"].as_array().map(|sections| sections.iter()
                .map(|section| serde_json::json!({
                    "body":section["body"],"heading":section["heading"],"depth":section["depth"],
                    "coverage":section["coverage"],"number":section["number"],
                })).collect::<Vec<_>>()),
        })))
    }

    pub async fn references(&self, id: &DraftRevisionId) -> Result<Option<Value>> {
        let Some(member) = self
            .authorized_member(id, DraftFormat::Txt, Operation::Metadata)
            .await?
        else {
            return Ok(None);
        };
        if !member.permits(Operation::InternalSearch) || self.verified_bytes(&member).is_err() {
            return Ok(None);
        }
        Ok(member.indexes.map(|index| {
            serde_json::json!({
                "coverage":index["reference_coverage"], "references":index["references"],
            })
        }))
    }

    pub async fn lexeme_contains(&self, id: &DraftRevisionId, term: &str) -> Result<Option<bool>> {
        let Some(member) = self
            .authorized_member(id, DraftFormat::Txt, Operation::InternalSearch)
            .await?
        else {
            return Ok(None);
        };
        if self.verified_bytes(&member).is_err() {
            return Ok(None);
        }
        let index = member.indexes.filter(|index| index["version"] == 1);
        let Some(lexemes) = index.as_ref().and_then(|index| index["lexemes"].as_array()) else {
            return Ok(None);
        };
        let lexemes = lexemes
            .iter()
            .map(|value| value.as_str().ok_or("invalid Draft lexeme"))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(self
            .tx
            .query_one(
                "SELECT CASE WHEN cardinality(tokens) = 1 THEN tokens[1] = ANY($1::text[]) END
             FROM (SELECT tsvector_to_array(to_tsvector('pg_catalog.simple',$2)) AS tokens) q",
                &[&lexemes, &term],
            )
            .await?
            .try_get(0)?)
    }
}
