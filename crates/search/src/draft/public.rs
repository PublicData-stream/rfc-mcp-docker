use std::{ops::Range, sync::Arc, time::Duration};

use rfc_core::{BlobDigest, ByteRange, DraftFormat, DraftName, DraftRevisionId, GenerationId};
use rfc_storage::{draft::DraftReadGuard, draft_policy::Operation, postgres::ServePool};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    sync::{Semaphore, watch},
    time::Instant,
};

use crate::{
    Rg, SearchError,
    cursor::{CursorKey, MAX_AGE_SECONDS, validate_context},
    engine::{repository_error, unix_time},
    query::{self, DraftLeaf, Expr, Field, Match},
    snippets,
    worker::{self, Output, Pattern},
};

const CURSOR_BYTES: usize = 1024;
const PAGE_BYTES: u64 = 64 * 1024;
const READ_BYTES: u64 = 32 * 1024 * 1024;
const COMPARE_BYTES: u64 = 512 * 1024 * 1024;
// MCP serializes both structuredContent and its JSON text representation.
const DISCLOSURE_BYTES: usize = 110 * 1024;
pub const TOOLS: [&str; 6] = [
    "draft_list",
    "draft_search",
    "draft_get",
    "draft_table",
    "draft_rg",
    "draft_history",
];

pub struct DraftSearch {
    key: CursorKey,
    pool: ServePool,
    rg: Arc<Rg>,
    work: Arc<Semaphore>,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum RevisionScope {
    #[default]
    All,
    LatestKnown,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Bounds {
    start_byte: i64,
    end_byte: i64,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Format {
    Text,
    Base64,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    #[default]
    Regex,
    Literal,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
    series: Option<String>,
    revision_scope: Option<RevisionScope>,
    active_only: Option<bool>,
    related_rfc: Option<i32>,
    #[serde(skip_serializing)]
    cursor: Option<String>,
    limit: Option<usize>,
    query: Option<String>,
    include_snippets: Option<bool>,
    id: Option<String>,
    ids: Option<Vec<String>>,
    range: Option<Bounds>,
    section_id: Option<String>,
    max_bytes: Option<u64>,
    format: Option<Format>,
    max_depth: Option<u64>,
    pattern: Option<String>,
    mode: Option<Mode>,
    case_sensitive: Option<bool>,
    multiline: Option<bool>,
    context_lines: Option<usize>,
}

const COMMON: &[&str] = &["cursor", "limit"];
const SCOPE: &[&str] = &["series", "revision_scope", "active_only", "related_rfc"];

impl Arguments {
    fn parse(tool: &str, value: Value) -> std::result::Result<Self, SearchError> {
        let fields: &[&str] = match tool {
            "draft_list" => &[],
            "draft_history" => &["series"],
            "draft_search" => &["query", "include_snippets"],
            "draft_get" => &["id", "range", "section_id", "max_bytes", "format"],
            "draft_table" => &["id", "max_depth"],
            "draft_rg" => &[
                "ids",
                "pattern",
                "mode",
                "case_sensitive",
                "multiline",
                "context_lines",
            ],
            _ => return Err(SearchError::InvalidArguments),
        };
        let object = value.as_object().ok_or(SearchError::InvalidArguments)?;
        let scoped = matches!(tool, "draft_list" | "draft_search" | "draft_rg");
        if object.iter().any(|(key, value)| {
            value.is_null()
                || !(fields.contains(&key.as_str())
                    || (COMMON.contains(&key.as_str()) && !(tool == "draft_get" && key == "limit"))
                    || (scoped && SCOPE.contains(&key.as_str())))
        }) {
            return Err(SearchError::InvalidArguments);
        }
        let mut request: Self =
            serde_json::from_value(value).map_err(|_| SearchError::InvalidArguments)?;
        if request.limit.is_some_and(|n| !(1..=100).contains(&n)) {
            return Err(SearchError::InvalidLimit);
        }
        if request
            .series
            .as_deref()
            .is_some_and(|s| DraftName::new(s).is_none())
            || (tool == "draft_history" && request.series.is_none())
            || request.related_rfc.is_some_and(|n| n < 1)
            || request
                .max_depth
                .is_some_and(|depth| !(1..=32).contains(&depth))
            || request
                .max_bytes
                .is_some_and(|bytes| !(1..=PAGE_BYTES).contains(&bytes))
            || request
                .section_id
                .as_ref()
                .is_some_and(|id| id.is_empty() || id.len() > 256)
            || (request.section_id.is_some() && request.range.is_some())
            || request.ids.as_ref().is_some_and(|ids| {
                ids.is_empty()
                    || ids.len() > 100
                    || ids.iter().any(|id| DraftRevisionId::new(id).is_none())
            })
            || (matches!(tool, "draft_get" | "draft_table") && request.exact().is_err())
            || (tool == "draft_search" && request.query.is_none())
            || (tool == "draft_rg"
                && request.pattern.as_ref().is_none_or(|pattern| {
                    pattern.is_empty()
                        || pattern.len() > 2048
                        || pattern.contains('\0')
                        || (!request.multiline.unwrap_or(false) && pattern.contains('\n'))
                }))
            || request.context_lines.is_some_and(|n| n > 5)
        {
            return Err(SearchError::InvalidArguments);
        }
        if let Some(ids) = &mut request.ids {
            ids.sort_unstable();
            ids.dedup();
        }
        if scoped {
            request.revision_scope = Some(request.revision_scope.unwrap_or_default());
            request.active_only = Some(request.active_only.unwrap_or_default());
        }
        if tool != "draft_get" {
            request.limit = Some(request.limit());
        }
        if tool == "draft_search" {
            request.include_snippets = Some(request.include_snippets.unwrap_or_default());
        }
        if tool == "draft_rg" {
            request.mode = Some(request.mode.unwrap_or_default());
            request.case_sensitive = Some(request.case_sensitive.unwrap_or(true));
            request.multiline = Some(request.multiline.unwrap_or_default());
            request.context_lines = Some(request.context_lines.unwrap_or_default());
        }
        Ok(request)
    }

    fn exact(&self) -> std::result::Result<DraftRevisionId, SearchError> {
        self.id
            .as_deref()
            .and_then(DraftRevisionId::new)
            .ok_or(SearchError::InvalidArguments)
    }

    fn limit(&self) -> usize {
        self.limit.unwrap_or(20)
    }

    fn includes(&self, id: &DraftRevisionId, facts: &Value) -> bool {
        (!matches!(self.revision_scope, Some(RevisionScope::LatestKnown))
            || facts["latest_known"] == true)
            && (!self.active_only.unwrap_or(false) || facts["active"] == true)
            && self
                .related_rfc
                .is_none_or(|rfc| links(facts).any(|edge| edge["target_rfc"] == rfc))
            && self
                .ids
                .as_ref()
                .is_none_or(|ids| ids.binary_search(&id.to_string()).is_ok())
    }
}

fn links(facts: &Value) -> impl Iterator<Item = &Value> {
    facts["relationships"].as_array().into_iter().flatten()
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Position {
    #[serde(rename = "i", skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(rename = "b", default)]
    byte: u64,
    #[serde(rename = "z", skip_serializing_if = "Option::is_none")]
    match_end: Option<u64>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    #[serde(rename = "c")]
    corpus: String,
    #[serde(rename = "t")]
    tool: String,
    #[serde(rename = "a")]
    arguments: String,
    #[serde(rename = "g")]
    generation: i64,
    #[serde(rename = "s")]
    sequence: i64,
    #[serde(rename = "e")]
    epoch: i64,
    #[serde(rename = "x")]
    expiry: u64,
    #[serde(rename = "p")]
    position: Position,
}

struct Page<'a> {
    service: &'a DraftSearch,
    guard: &'a DraftReadGuard<'a>,
    request: &'a Arguments,
    tool: &'a str,
    fingerprint: String,
    cursor: Option<Cursor>,
    fits: &'a (dyn Fn(&Value) -> bool + Send + Sync),
    epoch: i64,
    deadline: Instant,
}

type Result<T> = rfc_storage::postgres::Result<T>;

impl DraftSearch {
    pub fn new(key: &[u8; 48], pool: ServePool, rg: Arc<Rg>) -> Self {
        Self {
            key: CursorKey::new(key),
            pool,
            rg,
            work: Arc::new(Semaphore::new(1)),
        }
    }

    pub async fn available(&self, deadline: Instant) -> bool {
        self.pool
            .with_draft(deadline, None, async |_| Ok(()))
            .await
            .is_ok_and(|result| result.is_some())
    }

    pub async fn call(
        &self,
        tool: &str,
        value: Value,
        deadline: Instant,
        fits: impl Fn(&Value) -> bool + Send + Sync,
    ) -> std::result::Result<Value, SearchError> {
        let request = Arguments::parse(tool, value)?;
        let fingerprint =
            BlobDigest::hash(&serde_json::to_vec(&request).map_err(|_| SearchError::Unavailable)?)
                .to_string();
        let now = unix_time()?;
        let cursor: Option<Cursor> = request
            .cursor
            .as_deref()
            .map(|token| self.key.open_bounded(token, CURSOR_BYTES))
            .transpose()?;
        if let Some(cursor) = &cursor {
            if cursor.corpus != "internet-draft"
                || cursor.tool != tool
                || cursor.arguments != fingerprint
            {
                return Err(SearchError::CursorInvalid);
            }
            validate_context(cursor.generation, cursor.sequence, cursor.expiry, now)?;
        }
        let pinned = cursor
            .as_ref()
            .and_then(|cursor| GenerationId::new(cursor.generation));
        let _work = if matches!(tool, "draft_search" | "draft_rg") {
            Some(
                self.work
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| SearchError::ResourceLimit)?,
            )
        } else {
            None
        };
        self.pool
            .with_draft(deadline, pinned, async |guard| {
                // Use the same epoch captured by the storage guard for handoff.
                let epoch = guard.public_epoch();
                if cursor.as_ref().is_some_and(|cursor| cursor.epoch != epoch) {
                    return Ok(Err(SearchError::CursorExpired));
                }
                let page = Page {
                    service: self,
                    guard,
                    request: &request,
                    tool,
                    fingerprint,
                    cursor,
                    fits: &fits,
                    epoch,
                    deadline,
                };
                let result = match tool {
                    "draft_get" => page.get().await,
                    "draft_table" => page.table().await,
                    "draft_rg" => page.scan().await,
                    _ => page.catalog().await,
                };
                match result {
                    Ok(value) => Ok(Ok(value)),
                    Err(error) => match error.downcast::<SearchError>() {
                        Ok(error) => Ok(Err(*error)),
                        Err(error) => Err(error),
                    },
                }
            })
            .await
            .map_err(|error| repository_error(error, pinned.is_some()))?
            .ok_or(if pinned.is_some() {
                SearchError::GenerationUnavailable
            } else {
                SearchError::CorpusNotReady
            })?
    }
}

fn doc(id: &DraftRevisionId, mut facts: Value) -> Value {
    facts
        .as_object_mut()
        .expect("sealed metadata object")
        .remove("tracker_revision");
    facts["id"] = json!(id.to_string());
    facts["series"] = json!(id.name().as_str());
    facts["kind"] = json!("internet-draft");
    facts["work_in_progress"] = json!(true);
    facts["source_url"] = json!(format!(
        "https://datatracker.ietf.org/doc/{}/{}/",
        id.name(),
        id.revision()
    ));
    if facts["txt_coverage"] == "verified" {
        facts["archive_url"] = json!(format!(
            "https://www.ietf.org/archive/id/{}",
            id.filename(DraftFormat::Txt)
        ));
    }
    if let Some(links) = facts["relationships"].as_array_mut() {
        for edge in links {
            edge["local_availability"] = json!("unknown");
            if let Some(number) = edge["target_rfc"].as_i64() {
                edge["target_url"] =
                    json!(format!("https://www.rfc-editor.org/rfc/rfc{number}.txt"));
            } else if let Some(series) = edge["target_series"].as_str() {
                edge["target_url"] = json!(format!("https://datatracker.ietf.org/doc/{series}/"));
            }
        }
    }
    facts
}

fn range(value: &Value) -> Option<ByteRange> {
    ByteRange::new(value[0].as_i64()?, value[1].as_i64()?)
}

fn section_id(index: usize) -> String {
    format!("section-{}", index + 1)
}

impl Page<'_> {
    fn response(&self, fields: Value, position: Option<Position>) -> Result<Value> {
        let sequence = self
            .cursor
            .as_ref()
            .map_or(self.guard.sequence(), |cursor| cursor.sequence);
        let expiry = self
            .cursor
            .as_ref()
            .map_or(unix_time()? + MAX_AGE_SECONDS, |cursor| cursor.expiry);
        let next = position
            .map(|position| {
                self.service.key.seal_bounded(
                    &Cursor {
                        corpus: "internet-draft".into(),
                        tool: self.tool.into(),
                        arguments: self.fingerprint.clone(),
                        generation: self.guard.generation().get() as i64,
                        sequence,
                        expiry,
                        epoch: self.epoch,
                        position,
                    },
                    CURSOR_BYTES,
                )
            })
            .transpose()?;
        let mut result = fields;
        result["schema_version"] = json!(1);
        result["generation_id"] = json!(self.guard.generation().get().to_string());
        result["publication_sequence"] = json!(sequence.to_string());
        result["next_cursor"] = json!(next);
        Ok(result)
    }

    fn position(&self) -> Option<&Position> {
        self.cursor.as_ref().map(|cursor| &cursor.position)
    }

    async fn exact(&self) -> Result<(DraftRevisionId, Value)> {
        let id = self.request.exact()?;
        let facts = self
            .guard
            .public_member(&id)
            .await?
            .ok_or(SearchError::DraftNotFound)?;
        Ok((id, facts))
    }

    async fn get(&self) -> Result<Value> {
        let (id, facts) = self.exact().await?;
        let length = self
            .guard
            .public_length(&id)
            .await?
            .ok_or(SearchError::SourceUnavailable)?;
        let explicit = if let Some(bounds) = &self.request.range {
            Some(
                ByteRange::new(bounds.start_byte, bounds.end_byte)
                    .filter(|range| range.start() < range.end() && range.fits(length))
                    .ok_or(SearchError::InvalidByteRange)?,
            )
        } else if let Some(selected) = &self.request.section_id {
            let structure = self
                .guard
                .structure(&id)
                .await?
                .ok_or(SearchError::SourcePolicyRestricted)?;
            let sections = structure["sections"]
                .as_array()
                .ok_or(SearchError::SectionNotFound)?;
            let (index, section) = sections
                .iter()
                .enumerate()
                .find(|(index, _)| section_id(*index) == *selected)
                .ok_or(SearchError::SectionNotFound)?;
            let initial = range(&section["body"]).ok_or(SearchError::SectionNotFound)?;
            let end = sections
                .iter()
                .skip(index + 1)
                .take_while(|child| child["depth"].as_u64() > section["depth"].as_u64())
                .filter_map(|child| range(&child["body"]))
                .last()
                .map_or(initial.end(), |child| child.end());
            Some(
                ByteRange::new(initial.start() as i64, end as i64)
                    .ok_or(SearchError::SectionNotFound)?,
            )
        } else {
            None
        };
        let (first, end, operation) = if let Some(explicit) = explicit {
            if !self.guard.permits_excerpt(&id, explicit).await? {
                return Err(SearchError::SourcePolicyRestricted.into());
            }
            (explicit.start(), explicit.end(), Operation::Excerpt)
        } else {
            (0, length, Operation::Pagination)
        };
        let start = self.position().map_or(first, |pos| pos.byte);
        let max = self.request.max_bytes.unwrap_or(PAGE_BYTES);
        let document = doc(&id, facts);
        if explicit.is_none()
            && start == 0
            && length <= max
            && let Some(excerpt) = self
                .guard
                .disclosure(
                    &id,
                    DraftFormat::Txt,
                    Operation::FullReproduction,
                    None,
                    DISCLOSURE_BYTES,
                )
                .await?
        {
            let result = self.response(
                json!({"document":document,"byte_length":length,"delivery":self.encode(excerpt)?}),
                None,
            )?;
            if (self.fits)(&result) {
                return Ok(result);
            }
        }
        if start < first || start >= end {
            return Err(SearchError::CursorInvalid.into());
        }
        let mut size = (end - start).min(max);
        let mut remaining_reads = READ_BYTES.saturating_sub(length);
        while size > 0 && remaining_reads >= length {
            let bytes = ByteRange::new(start as i64, (start + size) as i64)
                .ok_or(SearchError::InvalidByteRange)?;
            if let Some(excerpt) = self
                .guard
                .disclosure(
                    &id,
                    DraftFormat::Txt,
                    operation,
                    Some(bytes),
                    DISCLOSURE_BYTES,
                )
                .await?
            {
                remaining_reads -= length;
                if matches!(self.request.format, Some(Format::Text))
                    && let Err(error) = std::str::from_utf8(&excerpt.bytes)
                    && error.error_len().is_none()
                    && error.valid_up_to() > 0
                {
                    size = error.valid_up_to() as u64;
                    continue;
                }
                let next = (bytes.end() < end).then(|| Position {
                    byte: bytes.end(),
                    ..Position::default()
                });
                let result = self.response(json!({"document":document,"byte_length":length,"delivery":self.encode(excerpt)?}),next)?;
                if (self.fits)(&result) {
                    return Ok(result);
                }
            }
            size /= 2;
        }
        Err(SearchError::SourcePolicyRestricted.into())
    }

    fn encode(&self, excerpt: rfc_storage::draft::DraftExcerpt) -> Result<Value> {
        if matches!(self.request.format, Some(Format::Text))
            && std::str::from_utf8(&excerpt.bytes).is_err()
        {
            return Err(SearchError::UnsupportedSourceEncoding.into());
        }
        let base64 = matches!(self.request.format, Some(Format::Base64)).then(|| {
            snippets::original(
                excerpt.range.start() as usize..excerpt.range.end() as usize,
                &excerpt.bytes,
                true,
            )
        });
        let mut encoded = super::encode(excerpt);
        if let Some(original) = base64 {
            encoded["original"] = json!(original);
        }
        Ok(encoded)
    }

    async fn table(&self) -> Result<Value> {
        let (id, facts) = self.exact().await?;
        let structure = self.guard.structure(&id).await?;
        let document = doc(&id, facts);
        let mut entries = Vec::new();
        let mut next = None;
        let bytes = self.guard.public_length(&id).await?.unwrap_or(READ_BYTES);
        let mut budget = READ_BYTES.saturating_sub(bytes);
        if let Some(structure) = &structure {
            let start = self.position().map_or(0, |position| position.byte as usize);
            if let Some(sections) = structure["sections"].as_array() {
                for (index, section) in sections.iter().enumerate().skip(start) {
                    if section["depth"]
                        .as_u64()
                        .is_some_and(|depth| depth > self.request.max_depth.unwrap_or(32))
                    {
                        continue;
                    }
                    if entries.len() == self.request.limit() {
                        next = Some(Position {
                            byte: index as u64,
                            ..Position::default()
                        });
                        break;
                    }
                    let mut row = section.clone();
                    row["section_id"] = json!(section_id(index));
                    if bytes <= budget
                        && let Some(heading) = range(&section["heading"])
                    {
                        budget -= bytes;
                        if let Some(heading) = self
                            .guard
                            .disclosure(
                                &id,
                                DraftFormat::Txt,
                                Operation::Excerpt,
                                Some(heading),
                                8192,
                            )
                            .await?
                        {
                            row["original_heading"] = super::encode(heading);
                        }
                    }
                    entries.push(row);
                    let checkpoint = Position {
                        byte: index as u64,
                        ..Position::default()
                    };
                    if !(self.fits)(&self.response(json!({"document":document,"sections":entries,"coverage":structure["coverage"]}),Some(checkpoint))?) {
                        entries.pop();
                        if entries.is_empty() { return Err(SearchError::ResourceLimit.into()); }
                        next = Some(Position{byte:index as u64,..Position::default()}); break;
                    }
                }
            }
        }
        self.response(json!({"document":document,"sections":entries,
            "coverage":structure.as_ref().map_or(json!("unavailable"), |row| row["coverage"].clone())}),next)
    }

    async fn catalog(&self) -> Result<Value> {
        let tree = self
            .request
            .query
            .as_ref()
            .map(|query| query::parse_draft(query).map_err(SearchError::Query))
            .transpose()?;
        let mut terms = Terms::default();
        if let Some(tree) = &tree {
            terms.prepare(self.guard, tree).await?;
        }
        let (members, more) = self.members(512, false).await?;
        let mut entries = Vec::new();
        let mut unknown = 0;
        let mut next = None;
        let mut previous = self.position().and_then(|pos| pos.id.clone());
        let mut read_budget = READ_BYTES;
        let mut comparison_budget = COMPARE_BYTES;
        for (id, facts) in members {
            let exact = id.to_string();
            if self.request.includes(&id, &facts) {
                let mut body = None;
                let mut lexemes = None;
                let mut trigrams = None;
                if terms.body
                    && let Some(length) = self.guard.public_length(&id).await?
                {
                    let comparison = length.saturating_mul(terms.exact_count as u64);
                    if length > read_budget || comparison > comparison_budget {
                        next = previous.clone().map(|id| Position {
                            id: Some(id),
                            ..Position::default()
                        });
                        break;
                    }
                    read_budget -= length;
                    comparison_budget -= comparison;
                    body = self.guard.search_bytes(&id).await?;
                    if terms.exact_count > 0 && body.is_some() {
                        trigrams = self.guard.public_trigrams(&id).await?;
                    }
                    if terms.body_tokens && body.is_some() {
                        lexemes = self.guard.public_lexemes(&id).await?;
                    }
                }
                let title_words = if terms.title_tokens {
                    if let Some(title) = facts["title"].as_str() {
                        Some(self.guard.tokens(title).await?)
                    } else {
                        None
                    }
                } else {
                    None
                };
                let evidence = SearchEvidence {
                    id: &id,
                    facts: &facts,
                    body: body.as_deref(),
                    lexemes: lexemes.as_deref(),
                    trigrams: trigrams.as_deref(),
                    title_words: title_words.as_deref(),
                    terms: &terms,
                };
                let matched = tree
                    .as_ref()
                    .map_or(Some(true), |tree| evidence.evaluate(tree));
                if matched.is_none() {
                    unknown += 1;
                }
                if matched == Some(true) {
                    if entries.len() == self.request.limit() {
                        next = previous.clone().map(|id| Position {
                            id: Some(id),
                            ..Position::default()
                        });
                        break;
                    }
                    let mut item = doc(&id, facts.clone());
                    if self.request.include_snippets == Some(true)
                        && self.guard.permits_match_coordinates(&id).await?
                        && let Some((mode, needle)) =
                            evidence.witness(tree.as_ref().expect("search query"), true)
                        && let Some(bytes) = evidence.body
                        && let Some(found) = match mode {
                            Match::Exact => memchr::memmem::find(bytes, needle.as_bytes())
                                .map(|start| start..start + needle.len()),
                            Match::Token => snippets::token_ranges(
                                self.guard.transaction(),
                                bytes,
                                needle,
                                |_| true,
                            )
                            .await?
                            .and_then(|ranges| ranges.into_iter().next()),
                        }
                    {
                        let range = ByteRange::new(found.start as i64, found.end as i64)
                            .expect("verified range");
                        item["match_range"] = json!([range.start(), range.end()]);
                        if let Some(length) = self.guard.public_length(&id).await?
                            && length <= read_budget
                        {
                            read_budget -= length;
                            if let Some(excerpt) = self
                                .guard
                                .disclosure(
                                    &id,
                                    DraftFormat::Txt,
                                    Operation::Excerpt,
                                    Some(range),
                                    8192,
                                )
                                .await?
                            {
                                item["snippet"] = super::encode(excerpt);
                            }
                        }
                    }
                    entries.push(item);
                    if !(self.fits)(&self.response(
                        json!({"items":entries,"coverage":"partial","unknown":unknown}),
                        Some(Position {
                            id: Some(exact.clone()),
                            ..Position::default()
                        }),
                    )?) {
                        entries.pop();
                        if entries.is_empty() {
                            return Err(SearchError::ResourceLimit.into());
                        }
                        next = previous.clone().map(|id| Position {
                            id: Some(id),
                            ..Position::default()
                        });
                        break;
                    }
                }
            }
            previous = Some(exact);
        }
        if more && next.is_none() {
            next = previous.map(|id| Position {
                id: Some(id),
                ..Position::default()
            });
        }
        self.response(
            json!({"items":entries,"coverage":"partial","unknown":unknown}),
            next,
        )
    }

    async fn members(
        &self,
        cap: i64,
        resume_inside: bool,
    ) -> Result<(Vec<(DraftRevisionId, Value)>, bool)> {
        let id = self
            .position()
            .and_then(|pos| pos.id.as_deref())
            .and_then(DraftRevisionId::new);
        let after = id.as_ref().map_or(("", -1), |id| {
            (
                id.name().as_str(),
                i16::from(id.revision().get()) - i16::from(resume_inside),
            )
        });
        let mut members = self
            .guard
            .public_members(self.request.series.as_deref(), after, cap + 1)
            .await?;
        let more = members.len() > cap as usize;
        members.truncate(cap as usize);
        Ok((members, more))
    }

    async fn scan(&self) -> Result<Value> {
        if !self.service.rg.available() {
            return Err(SearchError::SandboxUnavailable.into());
        }
        let permit = self.service.rg.draft_permit()?;
        let deadline = self.deadline.min(Instant::now() + Duration::from_secs(5));
        let params = self.request;
        let pattern = || Pattern {
            text: params.pattern.as_deref().expect("validated pattern"),
            literal: matches!(params.mode, Some(Mode::Literal)),
            sensitive: params.case_sensitive.unwrap_or(true),
            multiline: params.multiline.unwrap_or(false),
        };
        let inside = self.position().is_some_and(|pos| pos.match_end.is_some());
        let (members, more) = self.members(128, inside).await?;
        let mut output_budget = worker::OUTPUT_BYTES;
        let mut charge = 0;
        let mut matches = Vec::new();
        let mut omitted = 0;
        let mut next = None;
        let mut previous = self.position().and_then(|pos| pos.id.clone());
        let (_caller, mut cancelled) = watch::channel(());
        'documents: for (id, facts) in members {
            let exact = id.to_string();
            if !params.includes(&id, &facts) {
                previous = Some(exact);
                continue;
            }
            let allowed = self.guard.permits_match_coordinates(&id).await?;
            let length = if allowed {
                self.guard.public_length(&id).await?
            } else {
                None
            };
            let Some(length) = length else {
                omitted += 1;
                previous = Some(exact);
                continue;
            };
            if charge + length > READ_BYTES {
                next = previous.clone().map(|id| Position {
                    id: Some(id),
                    ..Position::default()
                });
                break;
            }
            charge += length;
            let Some(bytes) = self.guard.search_bytes(&id).await? else {
                omitted += 1;
                previous = Some(exact);
                continue;
            };
            let after = self
                .position()
                .filter(|pos| pos.id.as_ref() == Some(&exact))
                .and_then(|pos| pos.match_end.map(|end| (pos.byte as usize, end as usize)));
            let mut output = Output {
                remaining: output_budget,
                wanted: params.limit() + 1,
                matches: vec![],
                after,
            };
            let scanned = worker::scan(
                pattern(),
                &bytes,
                &mut output,
                deadline,
                &mut cancelled,
                Some((self.guard.worker_fence()?, permit.clone())),
            )
            .await;
            match scanned {
                Ok(()) => {}
                Err(worker::WorkerError::Budget)
                    if previous.is_some() && Some(&exact) != previous.as_ref() =>
                {
                    next = resume_match(&exact, None, &previous);
                    break;
                }
                Err(error) => return Err(super::super::rg::worker_error(error).into()),
            }
            output_budget = output.remaining;
            let mut last = after;
            for hit in output.matches {
                if matches.len() == params.limit() {
                    next = resume_match(&exact, last, &previous);
                    break 'documents;
                }
                let mut entry = json!({"id":exact,"source_url":format!("https://www.ietf.org/archive/id/{}",id.filename(DraftFormat::Txt)),
                    "match_range":[hit.start,hit.end],"line_number":hit.line_number,"end_line_number":hit.end_line_number});
                if hit.start < hit.end && charge + length <= READ_BYTES {
                    let context = context_range(
                        &bytes,
                        hit.start..hit.end,
                        params.context_lines.unwrap_or_default(),
                    );
                    let match_range = hit.start..hit.end;
                    let fallback = (context != match_range).then_some(match_range);
                    for candidate in std::iter::once(context).chain(fallback) {
                        if charge + length > READ_BYTES {
                            break;
                        }
                        charge += length;
                        let range = ByteRange::new(candidate.start as i64, candidate.end as i64)
                            .expect("worker range");
                        if let Some(excerpt) = self
                            .guard
                            .disclosure(
                                &id,
                                DraftFormat::Txt,
                                Operation::Excerpt,
                                Some(range),
                                8192,
                            )
                            .await?
                        {
                            entry["snippet"] = super::encode(excerpt);
                            break;
                        }
                    }
                }
                matches.push(entry);
                if !(self.fits)(&self.response(
                    json!({"matches":matches,"coverage":"partial","omitted":omitted}),
                    resume_match(&exact, Some((hit.start, hit.end)), &previous),
                )?) {
                    matches.pop();
                    if matches.is_empty() {
                        return Err(SearchError::ResourceLimit.into());
                    }
                    next = resume_match(&exact, last, &previous);
                    break 'documents;
                }
                last = Some((hit.start, hit.end));
            }
            previous = Some(exact);
        }
        if more && next.is_none() {
            next = previous.map(|id| Position {
                id: Some(id),
                ..Position::default()
            });
        }
        self.response(
            json!({"matches":matches,"coverage":"partial","omitted":omitted}),
            next,
        )
    }
}

fn resume_match(
    id: &str,
    last: Option<(usize, usize)>,
    previous: &Option<String>,
) -> Option<Position> {
    last.map(|(start, end)| Position {
        id: Some(id.into()),
        byte: start as u64,
        match_end: Some(end as u64),
    })
    .or_else(|| {
        previous.clone().map(|id| Position {
            id: Some(id),
            ..Position::default()
        })
    })
}

fn context_range(bytes: &[u8], hit: Range<usize>, lines: usize) -> Range<usize> {
    if lines == 0 {
        return hit;
    }
    let first = bytes[..hit.start]
        .iter()
        .enumerate()
        .rev()
        .filter(|(_, b)| **b == b'\n')
        .nth(lines)
        .map_or(0, |(index, _)| index + 1);
    let last = bytes[hit.end..]
        .iter()
        .enumerate()
        .filter(|(_, b)| **b == b'\n')
        .nth(lines)
        .map_or(bytes.len(), |(index, _)| hit.end + index + 1);
    first..last
}

#[derive(Default)]
struct Terms {
    body: bool,
    body_tokens: bool,
    title_tokens: bool,
    exact_count: usize,
    tokens: std::collections::BTreeMap<String, Vec<String>>,
}

impl Terms {
    async fn prepare(&mut self, guard: &DraftReadGuard<'_>, tree: &Expr<DraftLeaf>) -> Result<()> {
        let mut nodes = vec![tree];
        let mut token_count = 0;
        while let Some(node) = nodes.pop() {
            match node {
                Expr::Not(child) => nodes.push(child),
                Expr::And(children) | Expr::Or(children) => nodes.extend(children),
                Expr::Predicate(DraftLeaf::Text(field, mode, value), span) => {
                    self.body |= *field == Field::Fulltext;
                    if *mode == Match::Exact {
                        if *field == Field::Fulltext {
                            self.exact_count += 1;
                        }
                        if value.is_empty() {
                            return Err(SearchError::Query(query::QueryError::new(
                                "invalid_query_syntax",
                                "Empty literal",
                                span.clone(),
                            ))
                            .into());
                        }
                    } else {
                        match field {
                            Field::Fulltext => self.body_tokens = true,
                            Field::Title => self.title_tokens = true,
                        }
                        if !self.tokens.contains_key(value) {
                            let tokens = guard.tokens(value).await?;
                            token_count += tokens.len();
                            if tokens.is_empty() || token_count > 64 {
                                return Err(SearchError::Query(query::QueryError::new(
                                    "invalid_query_syntax",
                                    "Expected one to 64 searchable lexemes",
                                    span.clone(),
                                ))
                                .into());
                            }
                            self.tokens.insert(value.clone(), tokens);
                        }
                    }
                }
                Expr::Predicate(..) => {}
            }
        }
        Ok(())
    }
}

struct SearchEvidence<'a> {
    id: &'a DraftRevisionId,
    facts: &'a Value,
    body: Option<&'a [u8]>,
    lexemes: Option<&'a [String]>,
    trigrams: Option<&'a [i64]>,
    title_words: Option<&'a [String]>,
    terms: &'a Terms,
}

impl SearchEvidence<'_> {
    fn evaluate(&self, tree: &Expr<DraftLeaf>) -> Option<bool> {
        match tree {
            Expr::Not(child) => self.evaluate(child).map(|value| !value),
            Expr::And(children) => logic(children.iter().map(|child| self.evaluate(child)), false),
            Expr::Or(children) => logic(children.iter().map(|child| self.evaluate(child)), true),
            Expr::Predicate(leaf, _) => match leaf {
                DraftLeaf::Id(true, id) => Some(*id == self.id.to_string()),
                DraftLeaf::Id(false, name) => Some(name == self.id.name().as_str()),
                DraftLeaf::Status(name, target) => {
                    self.facts[name].as_bool().map(|value| value == *target)
                }
                DraftLeaf::Link(kind, target_kind, target) => {
                    let (kind, direction) = if kind == "replaced_by" {
                        ("replaces", "incoming")
                    } else {
                        (kind.as_str(), "outgoing")
                    };
                    links(self.facts)
                        .any(|edge| {
                            edge["kind"] == kind
                                && edge["direction"] == direction
                                && edge[if target_kind == "rfc" {
                                    "target_rfc"
                                } else {
                                    "target_series"
                                }] == *target
                        })
                        .then_some(true)
                }
                DraftLeaf::Text(field, Match::Exact, needle) => {
                    let haystack = match field {
                        Field::Title => self.facts["title"].as_str()?.as_bytes(),
                        Field::Fulltext => self.body?,
                    };
                    if *field == Field::Fulltext
                        && self.trigrams.is_some_and(|grams| {
                            needle.as_bytes().windows(3).any(|window| {
                                grams
                                    .binary_search(&i64::from(rfc_storage::byte_index::gram([
                                        window[0], window[1], window[2],
                                    ])))
                                    .is_err()
                            })
                        })
                    {
                        return Some(false);
                    }
                    Some(memchr::memmem::find(haystack, needle.as_bytes()).is_some())
                }
                DraftLeaf::Text(field, Match::Token, query) => {
                    let words = match field {
                        Field::Title => self.title_words?,
                        Field::Fulltext => self.lexemes?,
                    };
                    Some(
                        self.terms.tokens[query]
                            .iter()
                            .all(|word| words.contains(word)),
                    )
                }
            },
        }
    }

    fn witness<'a>(&self, tree: &'a Expr<DraftLeaf>, expected: bool) -> Option<(Match, &'a str)> {
        if self.evaluate(tree) != Some(expected) {
            return None;
        }
        match tree {
            Expr::Not(child) => self.witness(child, !expected),
            Expr::And(children) | Expr::Or(children) => children
                .iter()
                .find_map(|child| self.witness(child, expected)),
            Expr::Predicate(DraftLeaf::Text(Field::Fulltext, mode, needle), _) if expected => {
                Some((*mode, needle))
            }
            _ => None,
        }
    }
}

fn logic(values: impl Iterator<Item = Option<bool>>, shortcut: bool) -> Option<bool> {
    let mut unknown = false;
    for value in values {
        match value {
            Some(value) if value == shortcut => return Some(shortcut),
            None => unknown = true,
            _ => {}
        }
    }
    (!unknown).then_some(!shortcut)
}
