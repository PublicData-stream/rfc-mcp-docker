use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use rfc_core::{BlobDigest, GenerationId, RfcNumber};
use rfc_storage::postgres::{
    GenerationReadGuard, GenerationSelection, GenerationUnavailable, PoolClass, PoolError,
    ReadOutcome, ServePool,
};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::Semaphore,
    time::{Instant, timeout_at},
};
use tokio_postgres::error::SqlState;

use crate::{
    cursor::{Cursor, CursorKey, MAX_AGE_SECONDS},
    query::{self, Predicate, QueryError},
    snippets::{self, Source},
    sql::{self, Plan, Strategy},
};

const DEFAULT_LIMIT: u16 = 20;
const MAX_LIMIT: u16 = 100;
const MAX_DOCUMENTS: usize = 512;
const BATCH: usize = 32;
const HYDRATION_BATCH: usize = 8;
const MAX_RESPONSE_BYTES: usize = 256 * 1024;
const RESPONSE_HEADROOM: usize = 1024;
const DEADLINE: Duration = Duration::from_secs(15);
const SNIPPET_CACHE_BYTES: usize = 8 * 1024 * 1024;

/// Server-selected exact full-text limits. Native searches use their existing limits.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExactProfile {
    #[default]
    Legacy,
    Conservative,
    Expanded,
}

impl ExactProfile {
    fn limits(self) -> Limits {
        let (documents, opens, read, comparison, batch) = match self {
            Self::Legacy => (
                MAX_DOCUMENTS,
                MAX_DOCUMENTS + usize::from(MAX_LIMIT),
                32,
                512,
                BATCH,
            ),
            Self::Conservative => (4096, 1024, 64, 1024, 64),
            Self::Expanded => (16384, 4096, 128, 2048, 128),
        };
        Limits {
            documents,
            opens,
            read: read * 1024 * 1024,
            comparison: comparison * 1024 * 1024,
            batch,
        }
    }
}

#[derive(Clone, Copy)]
struct Limits {
    documents: usize,
    opens: usize,
    read: usize,
    comparison: usize,
    batch: usize,
}

fn required_grams(patterns: &[memchr::memmem::Finder<'_>]) -> (Vec<i32>, Vec<i32>) {
    let mut slots = Vec::new();
    let mut grams = Vec::new();
    for (slot, pattern) in patterns.iter().enumerate() {
        let unique: Vec<_> = pattern
            .needle()
            .windows(3)
            .map(|window| rfc_storage::byte_index::gram([window[0], window[1], window[2]]))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let count = unique.len().min(8);
        for position in 0..count {
            slots.push(i32::try_from(slot).expect("query limits bound slots"));
            grams.push(unique[position * unique.len() / count]);
        }
    }
    (slots, grams)
}

#[cfg(feature = "phase4-fixtures")]
tokio::task_local! {
    static FIXTURE_SEARCH: FixtureSearch;
}

#[cfg(feature = "phase4-fixtures")]
struct FixtureSearch {
    original_bytes: std::cell::Cell<usize>,
    original_opens: std::cell::Cell<usize>,
    force_spill: bool,
}

#[derive(Debug)]
pub enum SearchError {
    InvalidArguments,
    RfcNotFound,
    DraftNotFound,
    SectionNotFound,
    AmbiguousSection(Vec<String>),
    InvalidByteRange,
    InvalidUtf8Boundary,
    UnsupportedSourceEncoding,
    SourcePolicyRestricted,
    SourceUnavailable,
    Query(QueryError),
    InvalidLimit,
    CursorInvalid,
    CursorExpired,
    GenerationUnavailable,
    CorpusNotReady,
    InvalidRegex,
    SandboxUnavailable,
    Cancelled,
    Deadline,
    ResourceLimit,
    Unavailable,
}

impl SearchError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidArguments => "invalid_arguments",
            Self::RfcNotFound => "rfc_not_found",
            Self::DraftNotFound => "draft_not_found",
            Self::SectionNotFound => "section_not_found",
            Self::AmbiguousSection(_) => "ambiguous_section",
            Self::InvalidByteRange => "invalid_byte_range",
            Self::InvalidUtf8Boundary => "invalid_utf8_boundary",
            Self::UnsupportedSourceEncoding => "unsupported_source_encoding",
            Self::SourcePolicyRestricted => "source_policy_restricted",
            Self::SourceUnavailable => "source_unavailable",
            Self::Query(error) => error.code,
            Self::InvalidLimit => "resource_limit_exceeded",
            Self::CursorInvalid => "cursor_invalid",
            Self::CursorExpired => "cursor_expired",
            Self::GenerationUnavailable => "generation_unavailable",
            Self::CorpusNotReady => "corpus_not_ready",
            Self::InvalidRegex => "invalid_regex",
            Self::SandboxUnavailable => "sandbox_unavailable",
            Self::Cancelled => "deadline_exceeded",
            Self::Deadline => "deadline_exceeded",
            Self::ResourceLimit => "resource_limit_exceeded",
            Self::Unavailable => "search_unavailable",
        }
    }
}

impl fmt::Display for SearchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Self::Query(error) = self {
            return error.fmt(f);
        }
        let message = match self {
            Self::InvalidArguments => "Check the tool schema and send a single valid selection",
            Self::RfcNotFound => "Choose an RFC with original TXT in this generation",
            Self::DraftNotFound => "Choose an exact revision from draft_list or draft_history",
            Self::SectionNotFound => {
                "Use table to find an indexed section or try an explicit range"
            }
            Self::AmbiguousSection(_) => {
                "Choose a candidate section ID instead of the heading text"
            }
            Self::InvalidByteRange => "Use zero-based half-open byte offsets within the original",
            Self::InvalidUtf8Boundary => "Choose UTF-8 character boundaries or request base64",
            Self::UnsupportedSourceEncoding => "Request base64 for this original",
            Self::SourcePolicyRestricted => "Use the official source URL for this selection",
            Self::SourceUnavailable => {
                "The original could not be verified; use the official source URL"
            }
            Self::Query(_) => unreachable!(),
            Self::InvalidLimit => "Choose a page limit from 1 to 100",
            Self::CursorInvalid => "Restart with the original search arguments and no cursor",
            Self::CursorExpired | Self::GenerationUnavailable => {
                "Restart the search without a cursor"
            }
            Self::CorpusNotReady => "Retry when a corpus generation is published",
            Self::InvalidRegex => "Use a valid single-line default-engine regular expression",
            Self::SandboxUnavailable => "The ripgrep worker sandbox is unavailable",
            Self::Cancelled => "Search was cancelled",
            Self::Deadline => "Retry with a narrower query",
            Self::ResourceLimit => "Search exceeded its resource budget. Try a narrower query",
            Self::Unavailable => "Search is temporarily unavailable",
        };
        write!(f, "{}: {message}", self.code())
    }
}

impl std::error::Error for SearchError {}

impl From<QueryError> for SearchError {
    fn from(error: QueryError) -> Self {
        Self::Query(error)
    }
}

impl From<tokio_postgres::Error> for SearchError {
    fn from(error: tokio_postgres::Error) -> Self {
        match error.code() {
            Some(code)
                if *code == SqlState::QUERY_CANCELED || *code == SqlState::LOCK_NOT_AVAILABLE =>
            {
                Self::Deadline
            }
            Some(code) if *code == SqlState::CONFIGURATION_LIMIT_EXCEEDED => Self::ResourceLimit,
            _ => Self::Unavailable,
        }
    }
}

pub(crate) fn repository_error(
    error: Box<dyn std::error::Error + Send + Sync>,
    pinned: bool,
) -> SearchError {
    if let Some(pool_error) = error.downcast_ref::<PoolError>() {
        return match pool_error {
            PoolError::Exhausted => SearchError::ResourceLimit,
            PoolError::Deadline => SearchError::Deadline,
            PoolError::Unavailable => SearchError::Unavailable,
        };
    }
    if error.is::<GenerationUnavailable>() {
        return if pinned {
            SearchError::GenerationUnavailable
        } else {
            SearchError::CorpusNotReady
        };
    }
    if error.is::<tokio::time::error::Elapsed>() {
        return SearchError::Deadline;
    }
    match error.downcast::<SearchError>() {
        Ok(error) => *error,
        Err(error) => error
            .downcast::<tokio_postgres::Error>()
            .map_or(SearchError::Unavailable, |error| (*error).into()),
    }
}

pub(crate) fn clean_rejection<T>(
    error: Box<dyn std::error::Error + Send + Sync>,
) -> rfc_storage::postgres::Result<ReadOutcome<T>> {
    match error.downcast_ref::<SearchError>() {
        Some(SearchError::Unavailable | SearchError::Cancelled | SearchError::Deadline) | None => {
            Err(error)
        }
        Some(_) => Ok(ReadOutcome::Rejected(error)),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchRequest {
    pub query: String,
    pub limit: Option<u16>,
    pub cursor: Option<String>,
    #[serde(default)]
    pub include_snippets: bool,
}

#[derive(Debug, Serialize)]
pub struct SearchPage {
    pub schema_version: u16,
    pub generation_id: String,
    pub publication_sequence: String,
    pub hits: Vec<Hit>,
    pub coverage: Coverage,
    pub scan_truncated: bool,
    pub response_truncated: bool,
    pub next_cursor: Option<String>,
    pub notice_groups: Vec<NoticeGroup>,
}

#[derive(Debug, Default, Serialize)]
pub struct Coverage {
    pub evaluated: usize,
    pub unknown: usize,
    pub unknown_text: usize,
    pub unknown_relationships: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unknown_metadata: Option<usize>,
    pub catalog_only: Option<i32>,
    pub snippets_omitted: usize,
    pub warnings: Vec<&'static str>,
}

#[derive(Debug, Serialize)]
pub struct Hit {
    pub id: u32,
    pub title: String,
    pub stream: Option<String>,
    pub source_url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_verification: Option<crate::snippets::SourceVerification>,
    pub digest: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub excerpts: Vec<Excerpt>,
}

#[derive(Clone, Debug, Serialize)]
pub struct OriginalRange {
    pub start_byte: u64,
    pub end_byte: u64,
    #[serde(flatten)]
    pub(crate) representation: Representation,
}

#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub(crate) enum Representation {
    Text { content: String },
    Base64 { content_base64: String },
}

#[derive(Debug, Serialize)]
pub struct Excerpt {
    #[serde(flatten)]
    pub original: OriginalRange,
    pub encoding: &'static str,
    pub notice_group_id: String,
    pub match_range: [u64; 2],
}

#[derive(Debug, Serialize)]
pub struct NoticeGroup {
    pub id: String,
    pub rfc_id: u32,
    pub source_url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_verification: Option<crate::snippets::SourceVerification>,
    pub source_name: &'static str,
    pub stream: Option<String>,
    pub attribution: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub license: Option<rfc_storage::policy::License>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub policy: Option<NoticePolicy>,
    pub digest: String,
    pub notices: Vec<OriginalRange>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub(crate) included_in_whole: bool,
}

#[derive(Debug, Serialize)]
pub struct NoticePolicy {
    pub decision: rfc_storage::policy::Policy,
    pub approval_method: rfc_storage::policy::Method,
    pub rule_id: String,
}

pub struct Search {
    pub(crate) key: CursorKey,
    pub(crate) pool: ServePool,
    blocking_reads: Arc<Semaphore>,
    exact_requests: Semaphore,
    exact_profile: ExactProfile,
    use_byte_index: bool,
}

impl Search {
    /// Create a shared engine with its own dedicated cursor key.
    pub fn new(cursor_key: &[u8; 48], pool: ServePool) -> Self {
        Self::with_exact_profile(cursor_key, pool, ExactProfile::Legacy, true)
    }

    pub fn with_exact_profile(
        cursor_key: &[u8; 48],
        pool: ServePool,
        exact_profile: ExactProfile,
        use_byte_index: bool,
    ) -> Self {
        let permits = pool.public_capacity().saturating_sub(1).clamp(1, 2);
        Self {
            key: CursorKey::new(cursor_key),
            pool,
            blocking_reads: Arc::new(Semaphore::new(2)),
            exact_requests: Semaphore::new(permits),
            exact_profile,
            use_byte_index,
        }
    }

    pub async fn run(&self, request: SearchRequest) -> Result<SearchPage, SearchError> {
        self.run_with_budget(request, Instant::now() + DEADLINE, |page| {
            within_page_budget(page).unwrap_or(false)
        })
        .await
    }

    #[cfg(feature = "phase4-fixtures")]
    #[doc(hidden)]
    pub async fn measure_fixture(
        &self,
        request: SearchRequest,
        force_spill: bool,
    ) -> (Result<SearchPage, SearchError>, usize, usize) {
        let fixture = FixtureSearch {
            original_bytes: std::cell::Cell::new(0),
            original_opens: std::cell::Cell::new(0),
            force_spill,
        };
        FIXTURE_SEARCH
            .scope(fixture, async {
                let page = self.run(request).await;
                (
                    page,
                    FIXTURE_SEARCH.with(|fixture| fixture.original_bytes.get()),
                    FIXTURE_SEARCH.with(|fixture| fixture.original_opens.get()),
                )
            })
            .await
    }

    /// The predicate reserves transport framing and continuation space as needed.
    pub async fn run_with_budget(
        &self,
        request: SearchRequest,
        deadline: Instant,
        fits: impl Fn(&SearchPage) -> bool + Send + Sync,
    ) -> Result<SearchPage, SearchError> {
        timeout_at(deadline, self.run_bounded(request, deadline, &fits))
            .await
            .map_err(|_| SearchError::Deadline)?
    }

    #[cfg(feature = "phase4-fixtures")]
    #[doc(hidden)]
    pub async fn explain_fixture(query: &str) -> Result<Vec<String>, SearchError> {
        let mut plan = Plan::new(query::parse(query)?);
        let reader = rfc_storage::postgres::Reader::connect()
            .await
            .map_err(|error| repository_error(error, false))?;
        reader
            .with_generation(GenerationSelection::Active, async |guard| {
                let generation = i64::try_from(guard.generation().get())?;
                let tx = guard.transaction();
                plan.normalize(tx).await?;
                if matches!(plan.strategy(), Strategy::Native) {
                    sql::configure_native(tx).await?;
                    let evaluation = plan.compile_native();
                    let statement = format!("EXPLAIN (ANALYZE, BUFFERS) {}", evaluation.sql);
                    return Ok(tx
                        .query(
                            &statement,
                            &evaluation.bind([&generation, &0_i32, &20_i64, &false]),
                        )
                        .await?
                        .iter()
                        .map(|row| row.get(0))
                        .collect());
                }
                let evaluation = plan.compile();
                let ids: Vec<i32> = tx
                    .query(sql::WINDOW, &[&generation, &0_i32, &(BATCH as i64)])
                    .await?
                    .iter()
                    .map(|row| row.get(0))
                    .collect();
                let through = ids.last().copied().unwrap_or(0);
                let raw = vec![vec![2_u8; plan.exact.len()]; ids.len()];
                let statement = format!("EXPLAIN (ANALYZE, BUFFERS) {}", evaluation.sql);
                Ok(tx
                    .query(
                        &statement,
                        &evaluation.bind([&generation, &0_i32, &through, &ids, &raw]),
                    )
                    .await?
                    .iter()
                    .map(|row| row.get(0))
                    .collect())
            })
            .await
            .map_err(|error| repository_error(error, false))
    }

    async fn run_bounded(
        &self,
        request: SearchRequest,
        deadline: Instant,
        fits: &(impl Fn(&SearchPage) -> bool + Sync),
    ) -> Result<SearchPage, SearchError> {
        let limit = request.limit.unwrap_or(DEFAULT_LIMIT);
        if !(1..=MAX_LIMIT).contains(&limit) {
            return Err(SearchError::InvalidLimit);
        }
        let plan = Plan::new(query::parse(&request.query)?);
        let _exact = if matches!(plan.strategy(), Strategy::Hybrid)
            && (self.use_byte_index || !matches!(self.exact_profile, ExactProfile::Legacy))
        {
            Some(
                self.exact_requests
                    .try_acquire()
                    .map_err(|_| SearchError::ResourceLimit)?,
            )
        } else {
            None
        };
        let fingerprint = plan.fingerprint(limit, request.include_snippets);
        let now = unix_time()?;
        let cursor = request
            .cursor
            .as_deref()
            .map(|encoded| self.key.decode(encoded, &fingerprint, now))
            .transpose()?;
        let selection = match &cursor {
            Some(cursor) => GenerationSelection::Pinned(
                GenerationId::new(cursor.generation).ok_or(SearchError::CursorInvalid)?,
            ),
            None => GenerationSelection::Active,
        };
        let mut scan = Scan {
            options: PageOptions {
                limit,
                include_snippets: request.include_snippets,
            },
            budget: Budget::new(match plan.strategy() {
                Strategy::Native => ExactProfile::Legacy.limits(),
                Strategy::Hybrid => self.exact_profile.limits(),
            }),
            plan,
            deadline,
            fits,
        };
        self.read_generation(selection, deadline, async |guard| {
            if cursor
                .as_ref()
                .is_some_and(|value| value.rights_epoch != guard.rights_epoch())
            {
                return Err(SearchError::CursorExpired.into());
            }
            let generation =
                i64::try_from(guard.generation().get()).map_err(|_| SearchError::Unavailable)?;
            let sequence = cursor
                .as_ref()
                .map_or(guard.publication_sequence(), |value| value.sequence);
            let expiry = cursor
                .as_ref()
                .map_or(now + MAX_AGE_SECONDS, |value| value.expiry);
            let after = cursor.as_ref().map_or(0, |value| value.after);
            let (mut page, stop) = scan.run(self, guard, generation, sequence, after).await?;
            if let Some(after) = stop {
                if expiry <= unix_time()? {
                    return Err(SearchError::CursorExpired.into());
                }
                page.next_cursor = Some(self.key.encode(&Cursor::new(
                    fingerprint,
                    generation,
                    sequence,
                    after,
                    expiry,
                    guard.rights_epoch(),
                ))?);
            }
            if serialized_size(&page)? > MAX_RESPONSE_BYTES {
                return Err(SearchError::ResourceLimit.into());
            }
            Ok(page)
        })
        .await
    }

    pub(crate) async fn read_generation<T>(
        &self,
        selection: GenerationSelection,
        deadline: Instant,
        operation: impl for<'a, 'b> AsyncFnOnce(
            &'a GenerationReadGuard<'b>,
        ) -> rfc_storage::postgres::Result<T>,
    ) -> Result<T, SearchError> {
        self.pool
            .with_generation(
                PoolClass::Public,
                deadline,
                selection,
                async |guard| match operation(guard).await {
                    Ok(value) => Ok(ReadOutcome::Complete(value)),
                    Err(error) => clean_rejection(error),
                },
            )
            .await
            .map_err(|error| {
                repository_error(error, matches!(selection, GenerationSelection::Pinned(_)))
            })
    }

    pub(crate) async fn read_original<T: Send + 'static>(
        &self,
        guard: &GenerationReadGuard<'_>,
        id: RfcNumber,
        length: usize,
        process: impl FnOnce(Vec<u8>) -> T + Send + 'static,
    ) -> Result<Option<T>, SearchError> {
        let permit = self
            .blocking_reads
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| SearchError::Unavailable)?;
        #[cfg(feature = "phase4-fixtures")]
        let _ = FIXTURE_SEARCH.try_with(|fixture| {
            fixture.original_opens.set(fixture.original_opens.get() + 1);
        });
        let original = match guard.open_original(id).await {
            Ok(file) => file,
            Err(error) if error.is::<std::io::Error>() => return Ok(None),
            Err(error) => return Err(repository_error(error, true)),
        };
        Self::verify_original(permit, original, length, process).await
    }

    async fn read_selected<T: Send + 'static>(
        &self,
        guard: &GenerationReadGuard<'_>,
        digest: BlobDigest,
        length: usize,
        process: impl FnOnce(Vec<u8>) -> T + Send + 'static,
    ) -> Result<Option<T>, SearchError> {
        let permit = self
            .blocking_reads
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| SearchError::Unavailable)?;
        #[cfg(feature = "phase4-fixtures")]
        let _ = FIXTURE_SEARCH.try_with(|fixture| {
            fixture.original_opens.set(fixture.original_opens.get() + 1);
        });
        let Ok(original) = guard.open_selected_original(digest) else {
            return Ok(None);
        };
        Self::verify_original(permit, original, length, process).await
    }

    async fn verify_original<T: Send + 'static>(
        permit: tokio::sync::OwnedSemaphorePermit,
        original: rfc_storage::postgres::GuardedOriginal,
        length: usize,
        process: impl FnOnce(Vec<u8>) -> T + Send + 'static,
    ) -> Result<Option<T>, SearchError> {
        #[cfg(feature = "phase4-fixtures")]
        let _ = FIXTURE_SEARCH.try_with(|fixture| {
            let bytes = &fixture.original_bytes;
            bytes.set(bytes.get() + length);
        });
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            original.read_verified(length).ok().map(process)
        })
        .await
        .map_err(|_| SearchError::Unavailable)
    }
}

pub(crate) fn unix_time() -> Result<u64, SearchError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(|_| SearchError::Unavailable)
}

struct Budget {
    limits: Limits,
    opens: usize,
    bytes_read: usize,
    bytes_compared: usize,
}

impl Budget {
    fn new(limits: Limits) -> Self {
        Self {
            limits,
            opens: 0,
            bytes_read: 0,
            bytes_compared: 0,
        }
    }

    fn charge(&mut self, bytes: usize, comparisons: usize) -> bool {
        // Verification can consume one extra byte to detect a growing file.
        self.reserve(bytes.saturating_add(1), bytes, comparisons, 1)
    }

    fn reserve(&mut self, reads: usize, bytes: usize, comparisons: usize, opens: usize) -> bool {
        let bytes_read = self.bytes_read.saturating_add(reads);
        let bytes_compared = self
            .bytes_compared
            .saturating_add(bytes.saturating_mul(comparisons));
        if bytes_read > self.limits.read
            || bytes_compared > self.limits.comparison
            || self.opens + opens > self.limits.opens
        {
            return false;
        }
        self.bytes_read = bytes_read;
        self.bytes_compared = bytes_compared;
        self.opens += opens;
        true
    }
}

struct PageOptions {
    limit: u16,
    include_snippets: bool,
}

struct Scan<'a> {
    options: PageOptions,
    plan: Plan,
    budget: Budget,
    deadline: Instant,
    fits: &'a (dyn Fn(&SearchPage) -> bool + Sync),
}

impl Scan<'_> {
    async fn run(
        &mut self,
        search: &Search,
        guard: &GenerationReadGuard<'_>,
        generation: i64,
        sequence: i64,
        after: i32,
    ) -> Result<(SearchPage, Option<i32>), SearchError> {
        let tx = guard.transaction();
        self.plan.normalize(tx).await?;
        let mut page = SearchPage {
            schema_version: 1,
            generation_id: generation.to_string(),
            publication_sequence: sequence.to_string(),
            hits: Vec::new(),
            coverage: Coverage {
                unknown_metadata: self.plan.has_status().then_some(0),
                ..Coverage::default()
            },
            scan_truncated: false,
            response_truncated: false,
            next_cursor: None,
            notice_groups: Vec::new(),
        };
        page.coverage.catalog_only = tx.query_opt(
            "SELECT jsonb_array_length(catalog_only) FROM generation_ingestion WHERE generation_id=$1",
            &[&generation],
        ).await?.map(|row| row.get(0));
        let mut after = after;
        let more = match self.plan.strategy() {
            Strategy::Native => {
                self.native(search, guard, generation, &mut after, &mut page)
                    .await?
            }
            Strategy::Hybrid => {
                self.hybrid(search, guard, generation, &mut after, &mut page)
                    .await?
            }
        };
        if page.coverage.unknown_text > 0 || page.coverage.unknown_relationships > 0 {
            page.coverage.warnings.push("incomplete_index");
        }
        if page.coverage.catalog_only != Some(0) {
            page.coverage.warnings.push("incomplete_catalog");
        }
        if page.coverage.snippets_omitted != 0 {
            page.coverage.warnings.push("snippets_omitted");
        }
        if page
            .coverage
            .unknown_metadata
            .is_some_and(|count| count > 0)
        {
            page.coverage.warnings.push("incomplete_metadata");
        }
        Ok((page, more.then_some(after)))
    }

    async fn native(
        &mut self,
        search: &Search,
        guard: &GenerationReadGuard<'_>,
        generation: i64,
        after: &mut i32,
        page: &mut SearchPage,
    ) -> Result<bool, SearchError> {
        let tx = guard.transaction();
        sql::configure_native(tx).await?;
        #[cfg(feature = "phase4-fixtures")]
        if FIXTURE_SEARCH
            .try_with(|fixture| fixture.force_spill)
            .unwrap_or(false)
        {
            tx.batch_execute("SET LOCAL work_mem='64kB'").await?;
        }
        let evaluation = self.plan.compile_native();
        let limit = i64::from(self.options.limit);
        let rows = tx
            .query(
                &evaluation.sql,
                &evaluation.bind([&generation, &*after, &limit, &self.options.include_snippets]),
            )
            .await?;
        let candidates: Vec<_> = rows
            .iter()
            .map_while(|row| row.get::<_, Option<i32>>(0).map(|id| (id, row)))
            .collect();
        let limit = usize::from(self.options.limit);
        let more = candidates.len() > limit;
        let selected = &candidates[..candidates.len().min(limit)];
        if !selected.is_empty() {
            let hydrate = tx.prepare(sql::HYDRATE).await?;
            for chunk in selected.chunks(HYDRATION_BATCH) {
                let ids: Vec<_> = chunk.iter().map(|(id, _)| *id).collect();
                let hydrated = tx
                    .query(
                        &hydrate,
                        &[&generation, &ids, &self.options.include_snippets],
                    )
                    .await?;
                if hydrated.len() != chunk.len() {
                    return Err(SearchError::Unavailable);
                }
                for (row, &(id, candidate)) in hydrated.iter().zip(chunk) {
                    let source = Source::from_row(row, guard)?;
                    if source.rfc.get() != id as u32 {
                        return Err(SearchError::Unavailable);
                    }
                    if !push_hit(page, &source, self.fits) {
                        if page.hits.is_empty() {
                            return Err(SearchError::ResourceLimit);
                        }
                        page.response_truncated = true;
                        return Ok(true);
                    }
                    if self.options.include_snippets {
                        let facts: Vec<Option<bool>> = candidate.try_get(1)?;
                        self.add_snippets(search, guard, &source, &facts, page, None)
                            .await?;
                    }
                    page.coverage.add_interval(candidate)?;
                    *after = id;
                }
            }
        }
        if !more && let Some(tail) = rows.get(selected.len()) {
            page.coverage.add_interval(tail)?;
        }
        Ok(more)
    }

    async fn hybrid(
        &mut self,
        search: &Search,
        guard: &GenerationReadGuard<'_>,
        generation: i64,
        after: &mut i32,
        page: &mut SearchPage,
    ) -> Result<bool, SearchError> {
        let tx = guard.transaction();
        let evaluation = self.plan.compile();
        let sql = tx.prepare(&evaluation.sql).await?;
        let window = tx.prepare(sql::WINDOW).await?;
        let patterns = Arc::new(
            self.plan
                .exact
                .iter()
                .map(|&slot| {
                    let Predicate::Text(_, _, literal) = &self.plan.leaves[slot].predicate else {
                        unreachable!()
                    };
                    memchr::memmem::Finder::new(literal.as_bytes()).into_owned()
                })
                .collect::<Vec<_>>(),
        );

        let (slots, grams) = required_grams(&patterns);
        let indexed = if search.use_byte_index
            && !grams.is_empty()
            && tx
                .query_one(
                    "SELECT EXISTS (SELECT FROM rfc.schema_migrations WHERE version=14)",
                    &[],
                )
                .await?
                .try_get::<_, bool>(0)?
            && tx
                .query_one(
                    "SELECT read_enabled FROM byte_index_control WHERE singleton",
                    &[],
                )
                .await?
                .try_get::<_, bool>(0)?
        {
            Some(tx.prepare(&sql::indexed_window()).await?)
        } else {
            None
        };

        let limits = self.budget.limits;
        let more = 'scan: loop {
            if page.coverage.evaluated > 0 && self.near_deadline() {
                page.scan_truncated = true;
                break true;
            }
            let count = (limits.documents - page.coverage.evaluated).min(limits.batch);
            let fetch = (count + 1) as i64;
            let rows = match &indexed {
                Some(indexed) => {
                    tx.query(indexed, &[&generation, &*after, &fetch, &slots, &grams])
                        .await?
                }
                None => tx.query(&window, &[&generation, &*after, &fetch]).await?,
            };
            if rows.is_empty() {
                break false;
            }
            if count == 0 {
                page.scan_truncated = true;
                break true;
            }

            let mut ids = Vec::new();
            let mut raw = Vec::new();
            let mut cut = false;
            let mut through = *after;
            let mut cached = BTreeMap::new();
            let mut cache_bytes = 0;
            for row in rows.iter().take(count) {
                if through != *after && self.near_deadline() {
                    cut = true;
                    break;
                }
                let id: i32 = row.get(0);
                if row.try_get::<_, bool>(2)? {
                    let length = usize::try_from(row.get::<_, i64>(1))
                        .map_err(|_| SearchError::Unavailable)?;
                    let digest = BlobDigest::from_bytes(
                        row.try_get::<_, &[u8]>(3)?
                            .try_into()
                            .map_err(|_| SearchError::Unavailable)?,
                    );
                    let mut negatives = vec![false; patterns.len()];
                    if indexed.is_some() {
                        for slot in row.try_get::<_, Vec<i32>>(4)? {
                            *negatives
                                .get_mut(slot as usize)
                                .ok_or(SearchError::Unavailable)? = true;
                        }
                    }
                    let comparisons = negatives.iter().filter(|negative| !**negative).count();
                    if !self.budget.charge(length, comparisons) {
                        cut = true;
                        break;
                    }
                    let patterns = Arc::clone(&patterns);
                    let keep_bytes = self.options.include_snippets
                        && length <= snippets::MAX_SOURCE_BYTES
                        && cache_bytes + length <= SNIPPET_CACHE_BYTES;
                    let result = search
                        .read_selected(guard, digest, length, move |bytes| {
                            let facts = patterns
                                .iter()
                                .zip(negatives)
                                .map(|(pattern, negative)| {
                                    u8::from(!negative && pattern.find(&bytes).is_some())
                                })
                                .collect::<Vec<_>>();
                            (facts, keep_bytes.then_some(bytes))
                        })
                        .await?;
                    let (facts, bytes) =
                        result.unwrap_or_else(|| (vec![2; self.plan.exact.len()], None));
                    if let Some(bytes) = bytes {
                        cache_bytes += bytes.len();
                        cached.insert(id, bytes);
                    }
                    ids.push(id);
                    raw.push(facts);
                }
                through = id;
            }
            if through == *after {
                if page.coverage.evaluated == 0 {
                    return Err(SearchError::ResourceLimit);
                }
                page.scan_truncated = true;
                break true;
            }
            let batch = tx
                .query(
                    &sql,
                    &evaluation.bind([&generation, &*after, &through, &ids, &raw]),
                )
                .await?;
            if batch.is_empty() || batch.last().map(|row| row.get::<_, i32>(0)) != Some(through) {
                return Err(SearchError::Unavailable);
            }
            for (index, row) in batch.iter().enumerate() {
                let truth: Option<bool> = row.try_get("matches")?;
                let facts: Vec<Option<bool>> = row.try_get("predicates")?;
                if truth == Some(true) {
                    let source = Source::from_row(row, guard)?;
                    if !push_hit(page, &source, self.fits) {
                        if page.hits.is_empty() {
                            return Err(SearchError::ResourceLimit);
                        }
                        page.response_truncated = true;
                        break 'scan true;
                    }
                    if self.options.include_snippets {
                        self.add_snippets(
                            search,
                            guard,
                            &source,
                            &facts,
                            page,
                            cached.remove(&row.get(0)),
                        )
                        .await?;
                    }
                }
                self.record_coverage(&mut page.coverage, truth, &facts);
                *after = row.get(0);
                if page.hits.len() == usize::from(self.options.limit) {
                    break 'scan index + 1 < rows.len();
                }
            }
            if cut {
                page.scan_truncated = true;
                break true;
            }
            if rows.len() <= count {
                break false;
            }
        };
        Ok(more)
    }

    fn near_deadline(&self) -> bool {
        Instant::now() + Duration::from_millis(500) >= self.deadline
    }

    fn record_coverage(
        &self,
        coverage: &mut Coverage,
        truth: Option<bool>,
        facts: &[Option<bool>],
    ) {
        let mut text = false;
        let mut relationships = false;
        let mut metadata = false;
        for (leaf, fact) in self.plan.leaves.iter().zip(facts) {
            if fact.is_none() {
                match leaf.predicate {
                    Predicate::Text(..) => text = true,
                    Predicate::Relation(..) | Predicate::Obsoleted(..) => relationships = true,
                    Predicate::Status(..) => metadata = true,
                }
            }
        }
        coverage.evaluated += 1;
        coverage.unknown += usize::from(truth.is_none());
        coverage.unknown_text += usize::from(text);
        coverage.unknown_relationships += usize::from(relationships);
        if let Some(count) = &mut coverage.unknown_metadata {
            *count += usize::from(metadata);
        }
    }

    async fn add_snippets(
        &mut self,
        search: &Search,
        guard: &GenerationReadGuard<'_>,
        source: &Source,
        facts: &[Option<bool>],
        page: &mut SearchPage,
        cached: Option<Vec<u8>>,
    ) -> Result<(), SearchError> {
        let mut witnesses = Vec::new();
        self.plan.logic.witnesses(facts, true, &mut witnesses);
        let literals = snippets::fulltext_witnesses(&self.plan, &witnesses);
        if literals.is_empty() {
            return Ok(());
        }
        if page.notice_groups.len() < 10
            && source.permits_search()
            && source.permits_excerpt()
            && source.length <= snippets::MAX_SOURCE_BYTES
        {
            let bytes = if let Some(bytes) = cached {
                self.budget
                    .reserve(0, source.length, literals.len(), 0)
                    .then_some(bytes)
            } else if self.budget.charge(source.length, literals.len()) {
                search
                    .read_original(guard, source.rfc, source.length, |bytes| bytes)
                    .await?
            } else {
                None
            };
            if let Some(bytes) = bytes
                && let Some((excerpts, notices)) =
                    snippets::collect(guard.transaction(), source, &bytes, &literals).await?
            {
                page.hits.last_mut().expect("hit was appended").excerpts = excerpts;
                page.notice_groups.push(notices);
                if (self.fits)(page) {
                    return Ok(());
                }
                page.hits
                    .last_mut()
                    .expect("hit was appended")
                    .excerpts
                    .clear();
                page.notice_groups.pop();
            }
        }
        page.coverage.snippets_omitted += 1;
        Ok(())
    }
}

impl Coverage {
    fn add_interval(&mut self, row: &tokio_postgres::Row) -> Result<(), SearchError> {
        for (field, column) in [
            (&mut self.evaluated, 2),
            (&mut self.unknown, 3),
            (&mut self.unknown_text, 4),
            (&mut self.unknown_relationships, 5),
        ] {
            *field += usize::try_from(row.try_get::<_, i64>(column)?)
                .map_err(|_| SearchError::Unavailable)?;
        }
        if let Some(count) = &mut self.unknown_metadata {
            *count +=
                usize::try_from(row.try_get::<_, i64>(6)?).map_err(|_| SearchError::Unavailable)?;
        }
        Ok(())
    }
}

fn push_hit(page: &mut SearchPage, source: &Source, fits: &dyn Fn(&SearchPage) -> bool) -> bool {
    let Some(title) = &source.title else {
        return false;
    };
    page.hits.push(Hit {
        id: source.rfc.get(),
        title: title.clone(),
        stream: source.stream.clone(),
        source_url: source.url.clone(),
        source_verification: source.verification.clone(),
        digest: source.digest.to_string(),
        excerpts: Vec::new(),
    });
    if fits(page) {
        return true;
    }
    page.hits.pop();
    false
}

fn serialized_size(page: &SearchPage) -> Result<usize, SearchError> {
    serde_json::to_vec(page)
        .map(|bytes| bytes.len())
        .map_err(|_| SearchError::Unavailable)
}

fn within_page_budget(page: &SearchPage) -> Result<bool, SearchError> {
    Ok(serialized_size(page)? <= MAX_RESPONSE_BYTES - RESPONSE_HEADROOM)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_search_page_coverage_shape() {
        let page = SearchPage {
            schema_version: 1,
            generation_id: "7".into(),
            publication_sequence: "8".into(),
            hits: Vec::new(),
            coverage: Coverage {
                evaluated: 7,
                unknown: 1,
                unknown_text: 2,
                unknown_relationships: 3,
                unknown_metadata: None,
                catalog_only: Some(4),
                snippets_omitted: 0,
                warnings: vec!["incomplete_index", "incomplete_catalog"],
            },
            scan_truncated: false,
            response_truncated: false,
            next_cursor: None,
            notice_groups: Vec::new(),
        };
        assert_eq!(
            serde_json::to_value(page).unwrap(),
            serde_json::json!({
                "schema_version":1,"generation_id":"7","publication_sequence":"8","hits":[],
                "coverage":{"evaluated":7,"unknown":1,"unknown_text":2,"unknown_relationships":3,"catalog_only":4,
                    "snippets_omitted":0,"warnings":["incomplete_index","incomplete_catalog"]},
                "scan_truncated":false,"response_truncated":false,"next_cursor":null,"notice_groups":[]
            })
        );
    }
}
