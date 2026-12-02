//! Rights-aware private Draft research primitives.

mod public;

pub use public::{DraftSearch, TOOLS};

use crate::{
    cursor::CursorKey,
    snippets,
    worker::{self, Output, Pattern},
};
use rfc_core::{ByteRange, DraftRevisionId, GenerationId};
use rfc_storage::{
    draft::{DraftExcerpt, DraftReadGuard},
    postgres::Result,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::{Arc, LazyLock};
use tokio::{
    sync::{Semaphore, watch},
    time::{Instant, timeout_at},
};

static WORKER: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(1)));

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    corpus: String,
    operation: String,
    generation: u64,
    revision: String,
    epoch: i64,
    expires_at: u64,
    next_byte: u64,
}

pub struct DraftCursorKey(CursorKey);

impl DraftCursorKey {
    pub fn new(key: &[u8; 48]) -> Self {
        Self(CursorKey::new(key))
    }

    pub fn pagination(
        &self,
        generation: GenerationId,
        revision: &DraftRevisionId,
        epoch: i64,
        expires_at: u64,
        next_byte: u64,
    ) -> Result<String> {
        Ok(self.0.seal(&Cursor {
            corpus: "internet-draft".into(),
            operation: "pagination".into(),
            generation: generation.get(),
            revision: revision.to_string(),
            epoch,
            expires_at,
            next_byte,
        })?)
    }

    pub fn resume_pagination(
        &self,
        token: &str,
        generation: GenerationId,
        revision: &DraftRevisionId,
        epoch: i64,
        now: u64,
    ) -> Result<u64> {
        let decoded: Cursor = self.0.open(token)?;
        if decoded.corpus != "internet-draft"
            || decoded.operation != "pagination"
            || decoded.generation != generation.get()
            || decoded.revision != revision.to_string()
            || decoded.epoch != epoch
            || decoded.expires_at <= now
        {
            return Err("cursor_expired".into());
        }
        Ok(decoded.next_byte)
    }
}

pub fn encode(excerpt: DraftExcerpt) -> Value {
    json!({
        "original":snippets::original(excerpt.range.start() as usize..excerpt.range.end() as usize,
            &excerpt.bytes, false),
        "notices":excerpt.notices.iter().map(|(range,bytes)|
            snippets::original(range.start() as usize..range.end() as usize,bytes,false))
            .collect::<Vec<_>>(),
        "attribution":excerpt.attribution,"source_url":excerpt.source_url,"license":excerpt.license,
    })
}

/// Run the existing confined worker over one exact authorized member.
pub async fn regex(
    guard: &DraftReadGuard<'_>,
    revision: &DraftRevisionId,
    expression: &str,
    deadline: Instant,
    cancelled: &mut watch::Receiver<()>,
) -> Result<Option<Vec<ByteRange>>> {
    if expression.is_empty() || expression.len() > 4096 || expression.contains('\0') {
        return Err("invalid Draft regex".into());
    }
    if !guard.permits_match_coordinates(revision).await? {
        return Ok(None);
    }
    let permit = timeout_at(deadline, WORKER.clone().acquire_owned()).await??;
    let Some(bytes) = guard.search_bytes(revision).await? else {
        return Ok(None);
    };
    let pattern = Pattern {
        text: expression,
        literal: false,
        sensitive: true,
        multiline: false,
    };
    let mut output = Output {
        remaining: worker::OUTPUT_BYTES,
        wanted: 128,
        after: None,
        matches: vec![],
    };
    worker::scan(
        pattern,
        &bytes,
        &mut output,
        deadline,
        cancelled,
        Some((guard.worker_fence()?, Arc::new(permit))),
    )
    .await
    .map_err(|error| format!("Draft regex worker: {error:?}"))?;
    let ranges = output
        .matches
        .into_iter()
        .map(|hit| {
            ByteRange::new(hit.start as i64, hit.end as i64).ok_or("invalid Draft match range")
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(Some(ranges))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn draft_cursor_pins_revision_generation_and_epoch() {
        let key = DraftCursorKey::new(&[33; 48]);
        let generation = GenerationId::new(7).unwrap();
        let revision = DraftRevisionId::new("draft-test-00").unwrap();
        let token = key.pagination(generation, &revision, 2, 100, 31).unwrap();
        assert_eq!(
            key.resume_pagination(&token, generation, &revision, 2, 99)
                .unwrap(),
            31
        );
        assert!(
            key.resume_pagination(&token, generation, &revision, 3, 99)
                .is_err()
        );
        assert!(
            key.resume_pagination(&token, generation, &revision, 2, 100)
                .is_err()
        );
        let other = DraftRevisionId::new("draft-test-01").unwrap();
        assert!(
            key.resume_pagination(&token, generation, &other, 2, 99)
                .is_err()
        );
        assert!(
            key.resume_pagination(&token, GenerationId::new(8).unwrap(), &revision, 2, 99)
                .is_err()
        );
    }
}
