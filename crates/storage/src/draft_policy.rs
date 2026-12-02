//! Exact-artifact Draft approvals and operation masks shared with the reader.

use crate::{
    manifest::identity,
    policy::{Grant, License, MAX_GRANTS, MAX_NOTICE_BYTES, MAX_NOTICES, Span},
    postgres::Result,
};
use rfc_core::{BlobDigest, ByteRange, DraftRevisionId};
use serde::{Deserialize, Serialize};

pub const CLASSIFIER: &str = "internet-draft-policy-1";
pub const MAX_DECISION: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(i32)]
pub enum Operation {
    FullReproduction = 1,
    Pagination = 2,
    Excerpt = 4,
    InternalSearch = 8,
    Retention = 16,
    Inspection = 32,
    Metadata = 64,
}

impl Operation {
    pub fn parse(value: &str) -> Option<Self> {
        serde_json::from_value(serde_json::Value::String(value.into())).ok()
    }

    pub fn mask(self) -> i32 {
        self as i32
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Approval {
    pub revision: String,
    pub format: String,
    pub digest: String,
    pub byte_length: i64,
    pub evidence: String,
    pub registry: String,
    pub classifier: String,
    pub review_ref: String,
    pub operations: Vec<Operation>,
    pub license: License,
    pub attribution: String,
    pub notices: Vec<Span>,
    pub quotes: Vec<Grant>,
}

impl Approval {
    pub fn identity(&self) -> Result<BlobDigest> {
        Ok(identity("internet-draft-policy-approval-v1", self)?)
    }

    pub fn mask(&self) -> i32 {
        self.operations
            .iter()
            .fold(0, |mask, operation| mask | operation.mask())
    }

    pub fn validate(&self) -> Result<()> {
        let length = usize::try_from(self.byte_length)?;
        let span_ok = |span: &Span| {
            !span.category.is_empty()
                && ByteRange::new(span.start_byte, span.end_byte)
                    .is_some_and(|range| range.start() < range.end() && range.fits(length as u64))
        };
        let license_ok = |license: &License| {
            !license.family.is_empty()
                && !license.version.is_empty()
                && !license.section.is_empty()
                && license.url.starts_with("https://")
        };
        let notice_bytes: i64 = self
            .notices
            .iter()
            .filter(|span| span_ok(span))
            .map(|span| span.end_byte - span.start_byte)
            .sum();
        if DraftRevisionId::new(&self.revision).is_none()
            || !matches!(self.format.as_str(), "txt" | "xml")
            || self.classifier != CLASSIFIER
            || [&self.digest, &self.evidence, &self.registry]
                .iter()
                .any(|digest| {
                    BlobDigest::from_hex(digest)
                        .is_none_or(|value| value.to_string() != digest.as_str())
                })
            || !(1..=8 * 1024 * 1024).contains(&length)
            || self.review_ref.trim().is_empty()
            || self.review_ref.len() > 1024
            || self.attribution.trim().is_empty()
            || self.attribution.len() > 4096
            || self.operations.is_empty()
            || self.operations.windows(2).any(|pair| pair[0] >= pair[1])
            || (self.format == "xml" && self.mask() & Operation::InternalSearch.mask() != 0)
            || !license_ok(&self.license)
            || self.notices.len() > MAX_NOTICES
            || !self.notices.iter().all(span_ok)
            || notice_bytes > MAX_NOTICE_BYTES as i64
            || self.quotes.len() > MAX_GRANTS
            || self.quotes.iter().any(|grant| {
                grant.start >= grant.end
                    || grant.end > length
                    || !license_ok(&grant.license)
                    || grant.notices.len() > MAX_NOTICES
                    || !grant.notices.iter().all(span_ok)
            })
            || (self.mask() & (Operation::Pagination.mask() | Operation::Excerpt.mask()) != 0
                && self.notices.is_empty())
            || (self.mask() & Operation::Excerpt.mask() != 0 && self.quotes.is_empty())
            || serde_json::to_vec(self)?.len() > MAX_DECISION
        {
            return Err("invalid exact-artifact Draft approval".into());
        }
        Ok(())
    }

    pub fn permits(&self, operation: Operation, denied: i32) -> bool {
        let mask = operation.mask();
        self.mask() & mask != 0 && denied & mask == 0
    }

    pub fn quote(&self, range: ByteRange) -> Option<&Grant> {
        self.quotes
            .iter()
            .find(|grant| grant.start as u64 <= range.start() && range.end() <= grant.end as u64)
    }
}
