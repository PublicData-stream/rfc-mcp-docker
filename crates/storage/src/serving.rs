//! Operational approval evidence is independent of legal license grants.
//!
//! These records describe validated private generation membership. They do not
//! establish source validity, authorize a caller, or permit public disclosure.

use crate::manifest::identity;
use rfc_core::{BlobDigest, GenerationId, ServingMode};
use serde::{Deserialize, Serialize};

pub mod rfc;

pub const PRIVATE_APPROVAL_BASIS: &str = "private_mode_auto";

/// Approval for one exact artifact or metadata representation. The observation
/// must bind the normalized upstream identity and its verification evidence.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivateApproval {
    basis: ApprovalBasis,
    generation: u64,
    corpus: ApprovalCorpus,
    upstream_id: String,
    representation: Representation,
    digest: String,
    byte_length: u64,
    observation: String,
    classification: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ApprovalBasis {
    PrivateModeAuto,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalCorpus {
    Rfc,
    InternetDraft,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Representation {
    Txt,
    Xml,
    Metadata,
}

/// A validated source identity. License evidence, if available, is identified
/// separately and is never treated as the basis for the operational approval.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValidatedMember {
    pub generation: GenerationId,
    pub corpus: ApprovalCorpus,
    pub upstream_id: String,
    pub representation: Representation,
    pub digest: BlobDigest,
    pub byte_length: u64,
    pub observation: BlobDigest,
    pub classification: Option<BlobDigest>,
}

impl PrivateApproval {
    /// Create evidence only for private membership. Source verification and
    /// safety holds remain the responsibility of the generation builder.
    pub fn for_member(mode: ServingMode, member: &ValidatedMember) -> Option<Self> {
        if mode != ServingMode::Private
            || member.byte_length == 0
            || member.byte_length > i64::MAX as u64
            || member.upstream_id.is_empty()
            || member.upstream_id.len() > 1024
            || member.upstream_id.chars().any(char::is_control)
        {
            return None;
        }
        Some(Self {
            basis: ApprovalBasis::PrivateModeAuto,
            generation: member.generation.get(),
            corpus: member.corpus,
            upstream_id: member.upstream_id.clone(),
            representation: member.representation,
            digest: member.digest.to_string(),
            byte_length: member.byte_length,
            observation: member.observation.to_string(),
            classification: member.classification.map(|digest| digest.to_string()),
        })
    }

    pub fn identity(&self) -> Result<BlobDigest, serde_json::Error> {
        identity("private-operational-approval-v1", self)
    }

    /// Reconstruct the exact evidence from independently validated membership;
    /// a decoded record alone never makes a member eligible.
    pub fn matches(&self, mode: ServingMode, member: &ValidatedMember) -> bool {
        Self::for_member(mode, member).as_ref() == Some(self)
    }

    /// Check the identity carried by a format-6 member in the Private read
    /// projection. Publication independently verifies its source observation.
    pub fn matches_rfc_txt(
        &self,
        generation: GenerationId,
        rfc: rfc_core::RfcNumber,
        digest: BlobDigest,
        byte_length: u64,
    ) -> bool {
        self.generation == generation.get()
            && self.corpus == ApprovalCorpus::Rfc
            && self.upstream_id == rfc.get().to_string()
            && self.representation == Representation::Txt
            && self.digest == digest.to_string()
            && self.byte_length == byte_length
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestrictionDomain {
    License,
    Safety,
    Unclassified,
}

impl RestrictionDomain {
    /// Conservative mapping of historical records. Unknown reasons remain
    /// effective in both modes until explicitly classified by an operator.
    pub fn historical(reason: &str) -> Self {
        match reason {
            "rights_revoked" | "unresolved_rights" | "legal_obligation_changed" => Self::License,
            "legal_takedown" | "archive_removed" => Self::Safety,
            _ => Self::Unclassified,
        }
    }

    pub const fn enforced(self, mode: ServingMode) -> bool {
        !matches!((self, mode), (Self::License, ServingMode::Private))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn member() -> ValidatedMember {
        ValidatedMember {
            generation: GenerationId::new(17).unwrap(),
            corpus: ApprovalCorpus::InternetDraft,
            upstream_id: "draft-example-01".into(),
            representation: Representation::Txt,
            digest: BlobDigest::hash(b"original\r\n\x0c"),
            byte_length: 11,
            observation: BlobDigest::hash(b"verified observation"),
            classification: None,
        }
    }

    #[test]
    fn private_approval_never_claims_a_license_grant() {
        let mut member = member();
        assert!(PrivateApproval::for_member(ServingMode::Public, &member).is_none());
        let unknown = PrivateApproval::for_member(ServingMode::Private, &member).unwrap();
        assert_eq!(
            serde_json::to_value(&unknown).unwrap()["basis"],
            json!(PRIVATE_APPROVAL_BASIS)
        );
        assert_eq!(
            serde_json::to_value(&unknown).unwrap()["classification"],
            json!(null)
        );
        member.classification = Some(BlobDigest::hash(b"restrictive classification"));
        let restrictive = PrivateApproval::for_member(ServingMode::Private, &member).unwrap();
        assert_ne!(unknown.identity().unwrap(), restrictive.identity().unwrap());
        assert!(restrictive.matches(ServingMode::Private, &member));
        assert!(!restrictive.matches(ServingMode::Public, &member));
        assert!(!unknown.matches(ServingMode::Private, &member));
        member.digest = BlobDigest::hash(b"different original");
        assert!(!restrictive.matches(ServingMode::Private, &member));
    }

    #[test]
    fn exact_membership_and_representation_are_bound() {
        let member = member();
        let approval = PrivateApproval::for_member(ServingMode::Private, &member).unwrap();
        let mut changed = member.clone();
        changed.generation = GenerationId::new(18).unwrap();
        assert!(!approval.matches(ServingMode::Private, &changed));
        changed = member.clone();
        changed.representation = Representation::Xml;
        assert!(!approval.matches(ServingMode::Private, &changed));
        changed = member.clone();
        changed.observation = BlobDigest::hash(b"different observation");
        assert!(!approval.matches(ServingMode::Private, &changed));
        changed = member;
        changed.byte_length = 0;
        assert!(PrivateApproval::for_member(ServingMode::Private, &changed).is_none());
    }

    #[test]
    fn only_license_restrictions_are_informational_in_private() {
        for reason in [
            "rights_revoked",
            "unresolved_rights",
            "legal_obligation_changed",
        ] {
            let domain = RestrictionDomain::historical(reason);
            assert!(domain.enforced(ServingMode::Public));
            assert!(!domain.enforced(ServingMode::Private));
        }
        for reason in [
            "legal_takedown",
            "archive_removed",
            "evidence_conflict",
            "unknown",
        ] {
            let domain = RestrictionDomain::historical(reason);
            assert!(domain.enforced(ServingMode::Public));
            assert!(domain.enforced(ServingMode::Private));
        }
    }
}
