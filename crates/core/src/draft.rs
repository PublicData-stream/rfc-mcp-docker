use crate::RfcNumber;
use std::fmt;

/// Logical publication owners sharing the same generation IDs and mirror.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Corpus {
    Rfc,
    InternetDraft,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum DocumentId {
    Rfc(RfcNumber),
    InternetDraft(DraftRevisionId),
}

const MAX_ARCHIVE_FILENAME: usize = 255;
const REVISION_WIDTH: usize = 2;
// The Datatracker series itself uses these spellings. Each admitted revision
// is also pinned in migration 15 to an independently observed archive path.
const HISTORICAL_SERIES: &[&str] = &[
    "draft-balus-l2vpn-vpls-802.1ah",
    "draft-bradner-1240.his",
    "draft-conta-ipv6-nd_ext_ind",
];

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct DraftName(String);

impl DraftName {
    pub fn new(name: &str) -> Option<Self> {
        let components = name.strip_prefix("draft-")?;
        if name.len() + 1 + REVISION_WIDTH + ".txt".len() > MAX_ARCHIVE_FILENAME
            || (!HISTORICAL_SERIES.contains(&name)
                && !components.split('-').all(|segment| {
                    !segment.is_empty()
                        && segment
                            .bytes()
                            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
                }))
        {
            return None;
        }
        Some(Self(name.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for DraftName {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output.write_str(self.as_str())
    }
}

/// The numeric ordering key for the exact two-digit Datatracker revision.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct DraftRevision(u8);

impl DraftRevision {
    pub fn new(suffix: &str) -> Option<Self> {
        let [tens, units]: [u8; REVISION_WIDTH] = suffix.as_bytes().try_into().ok()?;
        (tens.is_ascii_digit() && units.is_ascii_digit())
            .then(|| Self((tens - b'0') * 10 + units - b'0'))
    }

    pub fn get(self) -> u8 {
        self.0
    }
}

impl fmt::Display for DraftRevision {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(output, "{:02}", self.0)
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct DraftRevisionId {
    name: DraftName,
    revision: DraftRevision,
}

impl DraftRevisionId {
    pub fn new(exact_id: &str) -> Option<Self> {
        let (name, revision) = exact_id.rsplit_once('-')?;
        Self::from_parts(DraftName::new(name)?, DraftRevision::new(revision)?)
    }

    pub fn from_parts(name: DraftName, revision: DraftRevision) -> Option<Self> {
        if HISTORICAL_SERIES.contains(&name.as_str()) && revision.get() != 0 {
            return None;
        }
        Some(Self { name, revision })
    }

    pub fn name(&self) -> &DraftName {
        &self.name
    }

    pub fn revision(&self) -> DraftRevision {
        self.revision
    }

    pub fn filename(&self, format: DraftFormat) -> String {
        if format == DraftFormat::Txt
            && self.name.as_str() == "draft-albanna-iana-ipv4-mcast-guidelines"
            && self.revision.get() == 0
        {
            return "draft-albanna-iana-IPv4-mcast-guidelines-00.txt".to_owned();
        }
        format!("{self}.{}", format.extension())
    }
}

impl fmt::Display for DraftRevisionId {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(output, "{}-{}", self.name, self.revision)
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum DraftFormat {
    Txt,
    Xml,
}

impl DraftFormat {
    pub fn extension(self) -> &'static str {
        match self {
            Self::Txt => "txt",
            Self::Xml => "xml",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_id_preserves_width_and_series_components() {
        let series = "draft-example-3";
        assert!(DraftName::new(series).is_some());
        assert!(DraftRevisionId::new(series).is_none());
        let older = DraftRevisionId::new("draft-example-3-09").unwrap();
        let newer = DraftRevisionId::new("draft-example-3-10").unwrap();
        assert!(older < newer);
        assert_eq!(older.name.as_str(), series);
        assert_eq!(older.revision.get(), 9);
        assert_eq!(older.filename(DraftFormat::Txt), "draft-example-3-09.txt");
    }

    #[test]
    fn rejects_unapproved_and_unsafe_ids() {
        for id in [
            "draft-a-1",
            "draft-a-001",
            "draft-A-00",
            "draft--a-00",
            "draft-a%2fb-00",
            "draft-a/b-00",
            "draft-a\\b-00",
            "draft-a\n-00",
            "draft-a-00\0",
            "draft-ä-00",
            "draft-a-..-00",
        ] {
            assert!(DraftRevisionId::new(id).is_none(), "{id:?}");
        }
        assert!(DraftName::new(&format!("draft-{}", "a".repeat(242))).is_some());
        assert!(DraftName::new(&format!("draft-{}", "a".repeat(243))).is_none());
    }

    #[test]
    fn historical_paths_are_exact() {
        let legacy = DraftRevisionId::new("draft-albanna-iana-ipv4-mcast-guidelines-00").unwrap();
        assert_eq!(
            legacy.filename(DraftFormat::Txt),
            "draft-albanna-iana-IPv4-mcast-guidelines-00.txt"
        );
        assert_eq!(
            legacy.to_string(),
            "draft-albanna-iana-ipv4-mcast-guidelines-00"
        );
        assert!(DraftRevisionId::new("draft-bradner-1240.his-00").is_some());
        assert!(DraftRevisionId::new("draft-bradner-1240.his-01").is_none());
    }
}
