//! Deployment-controlled serving lanes. Never derive a mode from a request.

use std::fmt;

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ServingMode {
    #[default]
    Public,
    Private,
}

impl ServingMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Public => "public",
            Self::Private => "private",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "public" => Some(Self::Public),
            "private" => Some(Self::Private),
            _ => None,
        }
    }
}

impl fmt::Display for ServingMode {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modes_are_strict_and_public_by_default() {
        assert_eq!(ServingMode::default(), ServingMode::Public);
        for mode in [ServingMode::Public, ServingMode::Private] {
            assert_eq!(ServingMode::parse(mode.as_str()), Some(mode));
        }
        for value in ["", "Private", "private ", "both", "unknown"] {
            assert_eq!(ServingMode::parse(value), None);
        }
    }
}
