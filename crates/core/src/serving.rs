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

    /// Keep the historical Public signing key and separate Private cursors
    /// even if an operator accidentally provisions matching secret bytes.
    pub fn cursor_key(self, secret: [u8; 48]) -> [u8; 48] {
        match self {
            Self::Public => secret,
            Self::Private => {
                let mut key = [0; 48];
                let mut hasher =
                    blake3::Hasher::new_derive_key("RFC MCP Private cursor signing v1");
                hasher.update(&secret).finalize_xof().fill(&mut key);
                key
            }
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

    #[test]
    fn cursor_keys_preserve_public_and_bind_private_to_its_mode() {
        let secret = [31; 48];
        assert_eq!(ServingMode::Public.cursor_key(secret), secret);
        let private = ServingMode::Private.cursor_key(secret);
        assert_ne!(private, secret);
        assert_eq!(private, ServingMode::Private.cursor_key(secret));
        assert_ne!(private, ServingMode::Private.cursor_key([30; 48]));
    }
}
