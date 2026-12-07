//! Version channels: an ordered sequence of versions under a name like `svc-a/release`.
//!
//! These are the payloads peers sign and exchange; signing and transport live in
//! `share-node`.

use serde::{Deserialize, Serialize};

pub const MAX_CHANNEL_LEN: usize = 128;

#[derive(Debug, thiserror::Error)]
pub enum ChannelError {
    #[error("invalid channel name {0:?}: use 1-128 printable characters without spaces")]
    InvalidName(String),
    #[error("malformed channel message: {0}")]
    Malformed(#[from] postcard::Error),
}

/// A publisher's statement that `root` is version `seq` of `channel`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Announcement {
    pub channel: String,
    pub seq: u64,
    pub root: [u8; 32],
    /// The version's file name and size, so subscribers can report before fetching.
    pub name: String,
    pub total_len: u64,
    /// Milliseconds since the Unix epoch, as the publisher's clock saw it.
    pub ts_ms: u64,
}

/// A peer's statement that it holds version `seq` and will provide it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Have {
    pub channel: String,
    pub seq: u64,
    pub root: [u8; 32],
}

macro_rules! postcard_codec {
    ($t:ty) => {
        impl $t {
            pub fn encode(&self) -> Vec<u8> {
                postcard::to_allocvec(self).expect("serialization is infallible")
            }

            pub fn decode(bytes: &[u8]) -> Result<Self, ChannelError> {
                Ok(postcard::from_bytes(bytes)?)
            }
        }
    };
}

postcard_codec!(Announcement);
postcard_codec!(Have);

pub fn validate_name(name: &str) -> Result<(), ChannelError> {
    let ok = !name.is_empty()
        && name.len() <= MAX_CHANNEL_LEN
        && name.chars().all(|c| c.is_ascii_graphic());
    if ok {
        Ok(())
    } else {
        Err(ChannelError::InvalidName(name.to_string()))
    }
}

/// The gossip topic for a channel.
pub fn topic(channel: &str) -> [u8; 32] {
    blake3::derive_key("iroh-share channel topic v0", channel.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        for ok in ["svc-a/release", "game.pak", "a"] {
            validate_name(ok).unwrap();
        }
        let long = "x".repeat(MAX_CHANNEL_LEN + 1);
        for bad in ["", "has space", "tab\t", "ünicode", long.as_str()] {
            assert!(validate_name(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn topics_differ_per_channel() {
        assert_eq!(topic("a"), topic("a"));
        assert_ne!(topic("a"), topic("b"));
    }

    #[test]
    fn announcement_roundtrip() {
        let a = Announcement {
            channel: "svc-a/release".into(),
            seq: 7,
            root: [3; 32],
            name: "game.pak".into(),
            total_len: 42,
            ts_ms: 1,
        };
        assert_eq!(Announcement::decode(&a.encode()).unwrap(), a);
        assert!(Announcement::decode(&[1, 2]).is_err());
    }
}
