use std::{collections::BTreeSet, fmt, str::FromStr};

use serde::{Deserialize, Serialize};

/// A capability such as `arch:arm64` or `gpu:cuda`.
///
/// Always valid once built, including when it comes from JSON.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Tag(String);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TagError {
    #[error("a tag can't be empty")]
    Empty,
    #[error("`any` is reserved for the lane without needs")]
    Reserved,
    /// `+` in particular would make two different needs sets share a lane.
    #[error("tag {0:?} may only contain ASCII letters, digits and `: . _ -`")]
    InvalidChar(String),
}

impl TryFrom<String> for Tag {
    type Error = TagError;

    fn try_from(s: String) -> Result<Self, TagError> {
        let allowed = |c: char| c.is_ascii_alphanumeric() || matches!(c, ':' | '.' | '_' | '-');
        match s.as_str() {
            "" => Err(TagError::Empty),
            "any" => Err(TagError::Reserved),
            _ if !s.chars().all(allowed) => Err(TagError::InvalidChar(s)),
            _ => Ok(Self(s)),
        }
    }
}

impl FromStr for Tag {
    type Err = TagError;

    fn from_str(s: &str) -> Result<Self, TagError> {
        s.to_owned().try_into()
    }
}

impl From<Tag> for String {
    fn from(tag: Tag) -> Self {
        tag.0
    }
}

impl fmt::Display for Tag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// What a worker has.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Tags(pub BTreeSet<Tag>);

/// What a step requires. Empty means any worker will do.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Needs(pub BTreeSet<Tag>);

impl Needs {
    pub fn satisfied_by(&self, tags: &Tags) -> bool {
        self.0.is_subset(&tags.0)
    }

    /// The queue for steps with exactly these needs. The set is sorted, so the
    /// order the needs were written in doesn't matter.
    pub fn lane(&self) -> String {
        if self.0.is_empty() {
            return "q:any".to_owned();
        }
        let tags: Vec<_> = self.0.iter().map(|t| t.0.as_str()).collect();
        format!("q:{}", tags.join("+"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(tags: &[&str]) -> BTreeSet<Tag> {
        tags.iter().map(|t| t.parse().unwrap()).collect()
    }

    #[test]
    fn needs_must_be_a_subset_of_tags() {
        let worker = Tags(set(&["arch:arm64", "tool:ffmpeg"]));
        for (needs, ok) in [
            (&[][..], true),
            (&["arch:arm64"], true),
            (&["arch:arm64", "tool:ffmpeg"], true),
            (&["gpu:cuda"], false),
            (&["arch:arm64", "gpu:cuda"], false),
        ] {
            assert_eq!(Needs(set(needs)).satisfied_by(&worker), ok, "{needs:?}");
        }
    }

    #[test]
    fn lane_ignores_order() {
        let a = Needs(set(&["tool:ffmpeg", "arch:arm64"]));
        let b = Needs(set(&["arch:arm64", "tool:ffmpeg"]));
        assert_eq!(a.lane(), "q:arch:arm64+tool:ffmpeg");
        assert_eq!(a.lane(), b.lane());
        assert_eq!(Needs::default().lane(), "q:any");
    }

    #[test]
    fn bad_tags_are_refused_even_from_json() {
        for bad in ["", "any", "a+b", "has space", "é"] {
            assert!(bad.parse::<Tag>().is_err(), "{bad:?}");
            assert!(serde_json::from_value::<Tags>(serde_json::json!([bad])).is_err());
        }
    }
}
