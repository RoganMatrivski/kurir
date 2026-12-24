use std::{env::consts, path::Path};

use anyhow::Context;
use kurir_ai2_proto::Tags;
use serde::de::DeserializeOwned;

/// Reads a TOML config file. `kurir-ai2.example.toml` shows every setting.
pub fn load_config<T: DeserializeOwned>(path: &Path) -> anyhow::Result<T> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("can't read config {}", path.display()))?;
    toml::from_str(&text).with_context(|| format!("bad config {}", path.display()))
}

/// What this machine can do: its architecture and OS, plus the configured tags.
pub fn detect_tags(configured: &Tags) -> Tags {
    let arch = match consts::ARCH {
        "aarch64" => "arm64",
        other => other,
    };
    let mut tags = configured.clone();
    for tag in [format!("arch:{arch}"), format!("os:{}", consts::OS)] {
        tags.0.insert(
            tag.try_into()
                .expect("Rust's arch and OS names are valid tags"),
        );
    }
    tags
}

#[cfg(test)]
mod tests {
    use super::*;
    use kurir_ai2_proto::{NodeConfig, Registry};

    #[test]
    fn detected_tags_join_the_configured_ones() {
        let configured = Tags(["gpu:cuda".parse().unwrap()].into());
        let tags: Vec<_> = detect_tags(&configured)
            .0
            .iter()
            .map(|t| t.to_string())
            .collect();
        let arch = if cfg!(target_arch = "aarch64") {
            "arch:arm64"
        } else {
            "arch:x86_64"
        };
        assert_eq!(tags, [arch, "gpu:cuda", &format!("os:{}", consts::OS)]);
    }

    #[test]
    fn the_example_files_are_valid() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../kurir-ai2.example.toml");
        load_config::<NodeConfig>(Path::new(path)).unwrap();
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../kurir-ai2.registry.example.toml"
        );
        let registry: Registry = load_config(Path::new(path)).unwrap();
        registry.check().unwrap();
    }
}
