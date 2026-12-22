//! `config.toml`: settings for long-running nodes, read from the data directory by default.
//! Command-line flags override it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use iroh_share_core::chunk::{ChunkerConfig, DEFAULT_AVG, Strategy};
use iroh_share_node::EndpointId;
use iroh_share_node::channel::ChannelTicket;
use iroh_share_node::node::{NodeOptions, Relay};
use iroh_share_node::object::ObjectSource;
use iroh_share_node::store::StoreOptions;
use serde::{Deserialize, Deserializer};

use crate::cli::{parse_duration, parse_size};

pub const FILE_NAME: &str = "config.toml";

const DEFAULT_GC_INTERVAL: Duration = Duration::from_secs(3600);
const DEFAULT_STATS_INTERVAL: Duration = Duration::from_secs(60);
const DEFAULT_POLL: Duration = Duration::from_secs(1);
const DEFAULT_OBJECT_POLL: Duration = Duration::from_secs(10);
const DEFAULT_PULL_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub node: NodeSection,
    pub access: AccessSection,
    pub retention: RetentionSection,
    pub chunking: ChunkingSection,
    pub stats: StatsSection,
    pub publish: Vec<PublishEntry>,
    pub distribute: Vec<DistributeEntry>,
    pub subscribe: Vec<SubscribeEntry>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NodeSection {
    pub relay: RelaySetting,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RelaySetting {
    #[default]
    Default,
    Disabled,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AccessSection {
    /// Node IDs allowed to connect. Empty means anyone may.
    pub allow: Vec<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionSection {
    /// Versions to keep per channel. Unset keeps every version.
    pub keep: Option<usize>,
    /// How often to delete chunks no kept version uses. Only runs when `keep` is set.
    #[serde(deserialize_with = "opt_duration")]
    pub gc_interval: Option<Duration>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ChunkingSection {
    #[serde(deserialize_with = "opt_size")]
    pub cdc: Option<u32>,
    pub zip: bool,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StatsSection {
    #[serde(deserialize_with = "opt_duration")]
    pub interval: Option<Duration>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishEntry {
    pub channel: String,
    pub file: PathBuf,
    #[serde(default, deserialize_with = "opt_size")]
    pub cdc: Option<u32>,
    pub zip: Option<bool>,
    #[serde(default, deserialize_with = "opt_duration")]
    pub poll: Option<Duration>,
}

/// An object in S3 (or a local file, as a `file://` URL) published as a channel.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DistributeEntry {
    pub channel: String,
    /// `s3://bucket/key` or `file:///path`.
    pub url: String,
    #[serde(default, deserialize_with = "opt_size")]
    pub cdc: Option<u32>,
    pub zip: Option<bool>,
    #[serde(default, deserialize_with = "opt_duration")]
    pub poll: Option<Duration>,
    /// Record the file as executable, so subscribers write it with the executable bit.
    #[serde(default)]
    pub executable: bool,
    /// Store settings such as `region`, `endpoint` or `allow_http`. Credentials are better
    /// left to the `AWS_*` environment variables.
    #[serde(default)]
    pub options: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscribeEntry {
    #[serde(deserialize_with = "ticket")]
    pub ticket: ChannelTicket,
    pub out_dir: PathBuf,
    pub exec: Option<String>,
    #[serde(default, deserialize_with = "opt_duration")]
    pub pull_interval: Option<Duration>,
}

impl Config {
    /// Reads `explicit`, or `<data_dir>/config.toml` if it exists.
    pub fn load(data_dir: &Path, explicit: Option<&Path>) -> Result<Self> {
        let path = explicit.map_or_else(|| data_dir.join(FILE_NAME), Path::to_path_buf);
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && explicit.is_none() => {
                return Ok(Self::default());
            }
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        };
        Self::parse(&text).with_context(|| format!("in {}", path.display()))
    }

    pub fn parse(text: &str) -> Result<Self> {
        let config: Self = toml::from_str(text)?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        self.allowlist()?;
        ensure!(
            self.retention.keep != Some(0),
            "retention.keep must be at least 1"
        );
        self.strategy(None, None).context("chunking")?;
        let mut channels = BTreeSet::new();
        for (i, p) in self.publish.iter().enumerate() {
            iroh_share_core::channel::validate_name(&p.channel)
                .with_context(|| format!("publish[{i}]"))?;
            self.strategy(p.cdc, p.zip)
                .with_context(|| format!("publish[{i}]"))?;
            ensure!(
                channels.insert(&p.channel),
                "publish[{i}]: channel {:?} is published twice",
                p.channel
            );
        }
        for (i, d) in self.distribute.iter().enumerate() {
            iroh_share_core::channel::validate_name(&d.channel)
                .with_context(|| format!("distribute[{i}]"))?;
            self.strategy(d.cdc, d.zip)
                .with_context(|| format!("distribute[{i}]"))?;
            d.source().with_context(|| format!("distribute[{i}]"))?;
            ensure!(
                channels.insert(&d.channel),
                "distribute[{i}]: channel {:?} is published twice",
                d.channel
            );
        }
        Ok(())
    }

    pub fn allowlist(&self) -> Result<Option<BTreeSet<EndpointId>>> {
        if self.access.allow.is_empty() {
            return Ok(None);
        }
        let ids = self
            .access
            .allow
            .iter()
            .enumerate()
            .map(|(i, id)| {
                id.parse()
                    .with_context(|| format!("access.allow[{i}]: {id:?} is not a node ID"))
            })
            .collect::<Result<_>>()?;
        Ok(Some(ids))
    }

    pub fn relay(&self) -> Relay {
        match self.node.relay {
            RelaySetting::Default => Relay::Default,
            RelaySetting::Disabled => Relay::Disabled,
        }
    }

    pub fn node_options(&self) -> Result<NodeOptions> {
        Ok(NodeOptions {
            allow: self.allowlist()?,
        })
    }

    pub fn store_options(&self) -> StoreOptions {
        StoreOptions {
            gc_interval: self
                .retention
                .keep
                .map(|_| self.retention.gc_interval.unwrap_or(DEFAULT_GC_INTERVAL)),
        }
    }

    /// The chunking strategy: explicit values first, then `[chunking]`, then the defaults.
    pub fn strategy(&self, cdc: Option<u32>, zip: Option<bool>) -> Result<Strategy> {
        let avg = cdc.or(self.chunking.cdc).unwrap_or(DEFAULT_AVG);
        let cfg = ChunkerConfig::with_avg(avg);
        let s = if zip.unwrap_or(self.chunking.zip) {
            Strategy::Zip(cfg)
        } else {
            Strategy::Cdc(cfg)
        };
        s.validate()
            .with_context(|| format!("unsupported strategy: {s}"))?;
        Ok(s)
    }

    pub fn stats_interval(&self) -> Duration {
        self.stats.interval.unwrap_or(DEFAULT_STATS_INTERVAL)
    }
}

impl PublishEntry {
    pub fn poll(&self) -> Duration {
        self.poll.unwrap_or(DEFAULT_POLL)
    }
}

impl DistributeEntry {
    pub fn poll(&self) -> Duration {
        self.poll.unwrap_or(DEFAULT_OBJECT_POLL)
    }

    /// Opens the object's store; does not contact it.
    pub fn source(&self) -> Result<ObjectSource> {
        Ok(ObjectSource::open(&self.url, &self.options)?)
    }
}

impl SubscribeEntry {
    pub fn pull_interval(&self) -> Duration {
        self.pull_interval.unwrap_or(DEFAULT_PULL_INTERVAL)
    }
}

fn opt_duration<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
    let s = String::deserialize(d)?;
    parse_duration(&s)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

fn opt_size<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u32>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Size {
        Bytes(u32),
        Text(String),
    }
    match Size::deserialize(d)? {
        Size::Bytes(n) => Ok(Some(n)),
        Size::Text(s) => parse_size(&s).map(Some).map_err(serde::de::Error::custom),
    }
}

fn ticket<'de, D: Deserializer<'de>>(d: D) -> Result<ChannelTicket, D::Error> {
    let s = String::deserialize(d)?;
    s.parse()
        .map_err(|e| serde::de::Error::custom(format!("invalid channel ticket: {e}")))
}

#[cfg(test)]
mod tests {
    use iroh_share_node::{EndpointAddr, SecretKey};

    use super::*;

    const EXAMPLE: &str = include_str!("../../../docs/config.example.toml");

    fn ticket() -> String {
        let addr = EndpointAddr::from(SecretKey::generate().public());
        ChannelTicket::new("svc-a/release", vec![addr])
            .unwrap()
            .to_string()
    }

    #[test]
    fn empty_config_is_the_defaults() {
        let c = Config::parse("").unwrap();
        assert_eq!(c.relay(), Relay::Default);
        assert_eq!(c.allowlist().unwrap(), None);
        assert_eq!(c.store_options().gc_interval, None);
        assert_eq!(
            c.strategy(None, None).unwrap(),
            Strategy::Cdc(ChunkerConfig::default())
        );
        assert_eq!(c.stats_interval(), DEFAULT_STATS_INTERVAL);
        assert!(c.publish.is_empty() && c.distribute.is_empty() && c.subscribe.is_empty());
    }

    #[test]
    fn example_parses() {
        let example = EXAMPLE.replace("<CHANNEL_TICKET>", &ticket());
        let c = Config::parse(&example).unwrap();
        assert_eq!(c.publish.len(), 1);
        assert_eq!(c.distribute.len(), 1);
        assert_eq!(c.subscribe.len(), 1);
        assert!(c.allowlist().unwrap().is_some());
        assert!(c.store_options().gc_interval.is_some());
    }

    #[test]
    fn full_config() {
        let id = SecretKey::generate().public();
        let text = format!(
            r#"
            [node]
            relay = "disabled"
            [access]
            allow = ["{id}"]
            [retention]
            keep = 3
            gc_interval = "10m"
            [chunking]
            cdc = "4k"
            zip = true
            [stats]
            interval = "5s"
            [[publish]]
            channel = "a"
            file = "/build/a.jar"
            cdc = 8192
            zip = false
            poll = "500ms"
            [[distribute]]
            channel = "b"
            url = "s3://builds/b/app.jar"
            zip = true
            poll = "30s"
            executable = true
            options = {{ region = "eu-west-1", endpoint = "http://minio:9000", allow_http = "true" }}
            [[subscribe]]
            ticket = "{ticket}"
            out_dir = "/srv/a"
            exec = "true"
            pull_interval = "1m"
            "#,
            ticket = ticket()
        );
        let c = Config::parse(&text).unwrap();
        assert_eq!(c.relay(), Relay::Disabled);
        assert_eq!(c.allowlist().unwrap(), Some([id].into()));
        assert_eq!(
            c.store_options().gc_interval,
            Some(Duration::from_secs(600))
        );
        assert_eq!(
            c.strategy(None, None).unwrap(),
            Strategy::Zip(ChunkerConfig::with_avg(4096))
        );
        let p = &c.publish[0];
        assert_eq!(
            c.strategy(p.cdc, p.zip).unwrap(),
            Strategy::Cdc(ChunkerConfig::with_avg(8192))
        );
        assert_eq!(p.poll(), Duration::from_millis(500));
        let d = &c.distribute[0];
        assert_eq!(
            c.strategy(d.cdc, d.zip).unwrap(),
            Strategy::Zip(ChunkerConfig::with_avg(4096))
        );
        assert_eq!(d.poll(), Duration::from_secs(30));
        assert!(d.executable);
        assert_eq!(d.source().unwrap().name(), "app.jar");
        assert_eq!(c.subscribe[0].pull_interval(), Duration::from_secs(60));
        assert_eq!(c.stats_interval(), Duration::from_secs(5));
    }

    #[test]
    fn mistakes_are_reported() {
        let cases = [
            ("[node]\nrelay = \"maybe\"", "unknown variant"),
            ("[node]\nrealy = \"disabled\"", "unknown field"),
            ("[access]\nallow = [\"nope\"]", "access.allow[0]"),
            ("[retention]\nkeep = 0", "at least 1"),
            ("[retention]\ngc_interval = \"soon\"", "invalid duration"),
            ("[chunking]\ncdc = \"100\"", "unsupported strategy"),
            (
                "[[publish]]\nchannel = \"has space\"\nfile = \"f\"",
                "invalid channel name",
            ),
            (
                "[[publish]]\nchannel = \"a\"\nfile = \"f\"\n[[publish]]\nchannel = \"a\"\nfile = \"g\"",
                "published twice",
            ),
            (
                "[[subscribe]]\nticket = \"x\"\nout_dir = \"o\"",
                "invalid channel ticket",
            ),
            ("[[subscribe]]\nout_dir = \"o\"", "missing field `ticket`"),
            (
                "[[distribute]]\nchannel = \"a\"\nurl = \"/build/a.jar\"",
                "not a URL",
            ),
            (
                "[[distribute]]\nchannel = \"a\"\nurl = \"s3://b/a.jar\"\noptions = { regoin = \"x\" }",
                "unknown S3 option",
            ),
            (
                "[[publish]]\nchannel = \"a\"\nfile = \"f\"\n[[distribute]]\nchannel = \"a\"\nurl = \"s3://b/a.jar\"",
                "published twice",
            ),
        ];
        for (text, want) in cases {
            let err = format!("{:#}", Config::parse(text).unwrap_err());
            assert!(err.contains(want), "{text:?}: {err}");
        }
    }

    #[test]
    fn missing_default_file_is_fine_but_missing_explicit_file_is_not() {
        let dir = tempfile::tempdir().unwrap();
        assert!(Config::load(dir.path(), None).unwrap().publish.is_empty());
        assert!(Config::load(dir.path(), Some(&dir.path().join("nope.toml"))).is_err());
        std::fs::write(dir.path().join(FILE_NAME), "[node]\nrelay = \"disabled\"").unwrap();
        assert_eq!(
            Config::load(dir.path(), None).unwrap().relay(),
            Relay::Disabled
        );
    }
}
