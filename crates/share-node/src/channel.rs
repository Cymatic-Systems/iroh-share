//! Version channels: publishers sign announcements and push them over gossip; peers that join
//! late, or miss a message, pull them with a small request/response protocol.

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use iroh::address_lookup::MemoryLookup;
use iroh::endpoint::Connection;
use iroh::protocol::{AcceptError, ProtocolHandler};
use iroh::{Endpoint, EndpointAddr, EndpointId, SecretKey, Signature};
use iroh_gossip::{Event, GossipReceiver, GossipSender, TopicId};
use iroh_share_core::channel::{self, Announcement, Have};
use iroh_tickets::{ParseError, Ticket};
use n0_future::StreamExt;
use serde::{Deserialize, Serialize};

use crate::fetch::Source;
use crate::node::Node;
use crate::publish::Imported;
use crate::{Error, Hash, Result};

pub const CHANNEL_ALPN: &[u8] = b"/iroh-share/channel/0";

const ANNOUNCE_CONTEXT: &[u8] = b"iroh-share announce v0\n";
const HAVE_CONTEXT: &[u8] = b"iroh-share have v0\n";
const MAX_PULL: u32 = 64;
const MAX_REQUEST: usize = 4 * 1024;
const MAX_RESPONSE: usize = 1 << 20;
/// Announcements kept per channel; older ones are dropped from the log.
const LOG_LIMIT: usize = 256;
const PULL_TIMEOUT: Duration = Duration::from_secs(15);

fn net(e: impl fmt::Display) -> Error {
    Error::Channel(e.to_string())
}

/// A payload signed by a node key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Signed {
    payload: Vec<u8>,
    signer: EndpointId,
    signature: Signature,
}

impl Signed {
    fn sign(key: &SecretKey, context: &[u8], payload: Vec<u8>) -> Self {
        let signature = key.sign(&[context, &payload].concat());
        Self {
            payload,
            signer: key.public(),
            signature,
        }
    }

    fn verify(&self, context: &[u8]) -> Result<()> {
        self.signer
            .verify(&[context, &self.payload].concat(), &self.signature)
            .map_err(|_| Error::Channel(format!("bad signature from {}", self.signer)))
    }
}

/// An announcement whose signature has been checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Announced {
    pub announcement: Announcement,
    pub publisher: EndpointId,
    signed: Signed,
}

impl Announced {
    pub fn seq(&self) -> u64 {
        self.announcement.seq
    }

    pub fn root(&self) -> Hash {
        Hash::from_bytes(self.announcement.root)
    }

    fn from_signed(signed: Signed) -> Result<Self> {
        signed.verify(ANNOUNCE_CONTEXT)?;
        Ok(Self {
            announcement: Announcement::decode(&signed.payload)?,
            publisher: signed.signer,
            signed,
        })
    }
}

/// Accepts `signed` only if it is a valid announcement for `channel` by one of `publishers`.
pub fn verify_announcement(
    signed: Signed,
    channel: &str,
    publishers: &[EndpointId],
) -> Result<Announced> {
    if !publishers.contains(&signed.signer) {
        return Err(Error::Channel(format!(
            "{} is not a publisher of {channel}",
            signed.signer
        )));
    }
    let a = Announced::from_signed(signed)?;
    if a.announcement.channel != channel {
        return Err(Error::Channel(format!(
            "announcement is for {:?}, not {channel:?}",
            a.announcement.channel
        )));
    }
    Ok(a)
}

#[derive(Debug, Serialize, Deserialize)]
enum GossipMessage {
    Announce(Signed),
    Have(Signed),
}

#[derive(Debug, Serialize, Deserialize)]
struct PullRequest {
    channel: String,
    limit: u32,
}

/// What a subscriber needs: the channel name and the publishers it trusts and can reach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelTicket {
    channel: String,
    publishers: Vec<EndpointAddr>,
}

#[derive(Serialize, Deserialize)]
enum TicketWire {
    V0 {
        channel: String,
        publishers: Vec<EndpointAddr>,
    },
}

impl ChannelTicket {
    pub fn new(channel: &str, publishers: Vec<EndpointAddr>) -> Result<Self> {
        channel::validate_name(channel)?;
        if publishers.is_empty() {
            return Err(Error::Channel("a channel ticket needs a publisher".into()));
        }
        Ok(Self {
            channel: channel.to_string(),
            publishers,
        })
    }

    pub fn channel(&self) -> &str {
        &self.channel
    }

    pub fn publishers(&self) -> &[EndpointAddr] {
        &self.publishers
    }

    pub fn publisher_ids(&self) -> Vec<EndpointId> {
        self.publishers.iter().map(|a| a.id).collect()
    }
}

impl Ticket for ChannelTicket {
    const KIND: &'static str = "channel";

    fn encode_bytes(&self) -> Vec<u8> {
        postcard::to_allocvec(&TicketWire::V0 {
            channel: self.channel.clone(),
            publishers: self.publishers.clone(),
        })
        .expect("serialization is infallible")
    }

    fn decode_bytes(bytes: &[u8]) -> std::result::Result<Self, ParseError> {
        let TicketWire::V0 {
            channel,
            publishers,
        } = postcard::from_bytes(bytes)?;
        Self::new(&channel, publishers)
            .map_err(|_| ParseError::verification_failed("invalid channel ticket"))
    }
}

impl fmt::Display for ChannelTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.encode_string())
    }
}

impl FromStr for ChannelTicket {
    type Err = ParseError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        Self::decode_string(s)
    }
}

/// Verified announcements this node holds, per channel: those it published, and those it
/// subscribed to and fetched. Persisted under `<data_dir>/channels/` unless in memory.
#[derive(Debug, Clone, Default)]
pub struct Channels {
    inner: Arc<Mutex<ChannelsInner>>,
}

#[derive(Debug, Default)]
struct ChannelsInner {
    dir: Option<PathBuf>,
    logs: HashMap<String, Vec<Announced>>,
}

impl Channels {
    pub fn in_memory() -> Self {
        Self::default()
    }

    pub fn open(data_dir: &Path) -> Result<Self> {
        let dir = data_dir.join("channels");
        std::fs::create_dir_all(&dir)?;
        let mut logs = HashMap::new();
        for entry in std::fs::read_dir(&dir)? {
            let path = entry?.path();
            if path.extension().is_none_or(|e| e != "log") {
                continue;
            }
            let entries: Vec<Signed> = postcard::from_bytes(&std::fs::read(&path)?)
                .map_err(|e| Error::Channel(format!("{}: {e}", path.display())))?;
            let log = entries
                .into_iter()
                .map(Announced::from_signed)
                .collect::<Result<Vec<_>>>()?;
            if let Some(first) = log.first() {
                logs.insert(first.announcement.channel.clone(), log);
            }
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(ChannelsInner {
                dir: Some(dir),
                logs,
            })),
        })
    }

    pub fn names(&self) -> Vec<String> {
        let mut names: Vec<_> = self.lock().logs.keys().cloned().collect();
        names.sort();
        names
    }

    pub fn latest(&self, channel: &str) -> Option<Announced> {
        self.lock().logs.get(channel)?.last().cloned()
    }

    /// Up to `limit` of the newest announcements, oldest first.
    pub fn history(&self, channel: &str, limit: usize) -> Vec<Announced> {
        let inner = self.lock();
        let log = inner.logs.get(channel).map_or(&[][..], Vec::as_slice);
        log[log.len().saturating_sub(limit)..].to_vec()
    }

    /// Appends `a` if it is newer than the channel's latest. Returns whether it was added.
    pub fn record(&self, a: &Announced) -> Result<bool> {
        let mut inner = self.lock();
        let channel = a.announcement.channel.clone();
        let log = inner.logs.entry(channel.clone()).or_default();
        if log.last().is_some_and(|l| l.seq() >= a.seq()) {
            return Ok(false);
        }
        log.push(a.clone());
        if log.len() > LOG_LIMIT {
            log.drain(..log.len() - LOG_LIMIT);
        }
        let entries: Vec<&Signed> = log.iter().map(|a| &a.signed).collect();
        let bytes = postcard::to_allocvec(&entries).expect("serialization is infallible");
        if let Some(dir) = &inner.dir {
            let name = format!("{}.log", Hash::from_bytes(channel::topic(&channel)));
            let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
            tmp.write_all(&bytes)?;
            tmp.as_file().sync_all()?;
            tmp.persist(dir.join(name)).map_err(|e| e.error)?;
        }
        Ok(true)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ChannelsInner> {
        self.inner.lock().expect("channels lock poisoned")
    }
}

/// Answers pull requests from the announcements in [`Channels`].
#[derive(Debug, Clone)]
pub(crate) struct PullProtocol(pub(crate) Channels);

impl PullProtocol {
    async fn respond(&self, conn: &Connection) -> Result<()> {
        let (mut send, mut recv) = conn.accept_bi().await.map_err(net)?;
        let request: PullRequest =
            postcard::from_bytes(&recv.read_to_end(MAX_REQUEST).await.map_err(net)?)
                .map_err(net)?;
        let limit = request.limit.min(MAX_PULL) as usize;
        let entries: Vec<Signed> = self
            .0
            .history(&request.channel, limit)
            .into_iter()
            .map(|a| a.signed)
            .collect();
        let bytes = postcard::to_allocvec(&entries).expect("serialization is infallible");
        send.write_all(&bytes).await.map_err(net)?;
        send.finish().map_err(net)?;
        conn.closed().await;
        Ok(())
    }
}

impl ProtocolHandler for PullProtocol {
    async fn accept(&self, conn: Connection) -> std::result::Result<(), AcceptError> {
        self.respond(&conn).await.map_err(AcceptError::from_err)
    }
}

/// Asks `provider` for up to `limit` of the newest announcements of `channel`, keeping only
/// those validly signed by one of `publishers`. Oldest first.
pub async fn pull(
    endpoint: &Endpoint,
    provider: impl Into<EndpointAddr>,
    channel: &str,
    publishers: &[EndpointId],
    limit: u32,
) -> Result<Vec<Announced>> {
    let conn = endpoint
        .connect(provider.into(), CHANNEL_ALPN)
        .await
        .map_err(net)?;
    let result = async {
        let (mut send, mut recv) = conn.open_bi().await.map_err(net)?;
        let request = PullRequest {
            channel: channel.to_string(),
            limit,
        };
        send.write_all(&postcard::to_allocvec(&request).expect("serialization is infallible"))
            .await
            .map_err(net)?;
        send.finish().map_err(net)?;
        recv.read_to_end(MAX_RESPONSE).await.map_err(net)
    }
    .await;
    conn.close(0u32.into(), b"done");
    let entries: Vec<Signed> = postcard::from_bytes(&result?).map_err(net)?;
    Ok(entries
        .into_iter()
        .filter_map(|s| verify_announcement(s, channel, publishers).ok())
        .collect())
}

fn topic_id(channel: &str) -> TopicId {
    TopicId::from_bytes(channel::topic(channel))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Signs and pushes new versions of one channel.
#[derive(Debug)]
pub struct Publisher {
    node: Node,
    key: SecretKey,
    channel: String,
    sender: GossipSender,
    _receiver: GossipReceiver,
}

impl Publisher {
    pub async fn new(node: &Node, key: SecretKey, channel: &str) -> Result<Self> {
        channel::validate_name(channel)?;
        if key.public() != node.endpoint().id() {
            return Err(Error::Channel("the key must be the node's own key".into()));
        }
        let (sender, receiver) = node
            .gossip()
            .subscribe(topic_id(channel), Vec::new())
            .await
            .map_err(net)?
            .split();
        Ok(Self {
            node: node.clone(),
            key,
            channel: channel.to_string(),
            sender,
            _receiver: receiver,
        })
    }

    pub fn ticket(&self) -> ChannelTicket {
        ChannelTicket::new(&self.channel, vec![self.node.endpoint().addr()])
            .expect("name validated in new")
    }

    pub fn latest(&self) -> Option<Announced> {
        self.node.channels().latest(&self.channel)
    }

    /// Announces `imported` as the next version, unless it is already the latest.
    pub async fn publish(&self, imported: &Imported) -> Result<Option<Announced>> {
        let latest = self.latest();
        if latest.as_ref().is_some_and(|l| l.root() == imported.root) {
            return Ok(None);
        }
        let announcement = Announcement {
            channel: self.channel.clone(),
            seq: latest.map_or(1, |l| l.seq() + 1),
            root: *imported.root.as_bytes(),
            name: imported.meta.name.clone(),
            total_len: imported.meta.total_len,
            ts_ms: now_ms(),
        };
        let signed = Signed::sign(&self.key, ANNOUNCE_CONTEXT, announcement.encode());
        let a = Announced {
            announcement,
            publisher: self.key.public(),
            signed: signed.clone(),
        };
        self.node.channels().record(&a)?;
        tag(&self.node, &version_tag(&self.channel, a.seq()), a.root()).await?;
        self.sender
            .broadcast(encode(&GossipMessage::Announce(signed)))
            .await
            .map_err(net)?;
        Ok(Some(a))
    }
}

/// The tag that keeps a channel version in the store: `<channel>` for the latest, and
/// `<channel>@<seq>` for each one.
pub fn version_tag(channel: &str, seq: u64) -> String {
    format!("{channel}@{seq}")
}

async fn tag(node: &Node, name: &str, root: Hash) -> Result<()> {
    node.store()
        .tags()
        .set(name, iroh_blobs::HashAndFormat::hash_seq(root))
        .await?;
    Ok(())
}

fn encode(msg: &GossipMessage) -> bytes::Bytes {
    postcard::to_allocvec(msg)
        .expect("serialization is infallible")
        .into()
}

#[derive(Debug, Clone)]
pub struct SubscribeOptions {
    /// How often to ask the publishers for their latest announcement, in case gossip missed it.
    pub pull_interval: Duration,
}

impl Default for SubscribeOptions {
    fn default() -> Self {
        Self {
            pull_interval: Duration::from_secs(30),
        }
    }
}

/// Follows one channel, yielding each announcement newer than what this node holds.
#[derive(Debug)]
pub struct Subscription {
    node: Node,
    key: SecretKey,
    ticket: ChannelTicket,
    publishers: Vec<EndpointId>,
    sender: GossipSender,
    receiver: GossipReceiver,
    providers: HashMap<Hash, BTreeSet<EndpointId>>,
    pending: Option<Announced>,
    interval: tokio::time::Interval,
}

impl Subscription {
    pub async fn join(
        node: &Node,
        key: SecretKey,
        ticket: &ChannelTicket,
        opts: SubscribeOptions,
    ) -> Result<Self> {
        let endpoint = node.endpoint();
        endpoint
            .address_lookup()
            .map_err(net)?
            .add(MemoryLookup::from_endpoint_info(ticket.publishers.clone()));
        let me = endpoint.id();
        let bootstrap: Vec<_> = ticket
            .publisher_ids()
            .into_iter()
            .filter(|id| *id != me)
            .collect();
        let (sender, receiver) = node
            .gossip()
            .subscribe(topic_id(&ticket.channel), bootstrap)
            .await
            .map_err(net)?
            .split();
        let mut interval = tokio::time::interval(opts.pull_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        Ok(Self {
            node: node.clone(),
            key,
            publishers: ticket.publisher_ids(),
            ticket: ticket.clone(),
            sender,
            receiver,
            providers: HashMap::new(),
            pending: None,
            interval,
        })
    }

    pub fn channel(&self) -> &str {
        &self.ticket.channel
    }

    /// Waits until gossip has at least one neighbor.
    pub async fn joined(&mut self) -> Result<()> {
        self.receiver.joined().await.map_err(net)
    }

    /// The newest version this node holds.
    pub fn current(&self) -> Option<Announced> {
        self.node.channels().latest(&self.ticket.channel)
    }

    /// Waits for an announcement newer than [`Self::current`]. Intermediate versions are
    /// skipped when a newer one is already known. Announcements arrive over gossip, and are
    /// also pulled from the publishers at start, every pull interval, and from each new
    /// gossip neighbor.
    pub async fn next(&mut self) -> Result<Announced> {
        loop {
            let held = self.current().map_or(0, |a| a.seq());
            if let Some(a) = self.pending.take_if(|a| a.seq() > held) {
                return Ok(a);
            }
            tokio::select! {
                event = self.receiver.next() => match event {
                    Some(Ok(event)) => self.handle(event).await,
                    Some(Err(e)) => return Err(net(e)),
                    None => return Err(Error::Channel("gossip stopped".into())),
                },
                _ = self.interval.tick() => {
                    if self.receiver.neighbors().next().is_none() {
                        self.sender.join_peers(self.bootstrap()).await.map_err(net)?;
                    }
                    self.pull_from(self.publishers.clone()).await;
                }
            }
        }
    }

    /// Where to fetch `a` from: the publishers, then peers that said they have it.
    pub fn source(&self, a: &Announced) -> Source {
        let mut providers = self.ticket.publishers.clone();
        if let Some(peers) = self.providers.get(&a.root()) {
            providers.extend(peers.iter().map(|id| EndpointAddr::from(*id)));
        }
        Source::new(a.root(), providers)
    }

    /// Records that this node now holds `a` and tells the channel it can provide it.
    pub async fn complete(&mut self, a: &Announced) -> Result<()> {
        self.node.channels().record(a)?;
        tag(&self.node, &self.ticket.channel, a.root()).await?;
        let have = Have {
            channel: self.ticket.channel.clone(),
            seq: a.seq(),
            root: a.announcement.root,
        };
        let signed = Signed::sign(&self.key, HAVE_CONTEXT, have.encode());
        self.sender
            .broadcast(encode(&GossipMessage::Have(signed)))
            .await
            .map_err(net)
    }

    fn bootstrap(&self) -> Vec<EndpointId> {
        let me = self.node.endpoint().id();
        self.publishers
            .iter()
            .copied()
            .filter(|id| *id != me)
            .collect()
    }

    fn offer(&mut self, a: Announced) {
        let held = self.current().map_or(0, |c| c.seq());
        let newest = self.pending.as_ref().map_or(held, |p| p.seq().max(held));
        if a.seq() > newest {
            self.pending = Some(a);
        }
    }

    async fn handle(&mut self, event: Event) {
        match event {
            Event::Received(msg) => match postcard::from_bytes(&msg.content) {
                Ok(GossipMessage::Announce(signed)) => {
                    match verify_announcement(signed, &self.ticket.channel, &self.publishers) {
                        Ok(a) => self.offer(a),
                        Err(e) => tracing::debug!("ignoring announcement: {e}"),
                    }
                }
                Ok(GossipMessage::Have(signed)) => {
                    if signed.verify(HAVE_CONTEXT).is_ok()
                        && let Ok(have) = Have::decode(&signed.payload)
                        && have.channel == self.ticket.channel
                    {
                        self.providers
                            .entry(Hash::from_bytes(have.root))
                            .or_default()
                            .insert(signed.signer);
                    }
                }
                Err(e) => tracing::debug!("ignoring gossip message: {e}"),
            },
            Event::NeighborUp(peer) => self.pull_from(vec![peer]).await,
            Event::Lagged => self.pull_from(self.publishers.clone()).await,
            _ => {}
        }
    }

    async fn pull_from(&mut self, peers: Vec<EndpointId>) {
        let me = self.node.endpoint().id();
        for peer in peers.into_iter().filter(|p| *p != me) {
            let pulled = tokio::time::timeout(
                PULL_TIMEOUT,
                pull(
                    self.node.endpoint(),
                    peer,
                    &self.ticket.channel,
                    &self.publishers,
                    1,
                ),
            )
            .await;
            match pulled {
                Ok(Ok(found)) => found.into_iter().for_each(|a| self.offer(a)),
                Ok(Err(e)) => tracing::debug!(%peer, "pull failed: {e}"),
                Err(_) => tracing::debug!(%peer, "pull timed out"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signed(key: &SecretKey, channel: &str, seq: u64) -> Signed {
        let a = Announcement {
            channel: channel.into(),
            seq,
            root: [seq as u8; 32],
            name: "f".into(),
            total_len: 1,
            ts_ms: 0,
        };
        Signed::sign(key, ANNOUNCE_CONTEXT, a.encode())
    }

    #[test]
    fn only_publishers_signatures_are_accepted() {
        let (p, x) = (SecretKey::generate(), SecretKey::generate());
        let publishers = [p.public()];
        verify_announcement(signed(&p, "c", 1), "c", &publishers).unwrap();
        assert!(verify_announcement(signed(&x, "c", 1), "c", &publishers).is_err());
        assert!(verify_announcement(signed(&p, "other", 1), "c", &publishers).is_err());

        let mut tampered = signed(&p, "c", 1);
        let mut a = Announcement::decode(&tampered.payload).unwrap();
        a.root = [9; 32];
        tampered.payload = a.encode();
        assert!(verify_announcement(tampered, "c", &publishers).is_err());

        // An announcement signature cannot be passed off as a provider hint, or the reverse.
        assert!(signed(&p, "c", 1).verify(HAVE_CONTEXT).is_err());
    }

    #[test]
    fn ticket_roundtrip() {
        let addr = EndpointAddr::from(SecretKey::generate().public());
        let ticket = ChannelTicket::new("svc-a/release", vec![addr]).unwrap();
        let s = ticket.to_string();
        assert!(s.starts_with("channel"));
        assert_eq!(s.parse::<ChannelTicket>().unwrap(), ticket);
        assert!(ChannelTicket::new("bad name", vec![]).is_err());
        assert!(ChannelTicket::new("ok", vec![]).is_err());
    }

    #[test]
    fn log_keeps_increasing_seqs_and_persists() {
        let dir = tempfile::tempdir().unwrap();
        let key = SecretKey::generate();
        let channels = Channels::open(dir.path()).unwrap();
        for seq in [1, 2, 3] {
            let a = Announced::from_signed(signed(&key, "c", seq)).unwrap();
            assert!(channels.record(&a).unwrap());
        }
        let stale = Announced::from_signed(signed(&key, "c", 2)).unwrap();
        assert!(!channels.record(&stale).unwrap());
        let other = Announced::from_signed(signed(&key, "d", 1)).unwrap();
        channels.record(&other).unwrap();

        let reopened = Channels::open(dir.path()).unwrap();
        assert_eq!(reopened.names(), ["c", "d"]);
        assert_eq!(reopened.latest("c").unwrap().seq(), 3);
        let seqs: Vec<_> = reopened
            .history("c", 2)
            .iter()
            .map(Announced::seq)
            .collect();
        assert_eq!(seqs, [2, 3]);
        assert!(reopened.history("missing", 5).is_empty());
    }
}
