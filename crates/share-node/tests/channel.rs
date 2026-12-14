//! Channels between nodes on loopback, no relay or address lookup.

use std::io::Cursor;
use std::path::Path;
use std::time::Duration;

use iroh::endpoint::presets;
use iroh::{Endpoint, EndpointAddr, RelayMode, SecretKey};
use iroh_share_core::analyze::compare;
use iroh_share_core::chunk::{ChunkerConfig, Strategy};
use iroh_share_node::channel::{
    Announced, ChannelTicket, Channels, Publisher, SubscribeOptions, Subscription, pull,
    version_tag,
};
use iroh_share_node::fetch::{Fetched, export, fetch};
use iroh_share_node::node::Node;
use iroh_share_node::publish::import;
use iroh_share_node::{MemStore, Store};

const CDC_4K: Strategy = Strategy::Cdc(ChunkerConfig::with_avg(4096));
const CHANNEL: &str = "svc-a/release";
const WAIT: Duration = Duration::from_secs(20);

fn random_bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed | 1;
    (0..len)
        .map(|_| {
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            (x.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 56) as u8
        })
        .collect()
}

/// Gossip delivery only: the periodic pull never fires again after the first one.
fn push_only() -> SubscribeOptions {
    SubscribeOptions {
        pull_interval: Duration::from_secs(3600),
    }
}

struct Peer {
    node: Node,
    store: Store,
    key: SecretKey,
}

impl Peer {
    async fn new() -> Self {
        let key = SecretKey::generate();
        let endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(key.clone())
            .relay_mode(RelayMode::Disabled)
            .clear_ip_transports()
            .bind_addr("127.0.0.1:0")
            .unwrap()
            .bind()
            .await
            .unwrap();
        let store: Store = MemStore::new().into();
        Self {
            node: Node::spawn(endpoint, &store, Channels::in_memory()),
            store,
            key,
        }
    }

    async fn addr(&self) -> EndpointAddr {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let addr = self.node.endpoint().addr();
                if addr.ip_addrs().next().is_some() {
                    return addr;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("endpoint has no direct address")
    }

    async fn subscribe(&self, ticket: &ChannelTicket, opts: SubscribeOptions) -> Subscription {
        let mut sub = Subscription::join(&self.node, self.key.clone(), ticket, opts)
            .await
            .unwrap();
        tokio::time::timeout(WAIT, sub.joined())
            .await
            .expect("never joined the channel")
            .unwrap();
        sub
    }

    /// Waits for the next announcement, fetches it and records it, like `subscribe` does.
    async fn follow(&self, sub: &mut Subscription) -> (Announced, Fetched) {
        let a = tokio::time::timeout(WAIT, sub.next())
            .await
            .expect("no announcement arrived")
            .unwrap();
        let tag = version_tag(sub.channel(), a.seq());
        let fetched = fetch(
            &self.store,
            self.node.endpoint(),
            &sub.source(&a),
            Some(&tag),
            &mut |_| {},
        )
        .await
        .unwrap();
        sub.complete(&a).await.unwrap();
        (a, fetched)
    }

    async fn exported(&self, dir: &Path, a: &Announced) -> Vec<u8> {
        let out = dir.join(format!("{}-{}.out", self.node.endpoint().id(), a.seq()));
        export(&self.store, a.root(), &out).await.unwrap();
        std::fs::read(out).unwrap()
    }
}

async fn publish(peer: &Peer, publisher: &Publisher, dir: &Path, data: &[u8]) -> Announced {
    let path = dir.join("game.pak");
    std::fs::write(&path, data).unwrap();
    let imported = import(&peer.store, &path, CDC_4K, CHANNEL).await.unwrap();
    publisher
        .publish(&imported)
        .await
        .unwrap()
        .expect("a new version")
}

async fn publisher(peer: &Peer) -> (Publisher, ChannelTicket) {
    let publisher = Publisher::new(&peer.node, peer.key.clone(), CHANNEL)
        .await
        .unwrap();
    let ticket = ChannelTicket::new(CHANNEL, vec![peer.addr().await]).unwrap();
    (publisher, ticket)
}

fn versions() -> (Vec<u8>, Vec<u8>) {
    let v1 = random_bytes(1, 256 * 1024);
    let mut v2 = v1.clone();
    v2.splice(100_000..100_000, random_bytes(2, 3000));
    (v1, v2)
}

#[tokio::test]
async fn subscribers_converge_on_each_version_by_push() {
    let dir = tempfile::tempdir().unwrap();
    let (p, a, b) = (Peer::new().await, Peer::new().await, Peer::new().await);
    let (publisher, ticket) = publisher(&p).await;
    let mut subs = [
        (&a, a.subscribe(&ticket, push_only()).await),
        (&b, b.subscribe(&ticket, push_only()).await),
    ];
    let (v1, v2) = versions();

    let first = publish(&p, &publisher, dir.path(), &v1).await;
    assert_eq!(first.seq(), 1);
    for (peer, sub) in &mut subs {
        let (got, fetched) = peer.follow(sub).await;
        assert_eq!(got, first);
        assert_eq!(fetched.reused_chunks, 0);
        assert_eq!(peer.exported(dir.path(), &got).await, v1);
    }

    let second = publish(&p, &publisher, dir.path(), &v2).await;
    assert_eq!(second.seq(), 2);
    let predicted = compare(Cursor::new(&v1), Cursor::new(&v2), CDC_4K).unwrap();
    for (peer, sub) in &mut subs {
        let (got, fetched) = peer.follow(sub).await;
        assert_eq!(got, second);
        assert_eq!(fetched.fetched_chunks, predicted.missing_distinct_chunks);
        assert_eq!(peer.exported(dir.path(), &got).await, v2);
        assert_eq!(sub.current(), Some(second.clone()));
        let tag = peer.store.tags().get(CHANNEL).await.unwrap().unwrap();
        assert_eq!(tag.hash, second.root());
    }
}

#[tokio::test]
async fn republishing_the_same_file_is_not_a_new_version() {
    let dir = tempfile::tempdir().unwrap();
    let p = Peer::new().await;
    let (publisher, _) = publisher(&p).await;
    let (v1, _) = versions();
    publish(&p, &publisher, dir.path(), &v1).await;
    let path = dir.path().join("game.pak");
    let again = import(&p.store, &path, CDC_4K, CHANNEL).await.unwrap();
    assert_eq!(publisher.publish(&again).await.unwrap(), None);
    assert_eq!(publisher.latest().unwrap().seq(), 1);
}

#[tokio::test]
async fn late_joiner_catches_up_by_pull() {
    let dir = tempfile::tempdir().unwrap();
    let p = Peer::new().await;
    let (publisher, ticket) = publisher(&p).await;
    let (v1, v2) = versions();
    publish(&p, &publisher, dir.path(), &v1).await;
    let second = publish(&p, &publisher, dir.path(), &v2).await;

    let late = Peer::new().await;
    let history = pull(
        late.node.endpoint(),
        p.addr().await,
        CHANNEL,
        &[p.node.endpoint().id()],
        10,
    )
    .await
    .unwrap();
    assert_eq!(
        history
            .announcements
            .iter()
            .map(Announced::seq)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert!(history.holders.is_empty());

    let mut sub = late.subscribe(&ticket, push_only()).await;
    let (got, _) = late.follow(&mut sub).await;
    assert_eq!(got, second, "skips straight to the newest version");
    assert_eq!(late.exported(dir.path(), &got).await, v2);

    // Subscribers answer pulls too, for the versions they hold, and name themselves as holders.
    let other = Peer::new().await;
    let from_subscriber = pull(
        other.node.endpoint(),
        late.addr().await,
        CHANNEL,
        &[p.node.endpoint().id()],
        10,
    )
    .await
    .unwrap();
    assert_eq!(from_subscriber.announcements, std::slice::from_ref(&second));
    let holders: Vec<_> = from_subscriber
        .holders
        .iter()
        .map(|h| (h.peer, h.seq, h.root))
        .collect();
    assert_eq!(holders, [(late.node.endpoint().id(), 2, second.root())]);
}

#[tokio::test]
async fn late_joiner_fetches_from_subscribers_too() {
    let dir = tempfile::tempdir().unwrap();
    let (p, a) = (Peer::new().await, Peer::new().await);
    let (publisher, ticket) = publisher(&p).await;
    let mut sub_a = a.subscribe(&ticket, push_only()).await;
    let (v1, _) = versions();
    let first = publish(&p, &publisher, dir.path(), &v1).await;
    a.follow(&mut sub_a).await;

    // `a` says it holds #1 over gossip; the publisher remembers and passes that on in pulls.
    let a_id = a.node.endpoint().id();
    tokio::time::timeout(WAIT, async {
        while p.node.channels().holders(CHANNEL, first.root()) != [a_id] {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the publisher never heard that a holds #1");

    let late = Peer::new().await;
    let mut sub = late.subscribe(&ticket, push_only()).await;
    let (got, fetched) = late.follow(&mut sub).await;
    assert_eq!(got, first);
    let served: Vec<_> = fetched.served.iter().map(|s| s.provider).collect();
    assert!(
        served.contains(&a_id),
        "nothing from the subscriber: {served:?}"
    );
    assert!(served.contains(&p.node.endpoint().id()), "{served:?}");
    assert_eq!(late.exported(dir.path(), &got).await, v1);
}

#[tokio::test]
async fn announcements_from_other_nodes_are_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let (p, a, x) = (Peer::new().await, Peer::new().await, Peer::new().await);
    let (publisher, ticket) = publisher(&p).await;
    let mut sub = a.subscribe(&ticket, push_only()).await;

    // `x` joins the same swarm and announces under the channel's name with its own key.
    let _x_sub = x.subscribe(&ticket, push_only()).await;
    let forger = Publisher::new(&x.node, x.key.clone(), CHANNEL)
        .await
        .unwrap();
    let (v1, v2) = versions();
    let forged = publish(&x, &forger, dir.path(), &v2).await;
    assert_eq!(forged.publisher, x.node.endpoint().id());
    assert!(
        tokio::time::timeout(Duration::from_secs(3), sub.next())
            .await
            .is_err(),
        "accepted an announcement from a node that is not a publisher"
    );

    let real = publish(&p, &publisher, dir.path(), &v1).await;
    let (got, _) = a.follow(&mut sub).await;
    assert_eq!(got, real);
}
