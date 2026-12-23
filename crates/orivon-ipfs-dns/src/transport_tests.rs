use std::collections::HashMap;
use std::io;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::future::{self, BoxFuture};
use futures::FutureExt;
use libp2p::core::transport::{DialOpts, ListenerId, PortUse, TransportError, TransportEvent};
use libp2p::core::Endpoint;
use libp2p::{Multiaddr, Transport as _};

use super::*;

const PEER: &str = "/p2p/12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP";
const OTHER: &str = "/p2p/12D3KooWJdw4Tux8MAkbsVY6nLNtLnM25jS2EGNC7AFiJRQ6H7Cu";
const SOON: Duration = Duration::from_secs(1);

/// Answers from two tables; a name in neither is one the network says nothing about.
#[derive(Debug, Default)]
struct Table {
    ips: HashMap<String, Vec<IpAddr>>,
    /// Before each IP address is given.
    after: Duration,
    records: Mutex<HashMap<String, Vec<String>>>,
    asked: Mutex<Vec<String>>,
}

#[async_trait]
impl Names for Table {
    async fn addresses(&self, host: &str) -> Result<Vec<IpAddr>, String> {
        self.asked.lock().unwrap().push(host.into());
        tokio::time::sleep(self.after).await;
        match self.ips.get(host) {
            Some(ips) => Ok(ips.clone()),
            None => future::pending().await,
        }
    }

    async fn dnsaddr_records(&self, host: &str) -> Result<Vec<String>, String> {
        self.asked.lock().unwrap().push(host.into());
        let records = self.records.lock().unwrap().get(host).cloned();
        match records {
            Some(records) => Ok(records),
            None => future::pending().await,
        }
    }
}

/// Reaches the addresses in `up`, refuses those in `down`, and hears nothing from the others.
#[derive(Clone, Default)]
struct Network {
    up: Vec<&'static str>,
    down: Vec<&'static str>,
    dialled: Arc<Mutex<Vec<String>>>,
}

impl libp2p::Transport for Network {
    type Output = String;
    type Error = io::Error;
    type ListenerUpgrade = future::Ready<Result<String, io::Error>>;
    type Dial = BoxFuture<'static, Result<String, io::Error>>;

    fn listen_on(
        &mut self,
        _: ListenerId,
        addr: Multiaddr,
    ) -> Result<(), TransportError<io::Error>> {
        Err(TransportError::MultiaddrNotSupported(addr))
    }

    fn remove_listener(&mut self, _: ListenerId) -> bool {
        false
    }

    fn dial(
        &mut self,
        addr: Multiaddr,
        _: DialOpts,
    ) -> Result<Self::Dial, TransportError<io::Error>> {
        let addr = addr.to_string();
        self.dialled.lock().unwrap().push(addr.clone());
        let is = |list: &[&str]| list.iter().any(|known| addr.starts_with(known));
        Ok(if is(&self.up) {
            future::ready(Ok(addr)).boxed()
        } else if is(&self.down) {
            future::ready(Err(io::ErrorKind::ConnectionRefused.into())).boxed()
        } else {
            future::pending().boxed()
        })
    }

    fn poll(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<TransportEvent<Self::ListenerUpgrade, io::Error>> {
        Poll::Pending
    }
}

fn table(ips: &[(&str, &[&str])], records: &[(&str, &[String])]) -> Arc<Table> {
    Arc::new(Table {
        ips: ips
            .iter()
            .map(|(host, ips)| {
                (
                    host.to_string(),
                    ips.iter().map(|ip| ip.parse().unwrap()).collect(),
                )
            })
            .collect(),
        records: Mutex::new(
            records
                .iter()
                .map(|(host, records)| (host.to_string(), records.to_vec()))
                .collect(),
        ),
        ..Table::default()
    })
}

fn record(addr: &str) -> String {
    format!("dnsaddr={addr}{PEER}")
}

async fn dial(network: &Network, resolver: &Resolver, addr: &str) -> Result<String, String> {
    let opts = DialOpts {
        role: Endpoint::Dialer,
        port_use: PortUse::Reuse,
    };
    let dial = Transport::new(network.clone(), resolver.clone())
        .dial(addr.parse().unwrap(), opts)
        .map_err(|err| err.to_string())?;
    tokio::time::timeout(SOON, dial)
        .await
        .map_err(|_| "nothing within a second".to_string())?
        .map_err(|err| err.to_string())
}

#[tokio::test]
async fn an_address_without_a_name_goes_straight_through() {
    let names = table(&[], &[]);
    let network = Network {
        up: vec!["/ip4/192.0.2.1/"],
        ..Network::default()
    };

    let reached = dial(
        &network,
        &Resolver::new(names.clone()),
        "/ip4/192.0.2.1/tcp/4001",
    )
    .await;

    assert_eq!(reached.unwrap(), "/ip4/192.0.2.1/tcp/4001");
    assert!(names.asked.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_name_is_dialled_at_the_addresses_of_its_family_only() {
    let names = table(&[("peer.test", &["192.0.2.1", "2001:db8::1"])], &[]);
    let resolver = Resolver::new(names);
    for (kind, dialled) in [
        ("dns4", vec!["/ip4/192.0.2.1/tcp/1"]),
        ("dns6", vec!["/ip6/2001:db8::1/tcp/1"]),
        (
            "dns",
            vec!["/ip4/192.0.2.1/tcp/1", "/ip6/2001:db8::1/tcp/1"],
        ),
    ] {
        let network = Network {
            down: vec!["/"],
            ..Network::default()
        };

        let refused = dial(&network, &resolver, &format!("/{kind}/peer.test/tcp/1")).await;

        assert!(refused.unwrap_err().contains("refused"));
        assert_eq!(*network.dialled.lock().unwrap(), dialled, "{kind}");
    }
}

/// The first two records are an address and a name that never answer.
#[tokio::test]
async fn a_silent_name_and_a_silent_address_hold_back_no_other() {
    let names = table(
        &[("good.test", &["192.0.2.9"])],
        &[(
            "peers.test",
            &[
                record("/ip4/192.0.2.1/tcp/1"),
                record("/dns4/silent.test/tcp/1"),
                record("/dns4/good.test/tcp/1"),
            ],
        )],
    );
    let network = Network {
        up: vec!["/ip4/192.0.2.9/"],
        ..Network::default()
    };

    let reached = dial(
        &network,
        &Resolver::new(names),
        &format!("/dnsaddr/peers.test{PEER}"),
    )
    .await;

    assert_eq!(reached.unwrap(), format!("/ip4/192.0.2.9/tcp/1{PEER}"));
}

#[tokio::test]
async fn a_dnsaddr_gives_the_asked_peers_tcp_addresses() {
    let names = table(
        &[],
        &[(
            "peers.test",
            &[
                record("/ip4/192.0.2.1/udp/4001/quic-v1"),
                record("/dns4/relay.test/tcp/443/wss"),
                format!("dnsaddr=/ip4/192.0.2.2/tcp/4001{OTHER}"),
                "v=spf1 -all".to_string(),
                record("/ip4/192.0.2.3/tcp/4001"),
            ],
        )],
    );
    let network = Network {
        down: vec!["/"],
        ..Network::default()
    };

    let _ = dial(
        &network,
        &Resolver::new(names.clone()),
        &format!("/dnsaddr/peers.test{PEER}"),
    )
    .await;

    assert_eq!(
        *network.dialled.lock().unwrap(),
        [format!("/ip4/192.0.2.3/tcp/4001{PEER}")]
    );
    assert_eq!(
        *names.asked.lock().unwrap(),
        ["peers.test"],
        "a name in front of a WebSocket"
    );
}

/// This build has no transport for these, and a peer of the DHT can list as many as it likes.
#[tokio::test]
async fn nobody_is_asked_for_the_name_in_front_of_quic_or_a_websocket() {
    let names = table(&[("peer.test", &["192.0.2.1"])], &[]);
    for beyond in ["udp/4001/quic-v1", "tcp/443/wss", "tcp/4001/tls/ws"] {
        let addr = format!("/dns4/peer.test/{beyond}{PEER}");

        let refused = dial(&Network::default(), &Resolver::new(names.clone()), &addr).await;

        let refused = refused.unwrap_err();
        assert!(refused.contains("not supported"), "{beyond}: {refused}");
    }
    assert!(names.asked.lock().unwrap().is_empty());
}

/// Orivon's host takes over 6 s for a name where DNS-over-HTTPS is dropped.
#[tokio::test(start_paused = true)]
async fn a_starting_peers_name_may_take_longer_than_a_dial() {
    let limit = Duration::from_secs(5);
    let names = Arc::new(Table {
        ips: HashMap::from([("slow.test".into(), vec!["192.0.2.1".parse().unwrap()])]),
        after: Duration::from_secs(7),
        ..Table::default()
    });
    let network = Network {
        up: vec!["/ip4/192.0.2.1/"],
        ..Network::default()
    };
    let starting: Multiaddr = format!("/dns4/slow.test/tcp/1{PEER}").parse().unwrap();
    let other: Multiaddr = format!("/dns4/slow.test/tcp/1{OTHER}").parse().unwrap();
    let resolver = Resolver::new(names).remembering([starting.clone()]);
    let mut transport = Transport::new(network, resolver).within(limit);
    let opts = DialOpts {
        role: Endpoint::Dialer,
        port_use: PortUse::Reuse,
    };

    let reached = transport.dial(starting, opts).unwrap().await;
    let asked = tokio::time::Instant::now();
    let given_up = transport.dial(other, opts).unwrap().await;

    assert_eq!(reached.unwrap(), format!("/ip4/192.0.2.1/tcp/1{PEER}"));
    assert!(given_up.is_err());
    assert_eq!(asked.elapsed(), limit);
}

#[tokio::test]
async fn names_that_point_at_each_other_end() {
    let names = table(
        &[],
        &[
            ("a.test", &[record("/dnsaddr/b.test")]),
            ("b.test", &[record("/dnsaddr/a.test")]),
        ],
    );

    let err = dial(
        &Network::default(),
        &Resolver::new(names.clone()),
        &format!("/dnsaddr/a.test{PEER}"),
    )
    .await
    .unwrap_err();

    assert!(err.contains("too many names"), "{err}");
    assert_eq!(names.asked.lock().unwrap().len(), 32);
}

#[tokio::test]
async fn one_name_gives_a_bounded_number_of_addresses() {
    let many: Vec<String> = (0..200)
        .map(|n| record(&format!("/ip4/192.0.2.{n}/tcp/1")))
        .collect();
    let network = Network {
        down: vec!["/"],
        ..Network::default()
    };

    let _ = dial(
        &network,
        &Resolver::new(table(&[], &[("peers.test", &many)])),
        &format!("/dnsaddr/peers.test{PEER}"),
    )
    .await;

    assert_eq!(network.dialled.lock().unwrap().len(), 16);
}

#[tokio::test]
async fn a_starting_peers_addresses_are_used_when_its_name_is_silent_later() {
    let asked = format!("/dnsaddr/start.test{PEER}");
    let provider = format!("/dnsaddr/provider.test{PEER}");
    let names = table(
        &[],
        &[
            ("start.test", &[record("/ip4/192.0.2.1/tcp/1")]),
            ("provider.test", &[record("/ip4/192.0.2.1/tcp/1")]),
        ],
    );
    let network = Network {
        up: vec!["/ip4/192.0.2.1/"],
        ..Network::default()
    };
    let resolver = Resolver::new(names.clone()).remembering([asked.parse().unwrap()]);
    for addr in [&asked, &provider] {
        dial(&network, &resolver, addr).await.unwrap();
    }

    names.records.lock().unwrap().clear();
    names.asked.lock().unwrap().clear();

    dial(&network, &resolver, &asked).await.unwrap();
    assert_eq!(
        *names.asked.lock().unwrap(),
        ["start.test"],
        "asked afresh beside it"
    );
    assert!(
        dial(&network, &resolver, &provider).await.is_err(),
        "only starting peers are kept"
    );
}

/// Where a peer is reached at an address it published, nobody is asked for what it publishes now.
#[tokio::test(start_paused = true)]
async fn a_dnsaddr_name_is_asked_after_the_other_addresses_of_its_peer_had_a_start() {
    let names = table(&[], &[("start.test", &[record("/ip4/192.0.2.1/tcp/1")])]);
    let network = Network {
        up: vec!["/ip4/192.0.2.1/"],
        ..Network::default()
    };
    let dnsaddr: Multiaddr = format!("/dnsaddr/start.test{PEER}").parse().unwrap();
    let opts = DialOpts {
        role: Endpoint::Dialer,
        port_use: PortUse::Reuse,
    };
    for (other, waited) in [(PEER, 3), (OTHER, 0)] {
        let other = format!("/ip4/192.0.2.7/tcp/1{other}").parse().unwrap();
        let resolver = Resolver::new(names.clone()).remembering([dnsaddr.clone(), other]);
        let mut transport = Transport::new(network.clone(), resolver);
        let begun = tokio::time::Instant::now();

        transport
            .dial(dnsaddr.clone(), opts)
            .unwrap()
            .await
            .unwrap();

        assert_eq!(begun.elapsed().as_secs(), waited);
    }
}

#[tokio::test]
async fn what_a_starting_peers_plain_name_gave_is_dialled_before_it_is_answered_again() {
    let asked = format!("/dns4/start.test/tcp/1{PEER}");
    let names = Arc::new(Table {
        ips: HashMap::from([("start.test".into(), vec!["192.0.2.1".parse().unwrap()])]),
        after: SOON / 2,
        ..Table::default()
    });
    let network = Network {
        up: vec!["/ip4/192.0.2.1/"],
        ..Network::default()
    };
    let resolver = Resolver::new(names).remembering([asked.parse().unwrap()]);
    dial(&network, &resolver, &asked).await.unwrap();
    let again = std::time::Instant::now();

    let reached = dial(&network, &resolver, &asked).await.unwrap();

    assert_eq!(reached, format!("/ip4/192.0.2.1/tcp/1{PEER}"));
    assert!(again.elapsed() < SOON / 4, "{:?}", again.elapsed());
}

#[tokio::test]
async fn a_new_answer_is_dialled_beside_a_remembered_address_and_replaces_it() {
    let asked = format!("/dnsaddr/start.test{PEER}");
    let names = table(&[], &[("start.test", &[record("/ip4/192.0.2.1/tcp/1")])]);
    let resolver = Resolver::new(names.clone()).remembering([asked.parse().unwrap()]);
    let old = Network {
        up: vec!["/ip4/192.0.2.1/"],
        ..Network::default()
    };
    dial(&old, &resolver, &asked).await.unwrap();
    names
        .records
        .lock()
        .unwrap()
        .insert("start.test".into(), vec![record("/ip4/192.0.2.2/tcp/1")]);
    let moved = Network {
        up: vec!["/ip4/192.0.2.2/"],
        ..Network::default()
    };

    let reached = dial(&moved, &resolver, &asked).await.unwrap();

    assert_eq!(reached, format!("/ip4/192.0.2.2/tcp/1{PEER}"));
    names.records.lock().unwrap().clear();
    dial(&moved, &resolver, &asked).await.unwrap();
    assert_eq!(moved.dialled.lock().unwrap().last(), Some(&reached));
}
