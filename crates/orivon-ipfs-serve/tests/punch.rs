//! A serve node that punches, against in-process relays on the loopback interface: it finds them
//! by the hop protocol they advertise, holds two reservations, replaces a relay that refuses, and
//! works out the address a visitor is told from what the relays see of it.
#![cfg(not(target_os = "wasi"))]

mod support;

use libp2p::Multiaddr;
use orivon_ipfs_serve::{KeptBlocks, NodeStatus, P2pConfig, PunchState, ServeNode};
use std::time::Duration;
use support::{eventually, free_port, start_relay, start_relay_holding, Relay};

const LIMIT: Duration = Duration::from_secs(40);

/// A node with no listener that punches from a port of its own and finds relays through the
/// DHT's bootstrap peers, which here are the relays themselves.
async fn punching_node(relays: &[&Relay], port: u16) -> ServeNode {
    let bootstrap = relays.iter().map(|relay| relay.bootstrap()).collect();
    ServeNode::start_with_p2p(
        KeptBlocks::default(),
        true,
        Some(P2pConfig::new(0).with_dht(bootstrap).with_punch_port(port)),
    )
    .await
    .expect("the node starts")
}

async fn status_where(node: &ServeNode, what: &str, ok: impl Fn(&NodeStatus) -> bool) -> NodeStatus {
    let ok = &ok;
    eventually(what, LIMIT, || async move {
        let status = node.status().await.unwrap();
        ok(&status).then_some(status)
    })
    .await
}

#[tokio::test]
async fn a_punching_node_names_what_it_can_do() {
    let relay = start_relay().await;
    let node = punching_node(&[&relay], free_port()).await;
    assert_eq!(node.features(), Some("serve,listen,provide,punch"));
}

#[tokio::test]
async fn a_node_that_punches_holds_two_reservations_on_relays_it_found() {
    let relays = [
        start_relay().await,
        start_relay().await,
        start_relay().await,
        start_relay().await,
    ];
    let node = punching_node(&relays.each_ref().map(|relay| relay), free_port()).await;
    let status = status_where(&node, "two reservations", |status| status.relays.len() == 2).await;
    let punch = status.punch.expect("a node that punches reports it");
    assert_eq!(punch.relays_held, 2);
    assert_eq!(punch.relays_known, 4);
    // Nothing asks for a third once two are held.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let held: usize = relays.iter().map(Relay::reservations).sum();
    assert_eq!(held, 2);
    assert_eq!(node.status().await.unwrap().relays.len(), 2);
}

#[tokio::test]
async fn a_relay_that_refuses_is_replaced_by_one_that_accepts() {
    let refusing = [start_relay_holding(0).await, start_relay_holding(0).await];
    let accepting = start_relay().await;
    let node = punching_node(&[&refusing[0], &refusing[1], &accepting], free_port()).await;
    let status = status_where(&node, "a reservation", |status| !status.relays.is_empty()).await;
    assert_eq!(status.relays.len(), 1);
    assert_eq!(accepting.reservations(), 1);
    assert_eq!(refusing[0].reservations() + refusing[1].reservations(), 0);
}

#[tokio::test]
async fn relays_that_see_the_node_at_the_punch_port_agree_on_the_candidate() {
    let relays = [start_relay().await, start_relay().await];
    let port = free_port();
    let node = punching_node(&[&relays[0], &relays[1]], port).await;
    let status = status_where(&node, "a punch that is ready", |status| {
        status
            .punch
            .as_ref()
            .is_some_and(|punch| punch.state == PunchState::Ready)
    })
    .await;
    let candidate: Multiaddr = format!("/ip4/127.0.0.1/tcp/{port}").parse().unwrap();
    assert_eq!(status.punch.unwrap().candidate, Some(candidate));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_punch_port_another_socket_holds_looks_like_a_symmetric_nat() {
    // The port cannot be used, so each connection leaves from a port of its own and the relays
    // see the node at a different one each.
    let held = std::net::TcpListener::bind("0.0.0.0:0").unwrap();
    let port = held.local_addr().unwrap().port();
    let relays = [start_relay().await, start_relay().await];
    let node = punching_node(&[&relays[0], &relays[1]], port).await;
    let status = status_where(&node, "a symmetric NAT", |status| {
        status
            .punch
            .as_ref()
            .is_some_and(|punch| punch.state == PunchState::SymmetricNat)
    })
    .await;
    assert_eq!(status.punch.unwrap().candidate, None);
}

#[tokio::test]
async fn a_node_that_does_not_punch_reports_nothing_of_it() {
    let relay = start_relay().await;
    let node = ServeNode::start_with_p2p(
        KeptBlocks::default(),
        true,
        Some(P2pConfig::new(free_port()).with_relays(vec![relay.bootstrap()])),
    )
    .await
    .unwrap();
    let status = status_where(&node, "a reservation", |status| !status.relays.is_empty()).await;
    assert_eq!(status.punch, None);
}
