use std::{
    collections::{hash_map::Entry, HashMap},
    io,
    sync::{Arc, Mutex, MutexGuard},
};

use futures::channel::mpsc;
use libp2p_identity::PeerId;
use libp2p_swarm::{ConnectionId, Stream, StreamProtocol};
use rand::seq::IteratorRandom as _;
use std::collections::HashSet;

use crate::{handler::NewStream, AlreadyRegistered, IncomingStreams};

/// How many inbound streams of one protocol wait to be taken from [`IncomingStreams`].
const INBOUND_STREAMS_WAITING: usize = 128;

pub(crate) struct Shared {
    /// Tracks the supported inbound protocols created via
    /// [`Control::accept`](crate::Control::accept).
    ///
    /// For each [`StreamProtocol`], we hold the [`mpsc::Sender`] corresponding to the
    /// [`mpsc::Receiver`] in [`IncomingStreams`].
    supported_inbound_protocols: HashMap<StreamProtocol, mpsc::Sender<(PeerId, Stream)>>,

    connections: HashMap<ConnectionId, PeerId>,
    senders: HashMap<ConnectionId, mpsc::Sender<NewStream>>,
    /// The connections that run through a circuit relay.
    relayed: HashSet<ConnectionId>,

    /// Tracks channel pairs for a peer whilst we are dialing them.
    pending_channels: HashMap<PeerId, (mpsc::Sender<NewStream>, mpsc::Receiver<NewStream>)>,

    /// Sender for peers we want to dial.
    ///
    /// We manage this through a channel to avoid locks as part of
    /// [`NetworkBehaviour::poll`](libp2p_swarm::NetworkBehaviour::poll).
    dial_sender: mpsc::Sender<PeerId>,
}

impl Shared {
    pub(crate) fn lock(shared: &Arc<Mutex<Shared>>) -> MutexGuard<'_, Shared> {
        shared.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Shared {
    pub(crate) fn new(dial_sender: mpsc::Sender<PeerId>) -> Self {
        Self {
            dial_sender,
            connections: Default::default(),
            senders: Default::default(),
            relayed: Default::default(),
            pending_channels: Default::default(),
            supported_inbound_protocols: Default::default(),
        }
    }

    pub(crate) fn accept(
        &mut self,
        protocol: StreamProtocol,
    ) -> Result<IncomingStreams, AlreadyRegistered> {
        self.supported_inbound_protocols
            .retain(|_, sender| !sender.is_closed());

        if self.supported_inbound_protocols.contains_key(&protocol) {
            return Err(AlreadyRegistered);
        }

        let (sender, receiver) = mpsc::channel(INBOUND_STREAMS_WAITING);
        self.supported_inbound_protocols
            .insert(protocol.clone(), sender);

        Ok(IncomingStreams::new(receiver))
    }

    /// Lists the protocols for which we have an active [`IncomingStreams`] instance.
    pub(crate) fn supported_inbound_protocols(&mut self) -> Vec<StreamProtocol> {
        self.supported_inbound_protocols
            .retain(|_, sender| !sender.is_closed());

        self.supported_inbound_protocols.keys().cloned().collect()
    }

    pub(crate) fn on_inbound_stream(
        &mut self,
        remote: PeerId,
        stream: Stream,
        protocol: StreamProtocol,
    ) {
        match self.supported_inbound_protocols.entry(protocol.clone()) {
            Entry::Occupied(mut entry) => match entry.get_mut().try_send((remote, stream)) {
                Ok(()) => {}
                Err(e) if e.is_full() => {
                    tracing::debug!(%protocol, "Channel is full, dropping inbound stream");
                }
                Err(e) if e.is_disconnected() => {
                    tracing::debug!(%protocol, "Channel is gone, dropping inbound stream");
                    entry.remove();
                }
                _ => unreachable!(),
            },
            Entry::Vacant(_) => {
                tracing::debug!(%protocol, "channel is gone, dropping inbound stream");
            }
        }
    }

    pub(crate) fn on_connection_established(&mut self, conn: ConnectionId, peer: PeerId) {
        self.connections.insert(conn, peer);
    }

    pub(crate) fn on_connection_closed(&mut self, conn: ConnectionId) {
        self.connections.remove(&conn);
        self.senders.remove(&conn);
        self.relayed.remove(&conn);
    }

    /// Records that `conn` runs through a circuit relay, so a stream is opened on a direct
    /// connection to the same peer instead when there is one.
    pub(crate) fn mark_relayed(&mut self, conn: ConnectionId) {
        self.relayed.insert(conn);
    }

    pub(crate) fn on_dial_failure(&mut self, peer: PeerId, reason: String) {
        let Some((_, mut receiver)) = self.pending_channels.remove(&peer) else {
            return;
        };

        while let Ok(Some(new_stream)) = receiver.try_next() {
            let _ = new_stream
                .sender
                .send(Err(crate::OpenStreamError::Io(io::Error::new(
                    io::ErrorKind::NotConnected,
                    reason.clone(),
                ))));
        }
    }

    pub(crate) fn sender(&mut self, peer: PeerId) -> mpsc::Sender<NewStream> {
        // A direct connection to the peer, else any: a connection through a relay is limited, and
        // one that was only needed to set up a direct connection closes soon after it exists.
        let of_peer = || {
            self.connections
                .iter()
                .filter_map(|(c, p)| (p == &peer).then_some(c))
        };
        let maybe_sender = of_peer()
            .filter(|c| !self.relayed.contains(*c))
            .choose(&mut rand::thread_rng())
            .or_else(|| of_peer().choose(&mut rand::thread_rng()))
            .and_then(|c| self.senders.get(c));

        match maybe_sender {
            Some(sender) => {
                tracing::debug!("Returning sender to existing connection");

                sender.clone()
            }
            None => {
                tracing::debug!(%peer, "Not connected to peer, initiating dial");

                let (sender, _) = self
                    .pending_channels
                    .entry(peer)
                    .or_insert_with(|| mpsc::channel(0));

                let _ = self.dial_sender.try_send(peer);

                sender.clone()
            }
        }
    }

    pub(crate) fn receiver(
        &mut self,
        peer: PeerId,
        connection: ConnectionId,
    ) -> mpsc::Receiver<NewStream> {
        // The handler this is for may take an inbound stream before the swarm reports the
        // connection. A stream asked for in between must find the connection too: the swarm
        // refuses the dial it would wait for, and says nothing.
        self.connections.insert(connection, peer);

        if let Some((sender, receiver)) = self.pending_channels.remove(&peer) {
            tracing::debug!(%peer, %connection, "Returning existing pending receiver");

            self.senders.insert(connection, sender);
            return receiver;
        }

        tracing::debug!(%peer, %connection, "Creating new channel pair");

        let (sender, receiver) = mpsc::channel(0);
        self.senders.insert(connection, sender);

        receiver
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(text: &str) -> PeerId {
        text.parse().unwrap()
    }

    fn shared() -> Shared {
        Shared::new(mpsc::channel(0).0)
    }

    fn connect(shared: &mut Shared, peer: PeerId, id: usize, relayed: bool) -> ConnectionId {
        let conn = ConnectionId::new_unchecked(id);
        let _receiver = shared.receiver(peer, conn);
        shared.on_connection_established(conn, peer);
        if relayed {
            shared.mark_relayed(conn);
        }
        conn
    }

    fn is_sender_of(shared: &Shared, sender: &mpsc::Sender<NewStream>, conn: ConnectionId) -> bool {
        sender.same_receiver(shared.senders.get(&conn).unwrap())
    }

    const ALICE: &str = "12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP";
    const BOB: &str = "12D3KooWJdw4Tux8MAkbsVY6nLNtLnM25jS2EGNC7AFiJRQ6H7Cu";

    #[test]
    fn a_stream_opens_on_a_direct_connection_when_there_is_one() {
        let alice = peer(ALICE);
        let mut shared = shared();
        let relayed = connect(&mut shared, alice, 1, true);
        let direct = connect(&mut shared, alice, 2, false);
        let other = connect(&mut shared, peer(BOB), 3, false);
        for _ in 0..64 {
            let sender = shared.sender(alice);
            assert!(is_sender_of(&shared, &sender, direct));
            assert!(!is_sender_of(&shared, &sender, relayed));
            assert!(!is_sender_of(&shared, &sender, other));
        }
    }

    #[test]
    fn a_stream_opens_on_a_relayed_connection_when_it_is_the_only_one() {
        let alice = peer(ALICE);
        let mut shared = shared();
        let relayed = connect(&mut shared, alice, 1, true);
        let sender = shared.sender(alice);
        assert!(is_sender_of(&shared, &sender, relayed));
    }

    #[test]
    fn a_closed_relayed_connection_is_forgotten() {
        let alice = peer(ALICE);
        let mut shared = shared();
        let relayed = connect(&mut shared, alice, 1, true);
        shared.on_connection_closed(relayed);
        assert!(!shared.relayed.contains(&relayed));
        assert!(shared.connections.is_empty());
    }
}
