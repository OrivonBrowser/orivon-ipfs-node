use std::{
    convert::Infallible,
    io,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use futures::{
    channel::{mpsc, oneshot},
    StreamExt as _,
};
use libp2p_identity::PeerId;
use libp2p_swarm::{
    self as swarm,
    handler::{ConnectionEvent, DialUpgradeError, FullyNegotiatedInbound, FullyNegotiatedOutbound},
    ConnectionHandler, Stream, StreamProtocol,
};

use crate::{shared::Shared, upgrade::Upgrade, OpenStreamError};

pub struct Handler {
    remote: PeerId,
    shared: Arc<Mutex<Shared>>,

    receiver: mpsc::Receiver<NewStream>,
}

impl Handler {
    pub(crate) fn new(
        remote: PeerId,
        shared: Arc<Mutex<Shared>>,
        receiver: mpsc::Receiver<NewStream>,
    ) -> Self {
        Self {
            shared,
            receiver,
            remote,
        }
    }
}

impl ConnectionHandler for Handler {
    type FromBehaviour = Infallible;
    type ToBehaviour = Infallible;
    type InboundProtocol = Upgrade;
    type OutboundProtocol = Upgrade;
    type InboundOpenInfo = ();
    /// Who waits for the stream. Each request carries its own, so any number are negotiated side
    /// by side and answered in the order the remote answers them.
    type OutboundOpenInfo = NewStream;

    fn listen_protocol(&self) -> swarm::SubstreamProtocol<Self::InboundProtocol> {
        swarm::SubstreamProtocol::new(
            Upgrade {
                supported_protocols: Shared::lock(&self.shared).supported_inbound_protocols(),
            },
            (),
        )
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<swarm::ConnectionHandlerEvent<Self::OutboundProtocol, NewStream, Self::ToBehaviour>>
    {
        // `None` when every sender is gone: no more work to do.
        while let Poll::Ready(Some(new_stream)) = self.receiver.poll_next_unpin(cx) {
            // Nobody waits for it any more: opening it would only be a stream to reset.
            if new_stream.sender.is_canceled() {
                continue;
            }
            return Poll::Ready(swarm::ConnectionHandlerEvent::OutboundSubstreamRequest {
                protocol: swarm::SubstreamProtocol::new(
                    Upgrade {
                        supported_protocols: vec![new_stream.protocol.clone()],
                    },
                    new_stream,
                ),
            });
        }

        Poll::Pending
    }

    fn on_behaviour_event(&mut self, event: Self::FromBehaviour) {
        libp2p_core::util::unreachable(event)
    }

    fn on_connection_event(
        &mut self,
        event: ConnectionEvent<Self::InboundProtocol, Self::OutboundProtocol, (), NewStream>,
    ) {
        match event {
            ConnectionEvent::FullyNegotiatedInbound(FullyNegotiatedInbound {
                protocol: (stream, protocol),
                info: (),
            }) => {
                Shared::lock(&self.shared).on_inbound_stream(self.remote, stream, protocol);
            }
            ConnectionEvent::FullyNegotiatedOutbound(FullyNegotiatedOutbound {
                protocol: (stream, actual_protocol),
                info: NewStream { protocol, sender },
            }) => {
                debug_assert_eq!(protocol, actual_protocol);

                let _ = sender.send(Ok(stream));
            }
            ConnectionEvent::DialUpgradeError(DialUpgradeError {
                error,
                info: NewStream { protocol, sender },
            }) => {
                let error = match error {
                    swarm::StreamUpgradeError::Timeout => {
                        OpenStreamError::Io(io::Error::from(io::ErrorKind::TimedOut))
                    }
                    swarm::StreamUpgradeError::Apply(v) => libp2p_core::util::unreachable(v),
                    swarm::StreamUpgradeError::NegotiationFailed => {
                        OpenStreamError::UnsupportedProtocol(protocol)
                    }
                    swarm::StreamUpgradeError::Io(io) => OpenStreamError::Io(io),
                };

                let _ = sender.send(Err(error));
            }
            _ => {}
        }
    }
}

/// Message from a [`Control`](crate::Control) to
/// a [`ConnectionHandler`] to negotiate a new outbound stream.
#[derive(Debug)]
pub struct NewStream {
    pub(crate) protocol: StreamProtocol,
    pub(crate) sender: oneshot::Sender<Result<Stream, OpenStreamError>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn handler() -> (mpsc::Sender<NewStream>, Handler) {
        let shared = Arc::new(Mutex::new(Shared::new(mpsc::channel(0).0)));
        let (sender, receiver) = mpsc::channel(8);
        (sender, Handler::new(PeerId::random(), shared, receiver))
    }

    fn asked() -> (
        NewStream,
        oneshot::Receiver<Result<Stream, OpenStreamError>>,
    ) {
        let (sender, waiting) = oneshot::channel();
        let protocol = StreamProtocol::new("/test");
        (NewStream { protocol, sender }, waiting)
    }

    fn requests(handler: &mut Handler) -> usize {
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        let mut requests = 0;
        while let Poll::Ready(event) = handler.poll(&mut cx) {
            assert!(matches!(
                event,
                swarm::ConnectionHandlerEvent::OutboundSubstreamRequest { .. }
            ));
            requests += 1;
        }
        requests
    }

    #[test]
    fn a_stream_does_not_wait_for_the_one_asked_for_before_it() {
        let (mut sender, mut handler) = handler();
        let waiting = [asked(), asked(), asked()].map(|(new_stream, waiting)| {
            sender.try_send(new_stream).unwrap();
            waiting
        });
        assert_eq!(requests(&mut handler), 3, "none has been negotiated yet");
        drop(waiting);
    }

    #[test]
    fn a_stream_nobody_waits_for_is_not_opened() {
        let (mut sender, mut handler) = handler();
        let (given_up, waiting) = asked();
        drop(waiting);
        sender.try_send(given_up).unwrap();
        let (new_stream, _waiting) = asked();
        sender.try_send(new_stream).unwrap();
        assert_eq!(requests(&mut handler), 1);
    }
}
