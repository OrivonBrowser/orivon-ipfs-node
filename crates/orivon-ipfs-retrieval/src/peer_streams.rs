//! The streams that Bitswap peers open to answer on.
//!
//! A peer answers on streams of its own: one for each message, or one for all
//! its answers, as the protocol leaves it free to. So a stream is read until it
//! ends, however long it is quiet between two messages. What that can cost:
//!
//! - at most `MAX_PEER_STREAMS` are read at once. One more takes the place of
//!   the quietest stream of the peer that holds the most;
//! - each holds one message at a time, of at most `MAX_BITSWAP_MESSAGE`, in
//!   memory that grows with the bytes that came, not with the length announced;
//! - a message that has begun has a time limit;
//! - an open stream does not hold its connection open, and ends with it.

use super::*;

/// Every peer at once, each with the eight messages a Kubo server sends side by
/// side.
const MAX_PEER_STREAMS: usize = BITSWAP_MAX_ESTABLISHED_CONNECTIONS as usize * 8;

pub(crate) struct PeerStream<S = Libp2pStream> {
    id: u64,
    pub(crate) peer: PeerId,
    stream: S,
    /// Resolves when the stream lost its place.
    dropped: oneshot::Receiver<()>,
}

pub(crate) struct PeerStreamRead<S = Libp2pStream> {
    pub(crate) stream: PeerStream<S>,
    /// `None` when the stream ended between two messages.
    pub(crate) message: io::Result<Option<BitswapResponse>>,
}

struct Place {
    peer: PeerId,
    /// The turn its last message came at, or the stream itself.
    heard: u64,
    _keep: oneshot::Sender<()>,
}

/// Every stream being read.
pub(crate) struct PeerStreams<S = Libp2pStream> {
    reads: FuturesUnordered<BoxFuture<'static, PeerStreamRead<S>>>,
    places: HashMap<u64, Place>,
    /// Counts the streams and messages that came.
    turn: u64,
    message_timeout: Duration,
}

impl<S> PeerStreams<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    pub(crate) fn new(message_timeout: Duration) -> Self {
        Self {
            reads: FuturesUnordered::new(),
            places: HashMap::new(),
            turn: 0,
            message_timeout,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.reads.is_empty()
    }

    pub(crate) fn add(&mut self, peer: PeerId, stream: S) {
        if self.places.len() >= MAX_PEER_STREAMS {
            self.drop_quietest();
        }
        self.turn += 1;
        let id = self.turn;
        let (keep, dropped) = oneshot::channel();
        self.places.insert(
            id,
            Place {
                peer,
                heard: id,
                _keep: keep,
            },
        );
        self.read(
            PeerStream {
                id,
                peer,
                stream,
                dropped,
            },
            Vec::new(),
        );
    }

    /// What came next on any of the streams. A stream that brought a message is
    /// read again once it is handed to `read_on`; every other one is over.
    pub(crate) async fn next(&mut self) -> Option<PeerStreamRead<S>> {
        let read = self.reads.next().await?;
        if !matches!(read.message, Ok(Some(_))) {
            self.places.remove(&read.stream.id);
        }
        Some(read)
    }

    /// Reads the next message, after telling the peer that `received` need not
    /// be sent any more.
    pub(crate) fn read_on(&mut self, stream: PeerStream<S>, received: Vec<Cid>) {
        self.turn += 1;
        // No place: it was given to another stream while the message was handled.
        if let Some(place) = self.places.get_mut(&stream.id) {
            place.heard = self.turn;
            self.read(stream, received);
        }
    }

    fn read(&mut self, mut stream: PeerStream<S>, received: Vec<Cid>) {
        let limit = self.message_timeout;
        self.reads.push(Box::pin(async move {
            if !received.is_empty() {
                let cancels = write_bitswap_cancels(&mut stream.stream, &received);
                let _ = timeout(limit, cancels).await;
            }
            let message = tokio::select! {
                biased;
                message = read_message(&mut stream.stream, limit) => message,
                _ = &mut stream.dropped => Ok(None),
            };
            PeerStreamRead { stream, message }
        }));
    }

    fn drop_quietest(&mut self) {
        let mut held = HashMap::<PeerId, usize>::new();
        for place in self.places.values() {
            *held.entry(place.peer).or_default() += 1;
        }
        let quietest = self
            .places
            .iter()
            .max_by_key(|(_, place)| (held[&place.peer], std::cmp::Reverse(place.heard)))
            .map(|(id, place)| (*id, place.peer));
        if let Some((id, peer)) = quietest {
            self.places.remove(&id);
            tracing::info!(
                phase = "bitswap_incoming_stream_read",
                peer = %peer,
                ok = false,
                dropped = true,
                pending_reads = self.reads.len()
            );
        }
    }
}

/// The next message, or `None` when the stream ended before one began. Only a
/// message that has begun is timed: a quiet stream is one the peer keeps for
/// its next answer.
async fn read_message<S>(stream: &mut S, limit: Duration) -> io::Result<Option<BitswapResponse>>
where
    S: AsyncRead + Unpin,
{
    let mut first = [0u8; 1];
    if stream.read(&mut first).await? == 0 {
        return Ok(None);
    }
    let mut message = AsyncReadExt::chain(&first[..], stream);
    timeout(limit, read_bitswap_response_once(&mut message))
        .await
        .unwrap_or_else(|_| {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "incoming bitswap message timed out",
            ))
        })
        .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::channel::mpsc::{unbounded, UnboundedReceiver, UnboundedSender};
    use futures::stream::{IntoAsyncRead, TryStreamExt};
    use std::task::{Context, Poll};

    const LIMIT: Duration = Duration::from_millis(50);

    /// A stream whose bytes the test sends, and which takes any it is given.
    struct TestStream(IntoAsyncRead<UnboundedReceiver<io::Result<Vec<u8>>>>);

    fn stream() -> (UnboundedSender<io::Result<Vec<u8>>>, TestStream) {
        let (peer, bytes) = unbounded();
        (peer, TestStream(bytes.into_async_read()))
    }

    impl AsyncRead for TestStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.0).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for TestStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    /// A message with one block, framed as on the wire.
    fn message() -> Vec<u8> {
        let body = BitswapMessage {
            blocks: vec![b"a block".to_vec()],
            ..BitswapMessage::default()
        }
        .encode_to_vec();
        let mut framed = vec![u8::try_from(body.len()).unwrap()];
        framed.extend(body);
        framed
    }

    #[tokio::test]
    async fn a_stream_is_read_however_long_it_is_quiet() {
        let mut streams = PeerStreams::new(LIMIT);
        let (peer, stream) = stream();
        streams.add(PeerId::random(), stream);
        for _ in 0..6 {
            let quiet = timeout(LIMIT * 3, streams.next()).await;
            assert!(quiet.is_err());
            peer.unbounded_send(Ok(message())).unwrap();
            let read = streams.next().await.unwrap();
            let blocks = read.message.unwrap().unwrap().blocks;
            assert_eq!(blocks[0].data, b"a block");
            streams.read_on(read.stream, Vec::new());
        }

        drop(peer);
        assert!(matches!(streams.next().await.unwrap().message, Ok(None)));
        assert!(streams.is_empty() && streams.places.is_empty());
    }

    #[tokio::test]
    async fn a_message_that_does_not_finish_is_given_up() {
        let mut streams = PeerStreams::new(LIMIT);
        let (peer, stream) = stream();
        streams.add(PeerId::random(), stream);
        let mut half = message();
        half.truncate(5);
        peer.unbounded_send(Ok(half)).unwrap();
        let started = Instant::now();

        let read = streams.next().await.unwrap();

        assert!(started.elapsed() >= LIMIT);
        assert_eq!(read.message.err().unwrap().kind(), io::ErrorKind::TimedOut);
        assert!(streams.is_empty() && streams.places.is_empty());
    }

    #[tokio::test]
    async fn one_stream_too_many_costs_the_peer_that_holds_the_most_its_quietest() {
        let (greedy, other) = (PeerId::random(), PeerId::random());
        let mut streams = PeerStreams::new(LIMIT);
        let mut peers = Vec::new();
        let mut add = |streams: &mut PeerStreams<TestStream>, peer| {
            let (writer, stream) = stream();
            peers.push(writer);
            streams.add(peer, stream);
        };
        // The quietest of all is the other peer's.
        add(&mut streams, other);
        for _ in 1..MAX_PEER_STREAMS {
            add(&mut streams, greedy);
        }
        peers[1].unbounded_send(Ok(message())).unwrap();
        let read = streams.next().await.unwrap();
        let heard = read.stream.id;
        streams.read_on(read.stream, Vec::new());

        let (_writer, stream) = stream();
        streams.add(other, stream);

        assert_eq!(streams.places.len(), MAX_PEER_STREAMS);
        assert!(streams.places.contains_key(&heard));
        let ended = streams.next().await.unwrap();
        assert!(matches!(ended.message, Ok(None)));
        assert_eq!(ended.stream.peer, greedy);
        assert_eq!(ended.stream.id, heard + 1);
        assert_eq!(streams.reads.len(), MAX_PEER_STREAMS);
    }
}
