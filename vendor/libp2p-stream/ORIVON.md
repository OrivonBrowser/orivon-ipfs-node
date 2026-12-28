# libp2p-stream 0.4.0-alpha as Orivon uses it

This is the crates.io release `libp2p-stream` 0.4.0-alpha with four changes, in `src/shared.rs`,
`src/behaviour.rs` and `src/handler.rs`. A Bitswap peer sends its answer on a stream it opens, so each of
the first two losses below is an answer that never arrives.

**Inbound streams wait to be taken.** The release hands inbound streams over through a channel that
holds one and drops every further one, saying so in a `debug` line only. A program with one thread
finds several at once whenever it was busy while they arrived. The channel holds 128
(`INBOUND_STREAMS_WAITING`) for each protocol; past that a stream is still dropped. A stream that
waits holds at most the bytes its flow-control window lets the peer send unread.

**An outbound stream finds a connection that has just opened.** A connection's handler starts to run
before the swarm reports the connection to the behaviour, so a peer's first stream can be accepted in
between. The release does not know the connection yet: `Control::open_stream` asks for a dial, the
swarm refuses it because the peer is connected, the behaviour does not pass that refusal on, and the
call never returns. The connection is now known from the moment its handler is made, and forgotten
when it closes or when another behaviour refuses it.

**A direct connection before a relayed one.** `Control::open_stream` picks one of the peer's
connections at random. Right after a hole punch the peer has two, the circuit through the relay
and the direct connection, and the circuit is the one that closes next: a stream opened on it
fails or loses what was written, and a protocol that does not ask again (Bitswap, whose peer waits
tens of seconds before it does) stalls. The behaviour records which connections run through a
circuit relay (their address has a `p2p-circuit` part), and `open_stream` chooses at random among the
peer's connections that do not, falling back to a relayed one only when the peer has no other.

**Streams of one connection open side by side.** The release asks for a connection's next outbound
stream only once the remote has agreed on the protocol of the one before, a round trip each, and it
opens those nobody waits for any more in their turn too. Bitswap asks for each block on a stream of its
own, so 24 blocks wanted at once from one peer stood in line behind each other's round trips, however
fast the line. Each request now carries who waits for it, any number are negotiated at once, and one that
was given up before its turn is not opened.

The directory and the `libp2p-stream` line of `[patch.crates-io]` go when a release has all four.
