# libp2p-stream 0.4.0-alpha as Orivon uses it

This is the crates.io release `libp2p-stream` 0.4.0-alpha with two changes, in `src/shared.rs` and
`src/behaviour.rs`. A Bitswap peer sends its answer on a stream it opens, so each of the two losses
below is an answer that never arrives.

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

The directory and the `libp2p-stream` line of `[patch.crates-io]` go when a release has both.
