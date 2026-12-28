# libp2p-tcp 0.44.1 as Orivon uses it

This is the crates.io release `libp2p-tcp` 0.44.1 with one addition, in `src/lib.rs`.

**`Config::dial_from_port(port)`.** The release binds a dial to a local port only when one of the
transport's own listeners holds a port to reuse. A node with no listener, one that is reached
through a circuit relay, has none, so every dial leaves from a port the system picks and the
address a remote peer sees for the node is different for each connection. A hole punch needs one
address to name.

With the option set, a dial that may reuse a port (`PortUse::Reuse`, the default of a dial a
behaviour starts) and finds no listener port to reuse binds the wildcard address of its family to
`port` before it connects. The port is not listened on. When it cannot be used (another socket
holds it exclusively, or a connection to the same remote address already leaves from it) the dial
goes out from a new port, as a dial that asks for one does. A dial that asks for a new port
(`PortUse::New`) and a transport without the option behave as the release does.

The directory and the `libp2p-tcp` line of `[patch.crates-io]` go when a release has the option.
