# libp2p-dcutr 0.14.1 as Orivon uses it

This is the crates.io release `libp2p-dcutr` 0.14.1 with three additions, all in `src/behaviour.rs`.

**Naming the address candidates.** The release takes its candidates, the addresses it tells the
remote peer to dial in a hole punch, only from the addresses other peers report for the node
(`NewExternalAddrCandidate`, which identify raises for each connection). A node that works out
the address for itself has no way to put it there, and the addresses peers report may be ports it
does not dial from.

- `Behaviour::add_candidate(addr)` adds an address to the candidates, as a reported address would
  be added. A relayed address is ignored.
- `Behaviour::with_named_candidates(peer)` is `Behaviour::new` with the reported addresses
  ignored: the candidates are the ones added with `add_candidate`, and none when none was added,
  in which case a hole punch fails at once with `NoAddresses` on the remote side.
- `Behaviour::clear_candidates()` removes every candidate.

Connections already established keep the candidates they were made with; a relayed connection
takes its candidates when it is established.

The directory and the `libp2p-dcutr` line of `[patch.crates-io]` go when a release has them.
