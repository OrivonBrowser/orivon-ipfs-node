# Orivon IPFS node

The IPFS node (`orivon-ipfs-gateway`) built as a WebAssembly component for
`wasm32-wasip2`, with a serve mode for apps that share content. Licensed under MIT OR Apache-2.0
(`LICENSE-MIT`, `LICENSE-APACHE`).

The node reads: libp2p over TCP and DNS, a Kademlia client, a Bitswap client, block verification, a
SQLite block cache with LRU eviction, IPNS record verification, DNSLink over DNS-over-HTTPS. It
adds a file to the cache and pins a DAG against eviction, on the caller's request and for that
caller's partition only. By default it provides nothing, announces nothing, pins nothing a caller
did not ask it to pin, and listens for nothing but its own HTTP address; serve mode (below) can hold
blocks, and with `--p2p-port` accept connections and announce them. It runs
single-threaded: the runtime is `current_thread`, and the pieces WASI has no equivalent for (QUIC,
WebSocket transport, TLS security upgrade, `reqwest`, interface enumeration) are replaced or removed.

## Build

```sh
export RUSTUP_HOME=...      # rustup install, stable toolchain with the wasm32-wasip2 target
export CARGO_HOME=...
export WASI_SDK_PATH=...    # wasi-sdk 34 or later (SQLite is C)
export ORIVON_JCO_DIR=...   # npm prefix with @bytecodealliance/jco-transpile@0.15.0
orivon/build.sh             # dist/ipfs-node.wasm, dist/ipfs-node.p2/, dist/LICENSE-MIT, dist/LICENSE-APACHE
```

`CARGO_TARGET_DIR`, `OUT_DIR` and `CARGO_JOBS` (default 2) are optional. Built with rustc 1.99.1,
wasi-sdk 34, jco-transpile 0.15.0. jco is not a dependency of this repository:
`orivon/transpile.mjs` drives the library installed under `ORIVON_JCO_DIR`, with the async import list
the Orivon WASI host expects. The first build downloads crates; later builds are incremental (a
incremental release build takes about a minute on two cores).

Run it outside Orivon:

```sh
wasmtime run -S inherit-network=y -S allow-ip-name-lookup=y -S tcp=y -S udp=y \
  --dir <data-dir>::/data dist/ipfs-node.wasm \
  --online --routing-mode auto --db /data/blocks.db --addr 127.0.0.1:<port> --trace-filter warn
```

`--routing-mode` is `auto` (the delegated lookup service and the light DHT at the same time),
`delegated` (service only), `light-dht` (network only) or `offline` (no lookups; the cache only).
`--delegated-router <url,url>` replaces the default service (`https://delegated-ipfs.dev/routing/v1`);
several routers are asked at once and their answers merged.
`--keep` adds the routes that write into the node's store (add, pin, list and import, see Add and pin);
without it the node reads and serves, nothing else.

### What the node does at start

It opens the block store, binds its address (`gateway listening on http://...` on stderr), and listens.
Online with `--routing-mode auto` or `delegated`, it also contacts each lookup service, one for each
distinct host of `--delegated-router`, at every start, whether or not anything is ever looked up: it
resolves the host's name, opens TCP, completes the TLS handshake (which names the host) and the HTTP
handshake, so the first provider lookup or IPNS lookup finds a connection open and pays none of them.
Whoever sees the node's network (the resolver, the services, a proxy) therefore sees that a node started
and which hosts it is set to ask, before any lookup. The node sends no request: no CID and no name leaves
it. One task for each service does this beside the listener, for at most 10 seconds, the name lookup
included. Each task logs one `routing_preconnect` line: at `info` for a connection
that opened (`host`, `ms`, `ok`), at `warn` for one that did not (the same fields and the `error`, what
the failed step says of the host: the resolver's answer, the connect or TLS error, which can name
the certificate the service presented; a bad address is not repeated), so a bug report shows a service that
could not be reached at start. A lookup that arrives while the handshake is under way waits for it and
takes its failure; one that arrives after the failure opens its own connection. A connection nobody uses
for 60 seconds is dropped, as every kept connection is, and nothing is sent to keep it. `light-dht`,
`offline` and a node started without `--online` contact none. The other targets' HTTP client opens and
keeps its own connections, so this is the build for WASI only.

### How the block store is held on WASI

SQLite built for WASI has no shared memory and no byte-range locks: its file layer (`unix-dotfile`)
locks with a directory `blocks.db.lock` beside the database, and a write-ahead log cannot be used
(the file stays in rollback-journal mode). The node is the only user of its store, so there it holds
`blocks.db` exclusively (`PRAGMA locking_mode = EXCLUSIVE`, `journal_mode = TRUNCATE`): the first
statement takes the lock directory and it stays until the node ends, and a statement makes no path call
of its own. A shared lock made and removed the lock directory and looked for a journal and a log on
every statement, about nine calls through a host's broker. Other targets keep SQLite's default (a
write-ahead log, shared), which lets a second process read the file.

The file is never in write-ahead-log mode on WASI, so a store this build wrote opens in an earlier
build of the node, and the reverse.

What follows for a host:

- A node that is killed instead of stopped always leaves `blocks.db.lock`, wherever it was in its work
  (before this, only a kill in the middle of a write did). What it had committed is in `blocks.db`; a
  write it had not committed (the open batch, see below) is rolled back at the next start from the
  journal it left. The host removes the lock directory before it starts the next node, and only then,
  because only the host knows that no node of the store runs. `keys.db` is held as before, lock by lock,
  with its own `keys.db.lock` that a kill leaves only in the middle of a write, and a host removes it
  the same way.
- A second node started on a store a node holds is refused: it exits after a second with "the block
  store ... is in use", and the first node is unharmed. A host never deletes the lock directory of a
  running node.
- The store's files are `blocks.db`, `blocks.db-journal` (empty between commits) and `blocks.db.lock`.
- `--trace-filter orivon_ipfs_store=debug` says the journal mode and the locking each open found, and
  logs each batch it commits.

The schema is made in one transaction. A new store is created in one commit: the version check, the
drops of an older version's tables, every table and index and the version row. A store that is at the
current version and complete opens without a commit, and its file is not written. A file that lacks a
table or an index (an earlier build's file, or one whose creation was cut short) gets what it lacks in
that same one commit, with its rows kept when its version is the current one; a file of another version
or with no version row loses its cache tables and is made again, in one commit. The journal and locking
modes are set before the transaction, since SQLite cannot change them inside one. The version is an
earlier build's and what this build adds to the schema is indexes, so a store either made opens in the
other. The tables an earlier build kept its marks on providers in are dropped: who is set aside is kept in
memory.

### How the store commits fetched blocks (on WASI)

A commit of the exclusively held store syncs the disk, and the node has one thread, so a write committed
on its own stops every request for the length of the sync: a few milliseconds on a calm disk, and now and
then half a second on a busy one. The writes that come with a fetch, and that a fetch can make again,
therefore join one open transaction, a batch, and a read sees what the batch holds:

- the fetched block, the touch that reading a block makes, and the eviction that makes room;
- the cache rows: a provider lookup's result (`put_provider_records`), a name's resolution
  (`put_name_record`, with the pruning it does), the delete of such a row that has expired when a read
  finds it, and the sweep of expired rows below.

The batch commits when the host sees nothing in flight (below), when it holds 16 MiB of block bytes
(`BATCH_MAX_BYTES`, the ceiling), when it is 5 s old and a write joins it (`BATCH_MAX_AGE`), when any
other write is about to run (a pin or unpin, a provided root, a key, `clear`: what those write is on
disk when they return), when the store's `flush()` is called, and when the last handle to the store
ends. A large file's stream therefore syncs once per ceiling, never inside a batch: a batch under the
ceiling is written to `blocks.db` by its commit alone, because the store lets SQLite keep that many
dirty pages in memory (`PRAGMA cache_spill`, `BATCH_DIRTY_KIB`: twice the ceiling and a block, 36 MiB at
most, and about the batch's bytes in practice) where its default would write pages out and sync the
journal every 2 MiB. A transaction outside the batch that grows past that limit still spills, so its
memory stays bounded.

A kill loses the open batch, at most the last 16 MiB or 5 s of fetched blocks and cache rows, which are
fetched or made again when asked for. It never loses a pin, a publish record or content a person gave
the node: `POST /orivon/add`, `POST /orivon/import` and `--import-car` end with `flush()` before they
answer. A commit that fails (a full disk, an I/O error) rolls the batch back, cache rows included, logs
one warning with the number of blocks it dropped, empties the block cache the node keeps in memory so
that nothing is served that the database lacks, and returns the error to the write that triggered it.
A batch that SQLite ended by itself (a statement that only reads failed inside it, and SQLite rolled the
transaction back) is dropped in the same way, found at the next write or commit before anything is added:
one warning, the block cache emptied, and no error to that write, which goes on as if no batch had been
open.

The gateway counts the requests in flight over its whole router: a request counts from its arrival
until its response body has ended or been dropped (a block's answer is one write, a streamed file's is
not, and a client that goes away counts its request out). One task
commits a batch that nothing else commits: it waits until a batch opens, then commits it when no
request has been in flight for 250 ms (`BATCH_QUIET`; a request that arrives in that wait starts it
again), or 5 s after the batch opened when requests never stop, so a small site's load makes no sync
while its requests are in flight. Just before a commit that waited for quiet, if the last sweep was more
than 10 minutes ago, it has the store delete at most 256 expired rows from each cache table
(`sweep_expired`: `provider_cache`, `name_cache`, found by an
index of `expires_at` that opening the store makes, so an earlier build's file gains it and keeps its
schema version), inside the batch: the sweep costs no sync of its own. A row is also deleted when a read
finds it expired; the sweep is for the rows nobody reads again. An idle node has no timer running. A
store held shared (the other targets, where a second process may read the file) writes each block and
each cache row on its own.

### The size the store keeps, and eviction

A save does not read the block table to learn how full the store is. The store keeps the number of
bytes its blocks hold: it takes it from the database the first time it is asked, from an index of the
block sizes (`blocks_size`, made at open beside the index of access times, so a file an earlier build
wrote gains it and keeps its schema version), and every statement that adds or removes a block moves
it. A save of a block the store already holds changes nothing. It is taken from the database again
when a batch fails to commit and is rolled back, and, where another process may write the same file
(a store held shared), whenever SQLite reports that the file changed under the connection; a store
held exclusively, or in memory, has no other writer and checks nothing. A save, a read and the
eviction a save causes therefore cost the same in a store of a hundred blocks and of two hundred
thousand.

A save that leaves the store over its limit starts one pass: one cursor walks the blocks from the least
recently used (blocks of a pin, and blocks a reader holds, are skipped; blocks last used in the same
second go in the order they were written) and the pass deletes what it
yields, inside the batch, until the store holds a margin less than its limit. The margin is 1/32 of the
limit and no more than 16 MiB (`EVICTION_MARGIN_FRACTION`, `EVICTION_MARGIN_MAX_BYTES`), so the saves
that follow find room and a pass runs once per margin of new blocks, not once per block; a store at its
limit holds up to a margin less than it. `trim_blocks_to(n)` goes down to `n` and no further.

### Name resolution on WASI (what a host must allow)

Two things answer a name, and no name server is asked directly:

- the host's `ip-name-lookup` for every IP address: `/dns`, `/dns4` and `/dns6` in a peer's address, and the servers the
  HTTP client talks to (DNS-over-HTTPS, delegated routing, an HTTP provider). It is asked without blocking, so one slow
  name does not hold the node's only thread (`crates/orivon-ipfs-namesys/src/host_lookup.rs`);
- `cloudflare-dns.com` over DNS-over-HTTPS for the TXT records behind `/dnsaddr`, as for DNSLink.

A host that runs this node allows `ip-name-lookup` and outgoing TCP connections. It needs no UDP grant and none for port
53. The three libp2p swarms (the light DHT, the Bitswap client and the serve swarm) share this in
`crates/orivon-ipfs-dns`; builds for other targets keep libp2p's own resolver. For one dial every name is asked, and up
to eight addresses are dialled, at the same time; it makes at most 32 lookups, nested `/dnsaddr` names included, and 16
dials, and takes at most 16 addresses from one name. A name in front of a WebSocket or QUIC address is not looked up:
this build cannot dial one. A name can stand for any address, a private one too: which addresses the node may reach is for
the host to decide at each connection, as Orivon does.

Each bootstrap peer known by a `/dnsaddr` name is listed (`DEFAULT_BOOTSTRAP_PEERS`) with the TCP addresses that name
published as well. A walk of the light DHT begins with `/ip4/104.131.131.82/tcp/4001` and the addresses of the fifth,
which need no lookup: one bootstrap peer is enough, and each lookup saved is one less beside those a page is waiting for.
Before it says that nobody has the content it goes further: to the ordinary names that the other four published, which
any DNS answers, so a network that drops `cloudflare-dns.com` keeps them, and then to the `/dnsaddr` names. Where the
bootstrap peers dialled so far were silent for the 5 s a dial has, it ends, and the next walk begins further: a name asked
for while the network is away for a moment can hold up the host's other lookups for seconds after it is back. The next
walk begins with what was needed to reach one, and a walk made because every provider known so far has failed begins with
the names as well: from more peers it meets others. What a name stood for earlier in the same run is dialled at once,
beside the new lookup. These names may take 10 s before the 5 s a dial has: a host that asks one resolver after another,
as Orivon does, can need 7. In a walk of the light DHT the wait of a dial for its socket (below) is not taken off either.

## Extra trusted roots

Every TLS client trusts the list compiled into the node, and the certificates of `extra-roots.pem` in the folder of the
`--db` file, when there is one: for a computer where an antivirus or a proxy inspects HTTPS, its root written there by
whoever starts the node. PEM blocks, read once at start, at most 4 MiB and 2000 of them; an entry that is not a
certificate is skipped and counted. Verification is otherwise unchanged. A refused certificate is its own error, and
an HTTP server refused for one is passed over for 5 seconds, never longer as a server that is down is.

## Requests it answers

- `GET`/`HEAD /health`: `ok`, with `x-orivon-node-extra-roots` and `-skipped` (see Extra trusted roots) and
  `x-orivon-node-certificate-refusals`, the connections refused for their certificate since the start.
- `GET`/`HEAD /ipfs/<cid>?format=raw`, or `Accept: application/vnd.ipld.raw`: the block's bytes,
  verified against the CID, `content-type: application/vnd.ipld.raw`, no UnixFS decoding; a path below
  the CID answers 400. `If-None-Match` of `"<cid>.raw"` answers 304 without fetching.
- `GET`/`HEAD /ipns/<key>?format=ipns-record`, or `Accept: application/vnd.ipfs.ipns-record`: the
  signed record as published, checked (signature, name, validity) before it is returned,
  `content-type: application/vnd.ipfs.ipns-record`, never from a cache. A DNS name answers 400.
  The record route answers 404 only when a lookup finished against peers (or a delegated router) and found no
  record. A DHT lookup that timed out, reached no peer or none beyond the bootstrap peers, or had no bootstrap peers answers 504, and says nothing of
  whether a record exists. A node started with `--publish` lists `ipns-not-found-checked` in `/health` for this.
  The answer is never behind what the node knows: it is the highest valid record of what the walk found, the record
  the node keeps and puts again, and the highest record the node has read or put of the name, each until the record
  ends. 404 means none of the three has one; a walk that did not finish answers the record the node knows, if any.
  The header `x-orivon-ipns-record-source` says which it is: `network` (the walk found it, or as high a record as the
  node knows), `kept`, or `seen`. A build without the header answers what the walk found alone.
- Both: 404 when nothing is found, 504 on a timeout, 502 for other failures, 400 for a bad CID or name.
- `POST /orivon/add`, `POST /orivon/import`, `POST`/`DELETE /orivon/pin/<cid>`, `GET /orivon/pins`: only on a node
  started with `--keep`, where each answers 400 without a well-formed `x-orivon-partition`; without it they answer the
  router's 404, whatever the method. See Add and pin below.
- `POST`/`DELETE /orivon/provide/<cid>`, `GET /orivon/provided`, `GET /orivon/addresses`: only on a node started with `--publish`; see Publishing below. The pin routes answer 400 without a well-formed `x-orivon-partition`.
- `POST`/`GET /orivon/ipns/keys`, `DELETE /orivon/ipns/keys/<label>`, `POST /orivon/ipns/publish`, `GET /orivon/publishing`: on a node started with `--publish`, and on one started with `--key-secret` or `--keys-in-memory` that is online with a routing mode of `auto` or `light-dht`; see Keys and Routes below. They answer 400 without a well-formed `x-orivon-keys`.
- `GET /orivon/providers/<cid>`, `POST /orivon/ipns/put`, `GET /orivon/ipns/kept`, `DELETE /orivon/ipns/kept/<name>`: on a node started with `--publish` and on one that is online with a routing mode of `auto` or `light-dht`, with no header and with no listener; see Providers of a CID and Putting a record you signed below. A node started without `--publish` makes the swarm they put on when a put first needs it, and until then holds no connection.
- `GET`/`HEAD /health` carries `x-orivon-node-features`, the words of what the node answers, and no header when there is none. A node started with `--keep` names `add,pin,car` first, which a caller reads to learn the node can add, pin and import a CAR; a node started without it names none of the three. A node that is online with a routing mode of `auto` or `light-dht` adds `providers,ipns-put,ipns-not-found-checked,ipns-put-once,ipns-put-background` after the words it already names, and `ipns,sealed-keys,ipns-lifetime,ipns-publish-background` before them when it has a vault (`--key-secret` or `--keys-in-memory`); a node started with `--publish` has all of them and adds `provide` and `addresses`, and `punch` when it was started with `--punch-port`. An online node with another routing mode adds `ipns-not-found-checked` alone.
- `GET /ipfs/<cid>[/path]` and `/ipns/<name>[/path]` without those parameters answer 404: the rendered
  pages read and write one block store shared by every caller, and this node does not offer them.

The gateway works on 32 requests at once (`--max-concurrent-requests`): the block and record reads and
`POST /orivon/add` share those places, and the other routes take none. A request past them waits for a
place for 30 seconds (`--request-queue-timeout-ms`) and then answers 503 with
`x-orivon-ipfs-error-code: gateway_busy` and `Retry-After: 1`. A wait reaches a page as a slower read and
a refusal as a failed one, so the wait is as long as a browser waits for a block. A block's answer comes within 35 seconds of the request, the wait for a place included. A request whose
client closes its connection while it waits gives its turn up, and its block is never fetched. A block
read holds the block while it is fetched, 2 MiB at most, so the 32 places bound the blocks being fetched at
64 MiB at worst. They do not bound what the connections hold. Under WASI a vectored write sends one slice, so
the gateway has hyper write an answer's head and body from one buffer, and a connection keeps that buffer
for as long as it lives, as large as the largest piece of a body it wrote (a whole block for a block's
answer, up to 2 MiB; a buffer that grew in steps may hold up to twice that). A client that keeps 48
connections open, as the browser does, so holds up to 96 MiB in buffers besides the 64 MiB, about 160 MiB in
all. The node sets no limit on connections of its own.

## Serve mode (`--serve`, off by default)

Without `--serve` the node behaves as described above. With it, a page can give the node blocks and
have them fetched from peers the node dials. `--serve` needs `--api-key <64 hex characters>`; run it
as `--online --routing-mode offline --serve --api-key <key> --addr 127.0.0.1:<port>`, no `--db`.
The node only dials out: no DHT, no delegated lookups, no libp2p listener, unless `--p2p-port`
is given (section "Listening and announcing").

Every request to the three endpoints must carry `x-orivon-key: <key>` (constant-time compare); a
missing or wrong key answers 401. `/health` and the reads above stay open. They ignore partitions.

- `GET /id`: `200 {"peer":"<peer id>"}`.
- `POST /blocks`, body a CARv1 file (64 MiB at most, 413 above): every block is checked against its CID
  (sha2-256; raw and dag-pb only) and kept in memory, never evicted. The table is charged each block's
  length plus 128 bytes, 256 MiB at most, and holds 200,000 blocks at most (507 above either).
  `200 {"roots":["<cid>",...],"blocks":<n>}`; a bad CAR or a wrong hash answers 400 and keeps nothing.
  One upload runs at a time (429 while another does); hashing yields to the runtime every 256 KiB.
- `POST /dial`, body `{"addr":"<multiaddr>"}` of the form `/ip4|ip6|dns4|dns6/<host>/tcp/<port>/p2p/<peer id>`:
  `200 {"peer":"<peer id>"}` once connected, 400 for another address form or a loopback, private,
  link-local, unspecified, multicast or `localhost` host, 502 `could not connect` on failure (never the
  transport's error text), 504 after 30 s, 429 beyond 16 peers. The peer is then kept connected: a
  dropped connection is dialed again after a backoff that starts at 1 s and doubles up to 60 s. The
  backoff resets only after a connection has lasted 30 s, and a peer with no such connection for an
  hour is forgotten. A hidden flag, `--allow-local-dial`, lifts the address check for tests.

Bitswap (`/ipfs/bitswap/1.2.0`, `1.1.0`, `1.0.0`) answers from the kept blocks only, never from the
read cache: want-block gets the block, want-have gets HAVE, a block not kept gets DONT_HAVE when asked,
cancels are ignored. Replies go on a new outbound stream to the asking peer; block bytes are shared with
the table, one reply holds 8 MiB of blocks at most (peers send the rest of their wants again), and a
block named several times in one wantlist is sent once. At most 64 inbound streams are served at once, 8
per peer; messages over 1 MiB are refused. A want that arrives before its block is kept is not remembered.

Known limits: no per-peer rate limit on wantlists; the API key is a command-line argument, so other
local users can read it from the process list; a `dns4`/`dns6` name that resolves to a private address
is not caught (with `--p2p-port` it is: that mode dials public IP addresses only).

`orivon/serve-check.sh` runs the whole path against a scratch Kubo (`MODE=native NODE_BIN=...` or
`MODE=wasm WASMTIME=... WASM=dist/ipfs-node.wasm`): POST a CAR, POST /dial to Kubo, then Kubo fetches
with `block get`, `ls`, `cat` and `dag stat`, and the node redials after a disconnect. The code is
the `orivon-ipfs-serve` crate and `crates/orivon-ipfs-gateway/src/serve_api.rs`.

### Listening and announcing (`--p2p-port <port>`, needs `--serve`)

Without the flag nothing in this section applies and the node behaves exactly as described above.

`--p2p-port <port>` (1 to 65535) makes the serve swarm listen on `/ip4/0.0.0.0/tcp/<port>` and
`/ip6/::/tcp/<port>` and accept connections from any peer. Bitswap answers an inbound peer from the
kept blocks exactly as it answers a peer the node dialed. IPv4 must listen, or the node exits with the
reason (the port is taken, say); IPv6 is tried too and may fail, as it does inside Orivon, whose
network listen binds IPv4 only. TCP is the only transport: a peer that can reach this node only
over QUIC, WebSocket or WebRTC cannot. A peer that reaches it through a circuit relay can (see
`--relay` below).

With `--online` and `--routing-mode auto` or `light-dht` the swarm also runs:

- a Kademlia client on the Amino DHT (`/ipfs/kad/1.0.0`, client mode: it answers no DHT queries, so no
  peer adds it to a routing table), started from the same bootstrap peers as the light DHT lookups
  (`orivon_ipfs_routing::DEFAULT_BOOTSTRAP_PEERS`) and refreshed every hour (a refresh is about 1,100
  connections and 7 MiB received over five minutes). Every Kademlia swarm of the node, this one and the
  light DHT's, reads and writes a message of up to 4 MiB (`DHT_MAX_MESSAGE_BYTES`, what go-libp2p
  takes), not the library's 16 KiB: a peer with many addresses answers with a closer-peers list of
  more than 16 KiB, and a smaller limit dropped the answer of exactly the peers a walk needs. The limit
  is what a peer can make the node hold per open Kademlia stream, and a stream holds only the bytes the
  peer has sent;
- AutoNAT **v1** (`/libp2p/autonat/1.0.0`) as a client. v1 is what the network serves: of 169 DHT
  servers a Kubo 0.43 client held connections to, 163 (96 percent) served v1 and 89 (53 percent) v2,
  and the five `bootstrap.libp2p.io` peers serve neither, so a v2 client would find a server for half the
  peers it meets. The node never acts as a server for others (every request is refused).

A node started with another routing mode, or without `--online`, only listens: no DHT, no AutoNAT,
`reachability` stays `unknown`, and `/provide` does not exist.

**Where the node says it can be reached.** Other peers tell the node, through identify, the address
they see it at. When two different peers report the same public IP address, the node asks AutoNAT
whether `<that IP>/tcp/<port>` accepts connections: a public peer dials it and answers yes or no.
Only an address AutoNAT confirmed becomes one of the node's external addresses (it is what a
provider record carries and what identify advertises); nothing else is ever announced. The node
asks first after 10 seconds. From `unknown` the first answer decides: `public`, or `private` when the
dial-back failed. After that a different answer has to come three times in a row to change it, and
the node drops its confirmed addresses when it turns `private`. It asks once a minute until three
answers agree and every 5 minutes after, and a newly learned address makes it ask again, so a
computer that cannot be reached keeps asking about once a minute. It asks peers
the DHT connected it to that serve AutoNAT, kept in a list of up to 16.

**Holding a place on a relay (`--relay <address>/p2p/<relay id>`, repeatable, needs `--p2p-port`).**
A computer behind a router that refuses incoming connections can ask a circuit relay v2 to hold a
reservation for it; a peer then connects to the relay, and the relay passes the connection on. The
address has the form `/ip4|ip6|dns4|dns6/<host>/tcp/<port>/p2p/<relay id>` and must be public (the
same rule as `POST /dial`; `--allow-local-dial` lifts it). Up to 8 relays, one reservation each; a
second address for a relay already named is ignored. A malformed address stops the node from starting.

- The swarm dials each relay, asks for a reservation, and renews it before it runs out. Once the relay
  accepts, `<relay address>/p2p/<relay id>/p2p-circuit/p2p/<this node>` is one of the node's
  external addresses and what a provider record carries next to the confirmed direct ones.
- When the connection to a relay drops, or the relay refuses, the node asks again after 2 seconds,
  doubling up to 2 minutes while it keeps failing. A reservation that lasted 30 seconds starts the
  count again. A relay that cannot be reached leaves everything else working.
- A node that holds a reservation announces its provided CIDs whatever AutoNAT says, at the moment the
  reservation is accepted, whenever one is accepted again after a loss, and on the usual schedule. Without
  a reservation the rule is the one above: only `public` announces. `reachability` is still the AutoNAT
  answer, and the circuit addresses are listed in `relays`, not in `external` or `listen`.
- A connection through a relay is an ordinary connection to the node: Bitswap, identify and ping run
  over it as they do over TCP, and the same bounds apply. The node asks the relay for no particular
  limit and treats a connection the relay marks as limited like any other; Orivon's relay sends no
  limit. A relay that does enforce a duration or byte limit ends the connection when it is reached.
  `POST /dial` takes direct addresses only.
- The same relay support is on the fetching side: a provider whose only address is
  `<relay address>/p2p/<relay id>/p2p-circuit/p2p/<peer id>` is dialed through the relay, ranked after
  every direct address.

**Requests** (the same `x-orivon-key` rule as above; the paths do not exist on a node without a
listener, and `/provide` not on one without a DHT):

- `GET /health` adds `serve,listen,provide` to `x-orivon-node-features` (`serve,listen` on a node
  without a DHT), with `,relay` added at the end when `--relay` was accepted, after the names the
  header already carries (with `--keep`: `add,pin,car,serve,listen,provide`). A node without `--p2p-port` adds nothing.
- `POST /provide`, body `{"cid":"<cid>"}` or `{"cid":"<cid>","tree":false}`: 404 unless a block of that
  CID (same multihash) is kept; else `202 {"cid":"<cid>","children":<n>,"truncated":<bool>}`. The node
  announces it, when it is reachable, as a provider record keyed by
  the CID's multihash, as Kubo does (so a CIDv0 and a CIDv1 of one block are one entry), carrying the
  confirmed external addresses. It announces when the node first turns `public` or a relay accepts a
  reservation, whenever it turns `public` again or a relay accepts one again, when a new external
  address is confirmed, and every 12 hours after an announcement reached a peer. An announcement that
  reached no peer is tried again after a minute. It never announces while the node is not `public`
  and holds no relay reservation. Four announcements run at once. Providing the same CID
  twice is one entry.
  Unless `"tree"` is `false`, the kept blocks below the CID are announced with it: a UnixFS folder's
  subfolders (and the shards of a large one) and the first block of each file in them, level by
  level, `children` of them (a file's other blocks are not: the peer that finds the first fetches
  them over the connection that answered). A peer that opens another file of the share later, on a
  connection of its own, starts from that file's CID and asks the network who has it; with the root
  alone announced the answer is nobody, and a fetcher that only offers wants to peers it found as
  providers never asks this node. Announcing costs one DHT store per CID, four at a time, repeated
  every 12 hours, so the table bounds it. Blocks the node does not hold are skipped.
  **The order.** A place that frees among the four goes to the first of these that has something
  due. (1) A root that no announcement has reached yet, the earliest call first: a new root is
  announced as soon as a place frees, as fast as a share made alone, however many entries of other
  shares wait. (2) A folder, or the first block of a file, that no announcement has reached yet: the
  roots that listed them take turns, the root served longest ago first, and a root gives the entry
  that has been due longest. A small share made after a big one is announced in about twice the
  time its own entries need alone, not after the big one finishes. (3) A renewal: an entry an
  earlier announcement reached, now due again, the one due longest first. While something under (1)
  or (2) and a renewal both wait, one place in five goes to the renewal, so renewals neither wait
  for every first announcement nor hold them back; a new root waits at most for that one place. An
  announcement that reached no peer is tried again after a minute, still as a first announcement,
  behind the entries of its root that are already due. Giving a root again keeps its turn.
  **The table.** It holds 1024 CIDs and belongs to the whole node: every root shares it. A CID is in
  it because a call named it (a root, or a CID given with `"tree":false`) or because a root lists it.
  Named CIDs have the first claim: while fewer than 1024 are named, a new root always gets a place,
  and the 1025th named CID answers 429. When the table is full, the new root pushes out CIDs that
  are only listed and never a named one: from the root that lists the most (the newer of two level
  roots), that root's newest entries first, so its deepest levels go first. A pushed-out CID stops
  being announced, and the root it was listed under is cut short. A share that does not fit is
  announced breadth first as far as it does, and `truncated` says so: `children` is what the table
  lists under the root, and a call for the same root while the table has no room answers with that
  count and `truncated: true`. The members of a new root take only places that are free, so a
  share that arrives at a full table is announced as its root alone. A call for a root that is
  already named takes no one's place. When a `DELETE /provide/<cid>` frees places, they go back to
  the roots that were cut, the one listing the fewest members first (the older of two level roots),
  each in its breadth-first order. An entry that is not announced is fetched as reliably as any
  other once a peer has found the root, and is only found by its own CID less often.
- `DELETE /provide/<cid>`: stops announcing it and the entries it brought with it (`200
  {"cid":"<cid>"}`), 404 when it was not being provided. An entry another root, or a call of its own,
  also named stays. Records already published expire on their own (about 48 hours).
- `GET /status`: `{"peer":"<peer id>","listen":[<multiaddr>,...],"external":[<multiaddr>,...],
  "relays":[<multiaddr>,...],"reachability":"public"|"private"|"unknown",
  "providing":[{"cid":"<cid>","announced":<unix ms>|null}]}`. `providing` lists every CID the
  table holds, roots and listed entries alike (see "The table" above); one that was pushed out is not
  in it.
  `listen` is what the swarm reports (one address per network interface; the wildcard addresses when
  the build cannot list interfaces, as the WebAssembly build cannot). Addresses carry no `/p2p/` suffix.
  `external` is the confirmed addresses. `relays` is the circuit addresses a relay holds a reservation
  for, `<relay address>/p2p/<relay id>/p2p-circuit/p2p/<this node>` (the only addresses here that
  end in a `/p2p/` part), and `[]` without `--relay`. `reachability` is `unknown` until a probe has an
  answer or while no address is confirmed, and says nothing of relays. `announced` is the time of the
  last announcement that reached a peer, directly or through a relay reservation.

**Bounds**, on top of every bound above: at most 64 established inbound connections, 4 per peer
(either direction), 32 inbound connections still being set up, 128 established connections the node
opened (peers it keeps, the DHT, AutoNAT servers), 1024 provided CIDs for all roots together (named
CIDs first; a root's listed entries fill what they leave, see "The table"). A connection with no open
stream closes after 60 seconds, except those to the peers a page asked the node to keep. In this mode
the node also dials public IP addresses only (names are resolved first), whoever names the address, so
a DHT peer cannot send it to the local network; `--allow-local-dial` lifts that too.

An announcement walks the DHT through a hundred or so peers, most of which never answer, and holds a
connection to each that does for that idle minute; the provider record then goes to the twenty
nearest of them. The outbound limit is sized for that. A limit the walk reaches makes its later dials
fail, and the record lands on peers far from its key, where no lookup (the light DHT's or Kubo's)
looks. `--trace-filter orivon_kad_announce=debug` logs, for every announcement, how many peers the
walk found and how many it sent the record to, and `orivon_ipfs_serve=debug` logs each failed dial
with the reason, a refusing limit included.

**Known limits.** A computer behind a router that refuses incoming connections stays unreachable:
AutoNAT says `private`, nothing is announced unless `--relay` gives it a reservation, and the node
does not open the port itself (no UPnP or NAT-PMP, and a serve node does not punch holes; a node
started with `--publish --punch-port` does). It becomes `public` by itself when
the port is forwarded or the router starts accepting. Through a relay every byte of a fetch passes the
relay, so its bandwidth bounds the transfer. After reachability is lost the status can stay `public` for up to about 20
minutes, until enough probes fail. The announcement carries the node's addresses as of that moment;
an address that changes later is announced again once AutoNAT confirms the new one. The DHT
client is not a server, so the network learns the node only through the provider records.

`orivon/listen-check.sh` runs this against scratch Kubo nodes (`MODE=native NODE_BIN=...` or
`MODE=wasm WASMTIME=... WASM=dist/ipfs-node.wasm`). Part 1: a Kubo that has only the node's address
reads a file from it. Part 2, in private network namespaces (Linux, no root): two Kubo nodes with
public-looking addresses are the DHT and the AutoNAT servers, the node runs behind a virtual cable
bootstrapped from them (the hidden flag `--test-bootstrap <addr/p2p/id,...>` replaces the public
bootstrap peers; nothing else differs from use), Kubo's AutoNAT dials it back and `GET /status`
turns `public`, `POST /provide` is announced, and after every connection to the node was cut the
other Kubo finds it with `ipfs routing findprovs` and fetches the file. Part 3: the same with the
node's port closed by a firewall rule: AutoNAT says `private`, nothing is announced and no provider
is found. The script skips parts 2 and 3, and says so, where namespaces are not available. The
AutoNAT decisions are also tested in `crates/orivon-ipfs-serve/tests/provide.rs` against an
in-process AutoNAT server.

`orivon/later-connection-check.sh` checks the visitor who opens one file of a share, leaves, and
asks for another after 0, 20, 60 and 120 seconds, over Orivon's circuit relay and directly. The
fetcher is a scratch Kubo (with and without its Bitswap broadcast control, with and without the
DHT) or a second copy of the node (`FETCHER=node`, with a small routing service that names the node
as provider of what it reports as provided). Every step must find its file; a fetcher that looks files up in the public DHT now and then misses an
announced CID (about one in ten from a fresh Kubo), so a failed step there is run again before it is read
as a fault, and `TREE=false` shows what announcing the root alone costs. The Bitswap side is
also tested in process, over a relay and directly, in
`crates/orivon-ipfs-serve/tests/later_connection.rs`.

## Partitions

A caller that keeps a cache per site names the site in a request header, `x-orivon-partition`: an
opaque key of 1 to 128 characters of `[A-Za-z0-9_-]`; anything else, or two of the header, answers 400.

- With the header, blocks are read from and kept in that partition only. The block table and the
  in-memory hot cache are keyed by (partition, CID): a block kept for one partition is invisible to
  another, which fetches it from the network and keeps its own copy. A fetch in flight is shared only
  within its partition. The size cap is global (least recently used rows go first across all partitions).
- Without the header the block is fetched and served, and nothing is read from or kept in the store.
  Such requests never share an in-flight fetch either.
- Shared across partitions, on purpose and short-lived: the provider cache (5 minutes, 30 seconds
  for "none found"), the provider walks under way and what they found, the set-aside servers and peers (in memory only), the warm peers, and the connections. A caller that wants
  those unobservable has to account for them.
- Not shared: a site session (see Providers and routing). The HTTP providers that served a partition's
  blocks are asked first for its next blocks. No session crosses partitions, so a provider is asked
  first only for blocks of a partition it served a block of; another partition's own lookup may still
  name it, and then it is asked for that partition's block there.
- `blocks.db` carries a schema version in its `metadata` table. A database with another version is
  dropped and recreated; it is only a cache.
- `--import-car` imports into the unpartitioned shared rows, which no request with or without the header
  reads. It is a debugging aid for the library API, not for this binary.

## Add and pin

The five routes are on a node started with `--keep` and nowhere else: without it a request to any of them
answers the router's 404, whatever the method, and `/health` names none of `add,pin,car`.

All five routes need `x-orivon-partition` (the format above) and work on that partition's blocks only.
Nothing they do is announced, and no route reads a block from another partition.

- `POST /orivon/add`: the body (at most 64 MiB, else 413) becomes a UnixFS file as `ipfs add
  --cid-version=1 --chunker=size-262144` makes it, to the byte: raw leaves of 256 KiB under a balanced tree of dag-pb nodes with
  up to 174 links, SHA-256. A file of one chunk is its raw leaf. Answers `{"cid": "<root>"}`. The blocks go
  into the caller's partition as ordinary cache until a pin takes them. 507 when the file and the pins
  of all partitions would pass half of the store: the answer never names a root whose blocks are gone.
- `POST /orivon/pin/<cid>`: fetches every block under the CID, eight at a time, each checked against its
  CID, then pins them. Raw and dag-pb blocks only; a block of another codec answers 400, and so does a
  CID, or a link in the DAG, whose hash this node cannot check (anything but sha2-256 and the identity hash:
  blake2b-256, blake3, sha2-512): it is refused at once, before anything is asked, because the bytes of such
  a block cannot be told from forged ones. A read of such a block (`GET /ipfs/<cid>`) answers 400 the same
  way, and a peer that holds one is never marked for what it sends. Answers
  `{"cid", "blocks", "bytes"}` (distinct blocks and their total size). Pinning a CID again replaces its
  pin. A block already in the partition (from an add or an earlier read) is not fetched again.
  - 507 when the partition's pinned blocks, each counted once however many pins hold it, would pass
    `--pin-cap-bytes` (default 128 MiB per partition), or when the pinned blocks of all partitions
    would pass half of the store (`--store-cap-bytes`, default 256 MiB). Nothing is pinned. The half
    left over is what lets blocks being fetched or added stay in the store until they are pinned.
  - 429 while another pin runs: pins go one at a time and take no slot of the request limit, so reads
    keep being answered.
  - A block that does not arrive (no peer has it yet, a peer answered too slowly, a fetch timed out, a peer
    sent bytes that do not hash to the CID or a block over the size limit) does not end the pin: it is asked
    for again, with a wait that doubles from a quarter of a second to five seconds, while the other blocks
    keep being fetched: one work queue, eight asks in flight, each block's children queued as it lands, so
    a stuck block holds back only its own subtree. A failure of this node that asking again cannot mend (its
    store, a malformed URL) ends the pin at once with 500, naming the block.
  - A pin is patient. It sets no peer or provider aside for being slow, silent or failing, and it asks every
    one it knows, including one set aside for that a moment ago: that is for a page that cannot wait. Only a
    time a server itself named (`Retry-After`, a minute at most) holds for a pin too, while there is another to
    ask. A peer or provider that sent forged bytes is not asked by anybody for ten minutes, a pin included, so
    a sender the node can catch is asked once per pin, not on every retry. Forged means: over HTTP, bytes that do not hash to the CID or a block over the size limit;
    over Bitswap, a block over the size limit, a bare block that hashes to none of the wants, or a payload
    (Bitswap 1.1 and 1.2 name a block's kind, never its CID) of a wanted kind that hashes to no want, when
    nothing else in the answer is a wanted block. A block nobody asked for, of another kind or beside the
    wanted one, is dropped and never stored, and holds nothing against its sender: it cannot be told from a
    block a peer sent unasked, so a peer that sends only those is not caught and may be asked again. A
    cached "no provider" answer does not stop a pin either: when the cache holds none, the pin looks again.
  - 504 when the whole pin takes longer than ten minutes, or when no block has landed for 30 seconds
    after at least one did, with its words `<n> blocks fetched, could not fetch block <cid> [and <k> more]
    (<why the last try failed>)` or `<n> blocks fetched, waiting for block <cid> [and <k> more]`, so the
    answer names a block still missing and how far the pin got. 404 when nothing at all landed in the
    first 30 seconds (no provider delivered the root: the CID may be one nobody has). Either way the pin
    ends and frees its turn, nothing is pinned, and the blocks fetched so far stay in the cache and can be
    evicted like any other; a pin again continues from them. A caller that hangs up frees the turn the same
    way on the native build, where it was measured; the blocks on their way still arrive, and the next pin
    joins them. The browser runs the WebAssembly build under the host's WASI layer, where a
    hang-up is not measured: there the thirty-second window frees the turn, and it is shorter than the
    page's own deadline for a pin, so the node answers first.
- `POST /orivon/import`: the body is a CAR (v1, at most 1.5 times `--pin-cap-bytes`, else 413) holding one folder or file as
  a complete DAG under its single root. Every block is checked against its CID, every block must be reachable from the
  root, every link must resolve inside the CAR or to a block the partition already keeps pinned, and only raw and
  dag-pb blocks are kept. A folder too big for one CAR comes in as parts: the first part is a DAG of its own under its
  own root, and the next leaves out the blocks an earlier part pinned and names them by link. A block only cached, or
  pinned in another partition, does not count. A CAR that does not decode, names
  no root or several, lacks a block the root reaches that the partition has not pinned, carries one it does not reach, or has more than 65,536 blocks answers
  400. Answers `{"cid", "blocks", "bytes"}` like a pin: the root, the distinct blocks of the whole DAG, the ones
  left out of the CAR counted, and their total size. The partition's total stays bounded by `--pin-cap-bytes`. The
  bytes the import would add to the partition's pins and to all pins are counted before anything is stored, and the same 507
  answers as a pin apply. It takes the turn of a pin (429 while a pin or another import runs). Nothing is stored when it is refused.
- `DELETE /orivon/pin/<cid>`: drops the pin (404 when there is none). Its blocks stay as cache.
- `GET /orivon/pins`: `{"pins": [{"cid", "blocks", "bytes"}], "bytes", "capBytes"}`, oldest pin first.

A pinned block is skipped by eviction, and pins can hold at most half of the store, so the store stays
within its size cap. The pin tables (`pins`, `pin_blocks`) are created next to the old ones without a
schema version change, so an existing `blocks.db` keeps its cache; a later schema version change drops
the pins with the blocks.

## Publishing (`--publish`, off by default)

A caller that keeps a site in its partition (see Add and pin, which needs `--keep`) can have the node provide it, so peers find
it and fetch it from this computer, and publish an IPNS name that points at it. Without `--publish`
nothing is announced and the node never makes a record or puts one on its own: the routes that
provide a root and say where the node can be dialled (`provide`, `provided`, `addresses`) do not exist,
and the routes that only dial out, which need no listener and no way to be reached, are described in
A node that does not publish below.

`--publish` needs `--db`, `--online` with `--routing-mode auto` or `light-dht`, a way to be reached,
and exactly one way to keep its keys. A way to be reached is `--relay <address>/p2p/<relay id>` (repeatable),
`--p2p-port <port>`, or both, or `--punch-port <port>` (see Hole punching below), which does not combine
with `--p2p-port`. It does not combine with `--serve`. With only `--relay` the node opens no
listener at all: it holds a reservation on each relay over a connection it opened, and a peer reaches it
through the relay. That is what a host that lets a node listen on its own API port only needs. With
`--p2p-port` it also accepts connections on that port, and the rules of "Listening and announcing" hold
(AutoNAT decides whether the direct address is announced). The node has one key of its own, so it has the
same peer id each time it starts; every provide and every IPNS record is signed or announced under it or
under a key of the caller's, and no key ever leaves the node.

### Keys

The node's own key and the IPNS keys of the callers are not cache. They are kept apart from the cache, in
`keys.db` in the directory of `--db` (`/data/keys.db` for `--db /data/blocks.db`), so that a host that
clears the cache by deleting `blocks.db`, `blocks.db-wal`, `blocks.db-shm` and `blocks.db-journal` leaves
them. A key is a person's lasting address; the cache holds nothing that cannot be fetched again.

`--publish` takes exactly one of two flags and refuses to start with neither, so that no key is ever
stored in plain. A node started without `--publish` takes them too, and has the key routes only when
it has one:

- `--key-secret <hex>`: 32 to 128 hexadecimal characters (an even number). The keys are sealed under it.
  It is a command-line argument that lives in the node's process only: it is never written to a file,
  a log line, an error text, a debug print or a route answer.
- `--keys-in-memory`: the keys and the node's own key live in memory for this run. `keys.db` is neither
  created, opened nor changed, so every key is gone when the node stops.

The file is SQLite in WAL mode with three tables: `meta` (the layout version, a random 16 byte salt, and a
sealed known value that tells whether a secret is the right one), `node_identity` and `ipns_keys`. There is
no plain key column. Each key is sealed with XChaCha20-Poly1305 under a 32 byte key that HKDF-SHA256
derives from the secret and the file's salt (`info` is `orivon-ipfs-node/keys/v1`). A sealed value is
`ORVK`, `0x01`, a random 24 byte nonce, then the ciphertext and its tag. The associated data names the row
(`orivon-ipfs-keys/v1`, then the kind `identity` or `ipns`, the scope and the label, separated by NUL), so a
sealed value copied to another row, scope or label does not open. The signed IPNS record kept beside a key
is public by nature and stays in the clear. The file is made readable by its owner alone where the system
has such a mode.

`GET /orivon/publishing` says which of three modes the keys are in:

- `sealed`: `--key-secret` was given and `keys.db` opens with it (it is made on the first start).
- `memory`: `--keys-in-memory`.
- `locked`: `--key-secret` was given and `keys.db` exists, but was sealed by another secret (the host's secret
  store was replaced, say). The file is left byte for byte as it is: it is opened read-only to try the secret,
  and never repaired, reset, overwritten, migrated into or deleted (the one change SQLite itself makes is
  rolling back a write that was cut short, as a rollback journal records it, which any open does and which
  restores the last committed state). Every `/orivon/ipns/*` route answers
  `503 {"error":"keys-locked"}`, and the node's own key is made for this run only. The node keeps running:
  it serves reads, and `provide`, `unprovide` and `provided` work. Starting again with the right secret
  finds every key as it was.

A `keys.db` that is not a database, or that this version cannot read, is `locked` as well.

**Moving keys kept by an earlier node.** A node started before `keys.db` existed kept its keys as plain
bytes in `blocks.db` (tables `node_identity` and `ipns_keys`, the scope being the old `partition` column).
In `sealed` mode the node moves them at start: each row is sealed into `keys.db`, read back from `keys.db`,
opened and compared byte for byte with the plain bytes, and only then deleted from `blocks.db`. A row that
cannot be sealed or does not read back stays where it is, untouched, and is tried at the next start; the node
logs a warning that names no key and keeps running, and `plainLeft` in `GET /orivon/publishing` is `true`.
When no row is left the two tables are dropped with `secure_delete` on and the journal is truncated
(`wal_checkpoint(TRUNCATE)`), so the plain bytes are not left in freed pages or the journal. A key already
in `keys.db` under the same scope and label is not overwritten; the old row is dropped only if it holds the
same bytes. In `memory` and `locked` mode the rows are not touched and `plainLeft` is `true` while any is
left. Keys that an earlier node deleted before this move may remain in free pages of `blocks.db`; the move
scrubs the rows it moves, and does not rewrite the whole file.

### The scope header

The key routes do not work on the cache partition, which a host changes whenever it clears the cache. They
work on a key scope, named in `x-orivon-keys`: the same format as `x-orivon-partition` (1 to 128 characters
of `[A-Za-z0-9_-]`; two of the header or any other value answers 400). It is required (400 when missing) on
`POST /orivon/ipns/keys`, `GET /orivon/ipns/keys`, `DELETE /orivon/ipns/keys/<label>` and
`POST /orivon/ipns/publish`. `x-orivon-partition` stays required on `provide`, `unprovide`, `provided` and
`ipns/publish`, where the root is checked in the partition and the key in the scope. The two headers are
independent: a key made under one scope publishes a root pinned in any partition the request names, and one
scope never lists, deletes or publishes with the keys of another.

### Routes

- `POST /orivon/provide/<cid>`: `<cid>` must be the root of one of the caller's pins (404 otherwise).
  Answers `202 {"cid","blocks","bytes"}`. The node announces the root as a provider record on the
  DHT whenever it is reachable (a relay holds a reservation, or AutoNAT says `public`), and again
  every 12 hours; and answers a peer's Bitswap want for any block of the DAG, so a peer that finds
  the root asks this node for the rest of the folder. Each announcement is a walk of the DHT that
  costs about 1.4 MiB received and 0.25 MiB sent, which is why only the root is announced
  (`ANNOUNCED_WITH_ROOT`). A caller may provide 16 roots (`MAX_PROVIDED_PER_PARTITION`; 507 above);
  the node announces 1024 CIDs for all callers together (507 above). Nothing but the blocks of a provided root is ever offered: a block that is cached,
  pinned and not provided, or another partition's, is answered with DONT_HAVE.
- `DELETE /orivon/provide/<cid>`: stops providing it (404 when the caller was not). The pin stays.
  Another partition that provides the same root keeps it announced. Records already published expire
  on their own (48 hours). Dropping the pin (`DELETE /orivon/pin/<cid>`) ends the provide too, within
  a minute, and the blocks stop being offered at once.
- `GET /orivon/provided`: `{"provided":[{"cid","announced"}],"reachable","punch","capRoots"}`: the caller's
  roots, the time (unix ms) each was last announced to a peer (`null` before the first), whether
  the node can be reached now, and `punch`, which says whether a hole punch can work (`off` without
  `--punch-port`; see Hole punching).
- `POST /orivon/ipns/keys`, body `{"label"}`, with `x-orivon-keys`: makes the scope a key under that label (1
  to 64 characters of `A-Za-z0-9_.-`) or returns the one it has. Answers `{"label","name"}`, `name` being
  the key's IPNS name in base36 (`k51...`). A scope holds 8 keys (`MAX_IPNS_KEYS_PER_PARTITION`; 507
  above). `GET /orivon/ipns/keys` lists the scope's keys with the CID, sequence and end (unix
  seconds) of the last record, when a peer last took it (`published`, `null` since the node
  started until one does), how many peers the last put holds it at so far (`peers`, `null` before the
  first) and `putting` while that put is still collecting answers. `DELETE /orivon/ipns/keys/<label>` deletes the key and its record.
- `POST /orivon/ipns/publish`, body `{"label","cid"}` and optionally `"lifetimeSeconds"` and `"background"`, with
  `x-orivon-keys` and `x-orivon-partition`: `label`
  must be a key of the scope and `cid` the root of one of the partition's pins (404 otherwise).
  `lifetimeSeconds` is how long the record is valid, from now: 1 second to 365 days (400 outside them
  or when it is not a whole number), 48 hours without it; the answer's `validUntil` says when the record
  ends, and the node makes every later record of that key as long, so a name made to last a year keeps
  lasting one. A peer of the network holds a record 36 to 48 hours whatever it says, which is why the
  node sends it again. The node signs a record that points the name
  at `/ipfs/<cid>` (sequence 0 for the first, then one more each time; TTL 5
  minutes) and stores it on the 20 peers closest to the name. It answers as a put of a signed record does
  (When it answers, below): when five peers hold it or the put is over, whichever is first, and with
  `"background":true` as soon as the record is signed and kept, after 200 milliseconds at most for a first
  peer, and the put goes on collecting answers. The answer is `{"name","cid","sequence","validUntil",
  "peers","put","putting"}`: `put` is `done` when a peer holds the record and `pending` when none has yet,
  and `putting` says the put is still going. `GET /orivon/ipns/keys` shows `peers` and `putting` as it goes.
  Without `background` it tries again every 3 seconds while the DHT has no peer to store at, up to 60
  seconds; a put that ends with no peer answers 504, in the background too, and the record is kept and
  sent again either way. The sequence is still the key's last plus one.
  While a node that publishes runs, every key that has published gets a new record (same CID, next
  sequence, the same lifetime from then) every 4 hours, and a record no peer took is tried again within a
  minute; a node that does not publish signs only when asked. Resolving the name
  back is the ordinary `GET /ipns/<name>?format=ipns-record`.
- **Republishing needs the root pinned.** The node makes and sends a record for a key only while the root of
  the key's last record (`/ipfs/<cid>`) is pinned in some partition. A key whose root is no longer pinned
  is kept with its record, left unsent (a name nobody serves the site for is not announced again), and
  sent again at the next pass after the root is pinned again, whatever its period.
- `GET /orivon/providers/<cid>` and the routes that put a record the caller signed: see the two sections after this list.
- `GET /orivon/publishing`: no headers. Answers `200 {"keys","plainLeft","roots","names","republishes"}`, and
  `"punch"` on a node started with `--punch-port`:
  `keys` is `sealed`, `memory` or `locked`; `plainLeft` whether a plain key is still in `blocks.db`;
  `roots` the provided roots (all partitions) whose pin is still there; `names` the keys (all scopes) with
  a record whose root is still pinned; `republishes` is `{"ok","no-peer","failed","skipped"}`, counted since
  the node started over the node's own republish passes: `ok` a peer took the record, `no-peer` none did,
  `failed` the record could not be made or the key did not open, `skipped` the root was no longer pinned
  (counted once each time a key is left, not at every pass). `punch` is
  `{"state","relaysKnown","relaysHeld","punched","failed"}`, the counts of Hole punching. It holds no key,
  CID, label, scope, name, partition or address.

`/health` names `provide,ipns,sealed-keys,providers,ipns-put,addresses,ipns-not-found-checked,ipns-put-once,ipns-put-background,ipns-lifetime,ipns-publish-background` after the features the
node already has when it runs with `--publish`, and `punch` after those with `--punch-port`. A caller that needs one
of the routes below reads `providers`, `ipns-put` or `addresses` there: an earlier build of the node lacks them.
`ipns-put-once` is `republishSeconds: 0` and `ipns-put-background` is `background: true` on a put, with the
`put` and `putting` answers; `ipns-lifetime` is `lifetimeSeconds` on a publish; `ipns-publish-background` is the
same early answer on `POST /orivon/ipns/publish` (`background`, `put`, `putting`) with the `peers` and `putting` of
`GET /orivon/ipns/keys`, on every start that answers the key routes.
A caller that takes a 404 of `GET /ipns/<key>?format=ipns-record` as "the network holds no record" reads
`ipns-not-found-checked` there: an earlier build answered 404 for a lookup that never ran.

### Providers of a CID

`GET /orivon/providers/<cid>`, no header, optionally `?timeoutMs=<n>&max=<n>`. The node asks the DHT who
provides the CID, with a swarm of its own made for the lookup, and answers

```json
{"providers":[{"peer":"12D3Koo...","addrs":["/ip4/203.0.113.9/tcp/4001"]}],"count":1,"complete":true}
```

- `providers` lists each peer once, sorted by peer id, with the addresses it was announced with (a
  peer no address was heard for has `[]`). The node itself is listed when it has announced the CID
  and the DHT returns it.
- `complete` is true when the walk of the DHT ended by itself, so that the list holds every provider
  the DHT could name. It is false when the walk was stopped by the time or by `max`, or failed: more
  providers may exist. Nothing found before the time is up is `{"providers":[],"count":0,"complete":false}`,
  not an error; a walk that ended and found no one is `complete: true`, unless it could reach no peer
  beyond the bootstrap peers, which has not shown that there is no one.
- The whole lookup, the setup of the swarm included, takes `timeoutMs` at most: 15000 without it, 1000
  to 30000 with it. The walk gets four fifths of it, and the rest goes to asking for the addresses of the
  providers it heard without one; a provider no address was found for in that time is listed with `[]`. `max` is the number of providers it stops at: 20 without it, 1 to 32 with it. A
  value that is not a whole number answers 400, and one out of range is brought to the nearest end.
- Unlike a read, which stops soon after it hears a provider it can dial, a lookup keeps walking, so it
  usually takes most of its time unless the walk ends sooner.
- 429 `{"error":"busy"}` while two lookups run (`PROVIDER_LOOKUPS`); 503 when the DHT cannot be asked.
- An availability check reads `count` and `complete`: `count > 0` says the CID is provided, and
  `count == 0` with `complete` true says no one the DHT knows provides it.

### Addresses of the node

`GET /orivon/addresses`, no header. The node says its peer id and where a peer can dial it:

```json
{"peer":"12D3Koo...","addresses":["/ip4/203.0.113.9/tcp/4001/p2p/12D3Koo..."]}
```

- `addresses` holds the external addresses the swarm has confirmed, then the circuit addresses relays
  hold a reservation for, then the addresses it listens on, each once and each ending in
  `/p2p/<peer id>`, at most 64 (`MAX_ADDRESSES`). A wildcard address (`0.0.0.0`, `::`) is left out: no
  peer can dial it. The list is what the node has, private and loopback addresses included: a caller
  that gives the addresses to a service keeps the public ones.
- A node that listens nowhere yet answers `{"peer":"...","addresses":[]}`. 503 when the swarm cannot
  report.

### Putting a record you signed

For a caller that holds its own IPNS key and signs in its own code, so that the node never sees a
private key. `POST /orivon/ipns/put`, no header, body

```json
{"name":"k51...","record":"<base64 of the IPNS record's protobuf bytes>","republishSeconds":43200}
```

`name` is the IPNS name in any form the node reads (base36 `k51...`, another base of the CID, or the
peer id). `record` is standard base64 with padding of the record exactly as signed, at most 10 KiB.
`republishSeconds` is optional: how often the node puts the record again, 3600 to 86400 (43200, twelve
hours, without it), or 0 to put it once and keep nothing (below). `background` is optional too: true
answers once the sequence is compared and the record kept, and puts in the background (below).

The node checks, and refuses with the status named when a check fails:

1. **The signature and the name** (400): the V2 signature verifies under the public key, the key is the
   one the name is of (an Ed25519 key is inside its name; another type must carry its key in the
   record), the record has not ended, and it is at most 10 KiB. The record's own bytes are never
   changed.
2. **The sequence** (409): the record's sequence is at least the highest the node knows of the name,
   from the record it already keeps and from what the routers and the DHT hold (read in 15 seconds at
   most, with the highest-sequence rule of reads). The same sequence passes, so a record can be put
   again. A refusal answers `{"error":"stale-sequence","sequence","highest","source"}`, `source` being
   `kept` or `network`. When the routers and the DHT cannot be read in time, the put goes on and answers
   `"sequenceChecked":"local"`: only the record the node keeps was checked against. It is
   `"network"` when they were read.

It then stores the record, byte for byte, on the peers closest to the name (the same walk and the same early answer as
`POST /orivon/ipns/publish`, retried every 3 seconds for up to 60 seconds while the DHT has no peer to
store at) and answers `{"name","value","sequence","validUntil","peers","republishSeconds",
"sequenceChecked"}`, `name` in base36, `value` what the record says and `validUntil` in unix seconds. 504
when no peer took it; the record is kept all the same. 503 when the node has no DHT. 507 past 256 kept
records (`MAX_KEPT_RECORDS`), a record of a name already kept replacing it without a new place, and a
record put once taking none.

**When it answers.** The put goes to the twenty peers closest to the name, and the answer does not wait
for the slowest of them: it comes when five peers hold the record (`EARLY_PEERS`) or the put is over, with
`"put":"done"` and the peers so far, and the put goes on to the rest. With `"background":true` it comes
after 200 milliseconds at most, as soon as the sequence is compared and the record kept, with
`"put":"pending"` and `"putting":true` while the put is under way (`"done"` when it ended in that time),
so that a caller whose own call is cut short at a minute is not kept waiting for a walk of the DHT.
`GET /orivon/ipns/kept` shows `putting` and the peers so far as the put goes on. The sequence check
reuses a read of the same name under a minute old, so a caller that has just read the name does not
make the node read it again.

**Once.** `"republishSeconds":0` puts the record and keeps nothing: it is listed for ten minutes after its
put ends (period 0), is never put again, and takes no place of the cap. A name the node already keeps stays
kept, and a put once of a newer record of it updates it.

**Keeping.** While the node runs, it keeps each record it accepted and puts it again as it was signed,
every `republishSeconds`, within a minute when no peer took the last put, and five minutes after a put that
reached some peers but fewer than five, up to three times in a row (a put again reaches fewer new peers
each time, as a server that holds the record refuses the same one), after which the period governs.
A record whose end has
passed is dropped, as every DHT server would refuse it. Nothing is written to disk: a node that
stops forgets what it kept, and the caller puts the record again when the node starts. The node never
makes a new record for a name kept this way: the caller signs the next sequence and puts it. A DHT
server keeps a record 36 to 48 hours, so a period over 24 hours is refused. The timer's puts count in
`republishes` of `GET /orivon/publishing`.

- `GET /orivon/ipns/kept`: `{"kept":[{"name","value","sequence","validUntil","republishSeconds","published",
  "peers"}],"cap"}`, sorted by name. `published` is when a peer last took the record (unix ms, `null`
  before one has) and `peers` how many the last put reached (`null` before the first).
- `DELETE /orivon/ipns/kept/<name>`: the node stops putting that record again (`{"name","kept":false}`; 404
  when it keeps none, 400 for a name that is not one). A record already out lives until it ends.

These routes need no key and no scope: the record is public by nature and the node holds nothing of the
caller's secret. Like the other routes here, they take no API key, so every local caller of the port
reaches them, and can list or remove what another put. They work while the keys are `locked`.

**The relay.** A peer reads the site over a connection that passes through the relay, and libp2p
runs a protocol such as Bitswap only on a connection the relay does not mark as limited. The relay
therefore has to send no duration or byte limit, which Orivon's relay does. A Kubo relay service
(it always sends a limit) and a default rust-libp2p relay do not: a Kubo reader connected to the
node through one, had the root in its wantlist, and sent the node no want in four minutes of tries,
while the same reader got it in 1.5 seconds through a relay that sends no limit. The relay must also answer
ping: a js-libp2p relay without its ping service dropped the node's connection every 10 to 15
seconds, so the reservation was made again each time, and with the service it held.

### A node that does not publish

A node started without `--publish` that is online (`--online`) with `--routing-mode auto` or `light-dht`
answers the routes that only dial out: `GET /orivon/providers/<cid>`, `POST /orivon/ipns/put`,
`GET /orivon/ipns/kept` and `DELETE /orivon/ipns/kept/<name>`, and a 404 of `GET /ipns/<key>?format=ipns-record`
that means a lookup finished. None needs a listener or a way to be reached: a put only dials out.
With `--key-secret` or `--keys-in-memory` (the first beside `--db`) it has the node's key routes as well:
`POST`/`GET /orivon/ipns/keys`, `DELETE /orivon/ipns/keys/<label>`, `POST /orivon/ipns/publish` and
`GET /orivon/publishing`, with sealed keys as above.

What it does not do: it announces nothing (`provide`, `provided` and `addresses` are not there), it makes no
record of its own until a caller asks (the node's own key records are made again every four hours only by
a node that publishes), and it keeps no connection and walks no DHT for these routes until a put or a
publish first needs the swarm, which it then makes with no listener and the node's one key. The only
timer it runs puts again the records a caller asked it to keep.

### Hole punching (`--punch-port <port>`, needs `--publish`)

A computer behind a router that refuses incoming connections can still be reached when a visitor and
the node open a connection to each other at the same moment (DCUtR). `--punch-port P` (1 to 65535) is a
way to be reached in place of `--p2p-port`, and does not combine with it. The node opens no listener.
Every connection it dials leaves from local TCP port P (from another port when P cannot be bound), so a
router that keeps the source port of a connection shows every relay the same address of the node.
`--relay` addresses still work: they count among the reservations the node holds.

- **Finding relays.** A peer the node is connected to that advertises the circuit relay v2 hop protocol
  (`/libp2p/circuit/relay/0.2.0/hop`) and has a public IPv4 TCP address is a candidate. The pool holds up
  to 30. The node asks one at a time and holds 2 reservations at once, the ones `--relay` names
  included; it gives up on a relay that neither accepts nor refuses within 30 seconds, and replaces a
  relay that refuses or loses its reservation with the next in the pool. A refuser is not asked again for
  30 minutes. A relay that held a reservation for 30 seconds and lost it is asked again after 10 seconds.
  The reservation is made with the ordinary relay client, so the circuit address of each is announced
  and listed in `relays` as described under "Holding a place on a relay".
- **The candidate.** Each relay the node dialled says in identify the address it saw. When two relays
  saw the same IPv4 address and port, `/ip4/<address>/tcp/<port>` is the candidate: the one address the
  node offers to DCUtR, in place of every address other peers observed. When the relays saw different
  ports, the router gives each destination its own (a symmetric NAT): no candidate is named and the node
  does not try to punch.
- **The upgrade.** When a visitor connects through a relay, the node starts DCUtR: both sides send each
  other their candidates over the relayed connection, and dial them together. A direct connection that
  opens replaces the relayed one for new streams, and the relay is no longer in the path. `punched`
  counts the direct connections opened this way and `failed` the attempts that ended without one.
- **Answers on the best connection.** A peer's Bitswap wants are answered on a direct connection to
  that peer when there is one, and on a relayed one otherwise. A reply that cannot be sent is sent again
  when the peer's connections change (one opens or closes), up to 3 attempts, each waiting at most 2
  seconds for a change. A reply therefore does not stay on a relayed connection that is closing.
- **What it says.** `punch` in `GET /orivon/provided` is `off` (no `--punch-port`), `checking` (a relay or
  a second sight of the node's address is still being looked for), `ready` (a relay holds a reservation
  and two relays agree on the candidate), `symmetric-nat` (the relays disagree on the port), or
  `no-public-relay` (60 seconds after the start, no reservation is held and no relay is left to ask).
  `GET /orivon/publishing` gives the counts: `relaysKnown` in the pool, `relaysHeld`, `punched`, `failed`.
  The log (`orivon_ipfs_serve=info`) names each change of state, the candidate when it changes, and each punch.

A punch works between two computers whose routers keep the source port of an outgoing connection and
accept the packet of a peer they have just sent to. A visitor that is not a libp2p node with DCUtR, or
sits behind a symmetric NAT, still reaches the node through a relay.

Measured on Linux, from one home network (a router that keeps the source port) to a Kubo 0.43.1
visitor on a public host, over a private net of three Kubo peers (two relays and the visitor): 10 trials
of a fresh 2 MiB site, each fetched whole through the node's DHT announcement. All 10 opened a direct
connection. 9 did it 0.46 to 0.81 seconds after the relayed connection arrived and one after a second
attempt, 15 seconds later (the first dial ran into the transport's 15 second timeout). The fetch took
9.2 to 14.2 seconds, 28.5 in the trial that needed the second attempt; the time is bound by the home
upload. Windows and macOS are not measured.

The caps are named constants in `crates/orivon-ipfs-gateway/src/publish.rs`.

**What clearing the cache reaches.** The provided roots are rows of `blocks.db`, in a table the cache's
schema version never drops, next to the pins they refer to; clearing the cache deletes both, and the node
drops a provided root whose pin is gone. The keys, with the last record of each, are in `keys.db`, which
clearing the cache does not touch: after the cache is cleared and the pins are made again, the same keys give
the same names, and the next record continues the sequence. A record that is never republished ends 48 hours
after its last send. Deleting `keys.db` deletes the keys, and the names with them.

## Providers and routing

An HTTP provider is read with `GET <provider>/ipfs/<cid>?format=raw` and `Accept: application/vnd.ipld.raw`:
no redirects (a 3xx is a failure), a 2 MiB body limit, the bytes checked against the CID before they are
stored. A provider is given up after 20 seconds of silence (no headers, or no further byte of the body) or
120 seconds in all, so a large block that arrives slowly is read to the end and a body that trickles
forever is not. One that sends wrong bytes is not asked again for ten minutes; one that fails to answer is
set aside for 1 second, and 2, 5, 15 and 60 when it fails again, or for as long as its `Retry-After` says.
`http://` providers (an IP and port in the provider record) are read in plaintext; the CID check is what
makes that safe.

At most 16 requests to HTTP providers are in flight at once, for every site and provider together
(`ORIVON_IPFS_MAX_CONCURRENT_HTTP_PROVIDER_FETCHES` replaces the 16). A request holds its place until its
block has arrived whole or it has failed, so a block that keeps arriving holds it for as long as it
takes, 120 seconds at most. A site session's request that is late or being checked (below) gives its
place back and goes on without one, the lookup beside it taking places of its own: the requests in
flight can pass the 16 by the number of those, at most one for each read in progress, which the
gateway's own limit of requests bounds. In the wasm build the HTTP client keeps connections: a host that speaks
HTTP/2 gets one connection that every request shares, and a host that speaks HTTP/1.1, and every
plain `http://` provider, gets up to 16 idle connections (as many as there are provider requests in
flight), so 16 requests at once get their connections back for the next 16 and open no new ones. All
hosts together keep at most 48 connections that carry no request: when one more would pass that, the
one unused the longest, of any host, is dropped first. A kept connection nobody has used for 60
seconds is dropped, whichever host it belongs to, by a sweep that runs every 15 seconds while
anything is kept; its age is the longer of what the monotonic clock and the wall clock say, so a
computer that slept does not make it look young. A request that times out before its response head
retires the kept connection it ran on: on HTTP/2 no new request goes on that connection and the
requests already on it go on; with a reused HTTP/1.1 connection that host's other idle connections
are dropped too. A request its caller dropped retires nothing. A connection is used again only under the trusted roots its
certificate was checked against.

Some networks let a connection to a hosting company begin and stop it once some 16 kB have come in. When a
provider's answer has been silent for 3 s, its next piece is asked for beside it as a byte range, on a connection of
its own. If that piece arrives while the first connection is still silent, and is half a second later, the rest of the block is fetched the same
way, eight pieces at once, each a little shorter than what the first connection carried; the provider is then asked
in pieces from the start for ten minutes, and one `connection_cut_short` line is logged. The plain request goes over a
kept connection when there is one; a piece never does, and its connection is not kept, since such a line stops a
connection after what it carried in all, for every request on it. What is kept for that provider is dropped with the
one that fell silent. A kept connection that brought nothing of this answer, or had carried more than 64 kB before, may
as well have died: the block is still fetched in pieces, and the provider is asked plainly the next time. All blocks
together have at most 64 pieces under way. A provider that gives no
byte ranges fails at the 20 s silence limit as before. The block is checked against its CID in every case
(`crates/orivon-ipfs-namesys/src/pieces.rs`).

Two hosts that a lookup names are asked at once only until one sends its headers; the other is dropped there. A third
is asked beside them when nothing has come from either for 5 seconds. A server is not asked for a block it is still
being asked for, but for the one duplicate of a request that is late (below). Where the lookup's first answer named peers alone, a server that a
directory names after it is asked at once, beside them. A provider lookup that did not finish is not "none
found": it is made once more, both ending within 30 s of the request. A raw block is answered within 35 s,
with `503` and `Retry-After: 1` when the lookup did not finish or the block is still arriving; the
transfer goes on, and the next request for the block joins it.

A site is hundreds of blocks held by the same few providers, so a request with a partition has a
site session instead of a provider lookup for each block: the HTTP providers that served the
partition's blocks (4 a session, 64 sessions, a session forgotten after 10 minutes unused). The next
block is asked of the one that served the most, under the same limit on provider fetches as any HTTP
provider fetch, and the lookup runs only when that provider answers 404, 410 or 451, fails, is late, or
is checked (below). Late means silent: a request is late when no answer to it has begun for four times the
provider's usual time (never under 1 second, never over 5; 1.5 seconds when it has no usual time
yet), counted from the moment the request goes out, or when a block that has begun has stood still
for 6 seconds, twice the time after which its next piece is asked for (above). A large block that keeps
arriving is never late however long the line takes to bring it. A late provider is not given up on: the lookup starts beside its request, and whichever of
the two is sent its headers first goes on alone, as two hosts of a lookup do. Should the lookup then find
nothing, the provider is asked once more. A provider that lacks a block is not set aside for it. A miss is a 404,
410 or 451, or a late request the lookup beat with a block from another source (a block the provider itself
serves on the lookup's duplicate request is no miss), and the third miss in a row takes the provider
out of the session: a block it serves ends the run. One that sends bytes that are not the block, or fails, is
set aside as any provider is and leaves the session, which the next block it serves puts it back in. A
request with no partition, or a partition that keeps nothing, has no session and looks every block up.

A session provider is asked for every later block read under the site's key until the session ends,
the blocks it never announced as well, so it learns the site's whole read set, with its CIDs and their
order and timing, from the person's address; the lookup services, in return, see fewer of the site's
CIDs.

A request that keeps sending bytes slowly is never late, and on a slow line every large block is slow
in total, so lateness cannot tell a slow provider from a slow line. A request still unanswered 5
seconds after it went out (counted from when it holds its place) is therefore checked: the lookup
starts beside it as it does for a late one, the place given back, but both run on and the first
verified block wins; and a check is bounded. A provider has one check at a time, first
come first served: a request that is slow meanwhile waits for its turn on its own request, which goes
on and is still judged for silence, and leaves the queue when it answers. A check the lookup wins with
a block from another source is lost, and the third lost check in a row takes the provider out of the
session; the blocks it serves unchecked in between do not end that run, as sixteen requests finish
beside each check. A check that leaves the provider as it was (its request answered first, the
lookup's block came from the provider itself or was already in the store, or the lookup found
nothing) ends the run of lost checks and puts the next check off by a gap of 10 seconds that doubles
with each such check in a row, up to 120 seconds, so a provider that is only on the far side of a slow
line is sent a duplicate less and less often; a lost check puts the gap back to none. A request whose
turn comes after its provider left the session, or was set aside, drops its request to it, gives its
place back and goes through the lookup alone, recording nothing: that frees the other requests of a
site once its slow provider is out. The place is looked at again once a request holds it, for the
same reason: the wait can be long. A check dropped before it ends
records nothing and frees the turn. With
`--trace-filter orivon_ipfs_retrieval=info` every attempt logs one `site_session_fetch` line, its
`outcome` `hit`, `miss`, `late`, `late_served_by_duplicate` or `error`, and every check one
`site_session_check` line, its `outcome` `lost` or `kept` and its `reason`.

A block whose lookup lists one HTTP provider is asked of it once, and a second request goes out only
when the first is late for that provider (the same rule; `ORIVON_IPFS_SINGLE_HTTP_SELF_HEDGE_AFTER_MS`
sets how long it may go without an answer instead), counted from the moment the first request goes out and holds a place of the limiter, not
from the wait for one, so a provider that answers in its usual time, or is sending a large block, is
never sent two requests for it. One that broke off is asked again at once, and one that answered 404, 410 or 451 is not asked
again: it has said it lacks the block. The two race as two hosts do: the one whose headers come first goes on alone. Together they are given the 20 seconds of silence one request has. In the wasm build that second request, and the lookup's request to a
late session provider, go on a connection of their own: on a kept HTTP/2 connection they would ride
behind the late request, and a connection that went silent would never answer them. When the second
request is answered its connection replaces the kept one, and the old connection finishes the
requests on it and closes.

The names in a Bitswap provider's addresses (`/dnsaddr`, `/dns4`, `/dns6`) are looked up, but for those of an HTTP server or of a transport
this build lacks, as said in Name resolution on WASI, each for at most 5 s (`ORIVON_IPFS_BITSWAP_DNS_LOOKUP_TIMEOUT_MS`; 0 for no limit). After one `/dnsaddr` lookup got
no answer in that time none is made for 20 s, and those providers are tried without the names' addresses.

A Bitswap message is of 4 MiB at most, and up to 128 streams that peers opened are read at once besides the node's own. All
messages being read or handled have 64 MiB together: one that finds no room waits within the time it has. One peer has at
most 16 MiB of it, and so have all the peers together that were not asked for anything, who also wait behind the others.

Each block is asked for on a stream of its own, all of them on the one connection to the peer, opened side by side; the
want leaves with the stream's first bytes, so a block costs one round trip and any number wanted at once cost no more. A
want that is out is not repeated to the same peer when the block's lookup comes back and names nobody else. Where the lookup
names others, they are asked once the peer has sent nothing for 0.1 s, or 2 s after the lookup. A peer is given up only
for silence (2 to 6 s with nothing sent), never for being late with one block while it sends others, up to 12 s for each:
on a slow line the wants stand in line, and to ask again would only send every block twice.

The light DHT walks the Amino DHT from six bootstrap peers on a swarm of its own, built for the one
lookup and dropped after it. A walk is not cut short with the request that started it: it goes on for 15 s after the last
request waiting for it has gone, at most three such walks at once, and ends by itself at `--dht-query-timeout-secs`.
The next request for the same content joins it. What it finds with nobody waiting is kept in memory for five minutes, for
32 contents, and is the next request's answer. A walk nobody waits for that has reached none but the bootstrap peers
gives its connections to the next lookup, whatever that is for. It is dropped at once when the block came from
elsewhere. A walk that has heard nothing at all for 10 s starts again on new connections, within the same time: after a
change of network, or a sleep, the old ones stay open and say nothing. A walk that got no further than the bootstrap peers and found nobody counts as unfinished, not as "none
found". The walk asks ten peers at a time, holds up to 64 connections and 32
dials in progress, gives a dial 5 seconds and closes a connection 5 seconds after its last request:
most peers a walk meets never answer, and a limit it reaches fails the dials that follow, which keeps
the walk from the peers nearest the key. A walk alone keeps those limits, and every walk of the
process takes the socket of each TCP dial from one budget of 192 (two walks at their fullest), so that
lookups running together leave room for the other sockets the node opens. A dial that finds the budget
spent waits for up to 5 seconds, and then fails (a place that comes free goes to the walk that holds the fewest, so
that the walk of a page is not behind those of requests nobody waits for): a
dial that failed at once would count as a peer that failed the query, and a walk whose dials fail ends
early with a false "not found". The 5 seconds a dial has to connect start when it holds a place, not
when it is asked for. A place comes back when the dial fails or the connection is gone, whichever side
closed it. A relay circuit opens no socket of its own (the connection to the relay takes a place like
any dial). A walk nobody waits for any more holds places only for what it dials and is connected to, and all
of them come back when it ends. When dials give up
waiting, the node logs one `warn` line at most every 10 seconds with how many did, the wait and the
size of the budget. A provider that is itself a DHT client (a node behind a
relay, as `--serve` is) is in no routing table, so the only address of it is the one in the record the
server returned; the walk keeps those addresses, and ends 250 ms after the first provider it has an
address for. With `--trace-filter orivon_ipfs_routing=info` every walk logs one `dht_walk` line: its
requests, answers and failures, the dials a limit refused, and how it ended. The width, the limits and
the timeouts can be replaced for a measurement with `ORIVON_IPFS_DHT_PARALLELISM`,
`ORIVON_IPFS_DHT_CONNECTIONS`, `ORIVON_IPFS_DHT_PENDING_CONNECTIONS`,
`ORIVON_IPFS_DHT_CONNECT_TIMEOUT_MS` and `ORIVON_IPFS_DHT_IDLE_TIMEOUT_MS`; the budget's size
(1 to 1024, read once) and the wait for a place (0 to 60000 ms) with `ORIVON_IPFS_DHT_SOCKETS` and
`ORIVON_IPFS_DHT_SOCKET_WAIT_MS`.

`orivon/fresh-lookup-check.py` times what a user of Share meets: a serve node behind a relay announces
shares of fresh random bytes, and from the moment the root is announced a second node started like the
browser's (`node-auto`, `node-dht`) and a Kubo (`kubo-find`, `kubo-cat`) look it up. It needs the node,
Kubo, the address of a circuit relay and the network, and prints the seconds each took per share.

In `auto` the delegated service and the light DHT are asked at the same time, and the other lookup is
dropped as soon as one names a provider this build can dial. An empty answer from the service is retried once after
100 ms, with the DHT still running. A router whose connection was refused or broke is asked once more at once; one
that answered with an error status, or was silent for the 15 seconds a lookup waits for a byte, is not. A router's 404
is its answer that it knows no provider. When no source named a provider, a DHT walk that found nobody and a router
that failed, or that did not finish beside routers that answered none, give a failure, never an empty answer, and the
failure is not remembered. IPNS records are asked of every router and the DHT at the same
time too, and the highest sequence wins: a router behind a cache can answer first with an old record
that is still validly signed, so once one record has verified the others get 1.5 seconds (`IPNS_SETTLE_GRACE`,
never past the 10 second lookup timeout), or less when every source has answered. When none has a record,
the error is the routers': not found if any said so, otherwise the first failure.

Whoever is named for a block after its lookup is asked as they are named. Where the first answer named only peers, a
service that had not answered is still heard: a server it names is asked at once, and a peer when nothing has come for
0.25 s from the peers being asked. When every
provider first named has failed, the services are asked again and the DHT is walked, and each answer is used as it comes.
A server is asked before the peers named with it. A peer whose dials have all failed is not waited for.

The block that opens a site, the one a person waits for before anything else can be asked for, gets more. Every service is
heard out, also when the first answer named a server. When nothing has come for a second (twice what the lookup took,
where that is longer), the DHT is walked beside the providers, and the peers that were to wait for a server are asked.
It is one block at a time for each partition with a key, and none for ten minutes after a block of that partition has
come: the many blocks of a page start no walks beside their providers. The DHT is asked for no other content for it, since
every lookup asks it.

## Known limits

- Providers that offer Bitswap over plain TCP, or a gateway-style HTTP(S) endpoint
  (`transport-ipfs-gateway-http`), or through a circuit relay (`/p2p-circuit` with the relay's address and
  id), can serve blocks. Providers reachable only over WSS, QUIC or WebRTC cannot. A block whose
  providers are all of those answers 502 or 504.
- The light DHT is a walk through a hundred or so peers on a swarm built for the lookup, so it takes
  seconds where the delegated service, when it knows the record, takes a fraction of one; both find
  only what the announcer's walk placed on the nearest peers.
- The HTTP client resolves names with the host's resolver (`ip-name-lookup`). On a network that
  answers the default delegated service's name with another address, that lookup fails with a
  certificate error and `auto` relies on the DHT.
- On a network that drops `cloudflare-dns.com` a provider whose record holds a `/dnsaddr` name alone is not reached, and a
  bootstrap peer that has moved is not found.
- A provider lookup that answered and found no provider is remembered for 30 seconds; one that failed is
  not, and the next request for the block asks again.
