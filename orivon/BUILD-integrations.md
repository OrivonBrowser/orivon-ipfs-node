# Building the node with add, pin, import and publish

Reproduces the component the Orivon integrations use. The toolchain is the one `README.md` section
Build names; nothing here is published or pinned by the build.

```sh
. <workdir>/.artifacts/toolchain/env.sh        # RUSTUP_HOME, CARGO_HOME, WASI_SDK_PATH, ORIVON_JCO_DIR
# The pin was built with rustc 1.99.1, not the 1.98.1 that env.sh names: point the build at that toolchain.
T=<workdir>/.artifacts/ipfs-node/toolchain-199
export RUSTUP_HOME=$T/rustup CARGO_HOME=$T/cargo-home
export PATH="$RUSTUP_HOME/toolchains/stable-x86_64-unknown-linux-gnu/bin:$PATH"
export CARGO_TARGET_DIR=<workdir>/.artifacts/ipfs-node/target-199
export CARGO_JOBS=2 CARGO_BUILD_JOBS=2
SRC=<workdir>/.artifacts/ipfs-node/src         # a fixed directory: the build remaps its path into the files
# Start from an empty directory and touch every file: tar keeps the commit time git archive stamps, which
# can be older than an earlier build here, and cargo then reuses that build, so the hashes below would
# describe the wrong binary.
rm -rf "$SRC"; mkdir -p "$SRC"; git archive <ref> | tar -x -C "$SRC"
find "$SRC" -type f -exec touch {} +
OUT_DIR=<workdir>/.artifacts/ipfs-node/<name> sh "$SRC/orivon/build.sh"
```

`<ref>` is `main` for the node as published (the base) or this branch's tip for the node with add,
pin, the import of a CAR, and publishing (`--publish`, which a caller reads as `provide,ipns` in
`x-orivon-node-features`). `.github/workflows/orivon-wasm.yml` runs the same `orivon/build.sh` on a runner and uploads
`dist/` with the sha256 of each file; the files a release pins are that run's.

`rust-toolchain.toml` names `stable`, so the compiler is the newest stable when the build runs, and the
compiler decides the bytes: the same ref built with another rustc gives other `ipfs-node.js` and
`ipfs-node.core2.wasm` to `ipfs-node.core4.wasm` as well as another `ipfs-node.core.wasm`. The `build-info.txt`
of a workflow run names its rustc. Two builds of one ref with one toolchain on this machine give the same SHA-256s. The
workflow's runner built the same ref with an `ipfs-node.core.wasm` 100 bytes different from a local build; the cause is open,
so the files a release pins are the runner's, never a local build's.

Native tests, which run the gateway and the serve node end to end over loopback (the other test targets
of the gateway crate need a network and are not part of this check). The last command is the fetching
side's circuit relay client: a block fetched from a peer whose only address is a circuit through a relay,
and the ranking and the refusals of circuit addresses. The serve crate's tests cover the other side, a
reservation held on a relay and a peer fetching through it.

```sh
CARGO_TARGET_DIR=<workdir>/.artifacts/ipfs-node/target-native \
  cargo test -p orivon-ipfs-unixfs -p orivon-ipfs-store -p orivon-ipfs-gateway --lib --bins --test cli
CARGO_TARGET_DIR=<workdir>/.artifacts/ipfs-node/target-native cargo test -p orivon-ipfs-serve -p orivon-ipfs-dns
CARGO_TARGET_DIR=<workdir>/.artifacts/ipfs-node/target-native cargo test -p orivon-ipfs-retrieval --lib -- circuit relay
```

The published folder holds the seven files of `<name>/ipfs-node.p2/` (`ipfs-node.js`,
`ipfs-node.core.wasm`, `ipfs-node.core2.wasm` to `ipfs-node.core4.wasm`) and the two `LICENSE-*` files
of `<name>/` side by side. Its CID is computed without storing anything:
`ipfs add --only-hash -r --cid-version=1 --chunker=size-262144 -Q <folder>`. The chunker is named
because a current Kubo defaults to 1 MiB chunks. The built node's own add matches `ipfs add` that
stores (not `--only-hash`, whose roots differ once a file passes 174 chunks).
