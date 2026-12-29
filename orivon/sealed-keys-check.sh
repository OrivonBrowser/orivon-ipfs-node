#!/usr/bin/env bash
# Checks that a node started with --publish keeps its keys sealed, end to end, on a scratch data
# directory and no network service: a relay address that is public in form only (nothing answers)
# and a bootstrap list that points at a closed local port.
#
#   MODE=native NODE_BIN=<path to orivon-ipfs-gateway>  orivon/sealed-keys-check.sh
#   MODE=wasm   WASMTIME=<wasmtime> WASM=dist/ipfs-node.wasm  orivon/sealed-keys-check.sh
#
# What it shows:
#   1. --publish without --key-secret or --keys-in-memory does not start, and says why.
#   2. A key made under --key-secret survives a stop and a start with the same secret (same name).
#   3. A start with another secret is `locked`: every /orivon/ipns/* route answers 503, and keys.db is
#      byte for byte what it was.
#   4. Deleting blocks.db and its -wal, -shm and -journal (what "Clear cached data" removes) leaves the
#      key: the same name comes back.
#   5. --keys-in-memory creates no keys.db.
#   6. Plain keys planted in blocks.db as an earlier node kept them are sealed into keys.db at start, and
#      the plain bytes are found in no file afterwards, the journal included (they are found before).
#   7. The secret is in no log line.
#
# Needs curl and python3 (with its sqlite3 module); the move in step 6 also needs openssl to make Ed25519
# keys, and is skipped without it. Everything lives under a scratch directory that is removed at the end.
set -u
MODE=${MODE:-native}
SCRATCH=${SCRATCH:-$(mktemp -d "${TMPDIR:-/tmp}/sealed-keys-check.XXXXXX")}
SECRET=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
OTHER_SECRET=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
RELAY=/ip4/93.184.216.34/tcp/4001/p2p/12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP
BOOTSTRAP=/ip4/127.0.0.1/tcp/9/p2p/12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP
NODE_PID=""
FAILED=0

say() { printf '%s\n' "$*"; }
ok() { say "ok   $*"; }
bad() { say "FAIL $*"; FAILED=1; }
expect() { # expect <description> <expected> <actual>
  if [ "$2" = "$3" ]; then ok "$1 ($3)"; else bad "$1: expected '$2', got '$3'"; fi
}
cleanup() {
  [ -n "$NODE_PID" ] && kill "$NODE_PID" 2>/dev/null
  wait 2>/dev/null
  [ -z "${KEEP:-}" ] && rm -rf "$SCRATCH"
}
trap cleanup EXIT
mkdir -p "$SCRATCH"

case "$MODE" in
  native) LAUNCH=("${NODE_BIN:?set NODE_BIN}") ;;
  wasm) LAUNCH=("${WASMTIME:-wasmtime}" run -S inherit-network=y -S allow-ip-name-lookup=y -S tcp=y -S udp=y); : "${WASM:?set WASM}" ;;
  *) say "MODE must be native or wasm"; exit 2 ;;
esac

free_port() { python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])'; }
json_get() { python3 -c 'import json,sys; d=json.load(sys.stdin)
for k in sys.argv[1:]: d=d[int(k)] if isinstance(d,list) else d[k]
print(d if isinstance(d,str) else json.dumps(d))' "$@"; }

# start_node <data dir> <extra node arguments...>: runs the node on that directory and waits for it.
# Sets NODE_PID, API and LOG. A node that exits before it answers leaves NODE_PID empty.
start_node() {
  local data=$1; shift
  LOCK="$data/blocks.db.lock"
  local db="$data/blocks.db" full=("${LAUNCH[@]}")
  if [ "$MODE" = wasm ]; then full+=(--dir "$data"::/data "$WASM"); db=/data/blocks.db; fi
  PORT=$(free_port); API="http://127.0.0.1:$PORT"
  LOG="$SCRATCH/node-$((++RUN)).log"
  "${full[@]}" --addr "127.0.0.1:$PORT" --db "$db" --online --routing-mode light-dht \
    --keep --publish --relay "$RELAY" --test-bootstrap "$BOOTSTRAP" "$@" >"$LOG" 2>&1 &
  NODE_PID=$!
  for _ in $(seq 1 240); do
    [ "$(curl -s -o /dev/null -w '%{http_code}' "$API/health")" = 200 ] && return 0
    kill -0 "$NODE_PID" 2>/dev/null || { NODE_PID=""; return 1; }
    sleep 0.5
  done
  return 1
}
stop_node() { # SIGTERM: the node closes nothing, as when the host stops it, and the host then removes its lock directory
  [ -n "$NODE_PID" ] && { kill "$NODE_PID" 2>/dev/null; wait "$NODE_PID" 2>/dev/null; NODE_PID=""; }
  rmdir "$LOCK" 2>/dev/null
}
RUN=0

KEYS_H=(-H "x-orivon-keys: scope-one")
make_key() { curl -s -X POST "${KEYS_H[@]}" -d "{\"label\":\"$1\"}" "$API/orivon/ipns/keys"; }
publishing() { curl -s "$API/orivon/publishing"; }
sha() { sha256sum "$1" | cut -d' ' -f1; }
# count_in <needle hex> <file>...: how many of the files hold those bytes
count_in() {
  python3 - "$@" <<'PY'
import sys
needle = bytes.fromhex(sys.argv[1])
n = 0
for path in sys.argv[2:]:
    try:
        data = open(path, "rb").read()
    except OSError:
        continue
    if needle in data:
        n += 1
print(n)
PY
}
# A libp2p protobuf Ed25519 keypair starts with these four bytes; no sealed value or WAL page of keys.db has them.
PLAIN_HEADER=08011240

########################################################################################
say "== 1. no way to keep the keys: the node does not start"
DATA="$SCRATCH/refused"; mkdir -p "$DATA"
if start_node "$DATA"; then bad "a --publish node without --key-secret or --keys-in-memory started"; stop_node
else
  ok "it exits instead of starting"
  grep -q -- "--key-secret" "$LOG" && grep -q -- "--keys-in-memory" "$LOG" && ok "and the message names both flags" || bad "the message does not name both flags: $(head -3 "$LOG")"
fi
[ ! -e "$DATA/keys.db" ] && ok "no keys.db was made" || bad "keys.db exists"
if start_node "$DATA" --key-secret abcdef; then bad "a short --key-secret started"; stop_node
else
  grep -q abcdef "$LOG" && bad "the refused secret is in the log" || ok "a short secret is refused and not echoed"
fi

########################################################################################
say "== 2. a key survives a stop, with the same secret"
DATA="$SCRATCH/sealed"; mkdir -p "$DATA"
start_node "$DATA" --key-secret "$SECRET" || { bad "the node did not start: $(tail -5 "$LOG")"; exit 1; }
features=$(curl -s -D - -o /dev/null "$API/health" | tr -d '\r' | awk -F': ' 'tolower($1)=="x-orivon-node-features"{print $2}')
expect "features" "add,pin,car,provide,ipns,sealed-keys,providers,ipns-put,addresses,ipns-not-found-checked,ipns-put-once,ipns-put-background,ipns-lifetime,ipns-publish-background" "$features"
expect "keys mode" sealed "$(publishing | json_get keys)"
NAME=$(make_key site | json_get name)
case "$NAME" in k51*) ok "a key was made ($NAME)" ;; *) bad "no name: $NAME" ;; esac
expect "the same label gives the same key" "$NAME" "$(make_key site | json_get name)"
[ -s "$DATA/keys.db" ] && ok "keys.db exists" || bad "no keys.db"
expect "no plain keypair header in keys.db or its journal" 0 "$(count_in $PLAIN_HEADER "$DATA/keys.db" "$DATA/keys.db-wal")"
stop_node
start_node "$DATA" --key-secret "$SECRET" || bad "the node did not start again"
expect "the same name after a restart" "$NAME" "$(make_key site | json_get name)"
expect "and the list holds it" "$NAME" "$(curl -s "${KEYS_H[@]}" "$API/orivon/ipns/keys" | json_get keys 0 name)"
stop_node

########################################################################################
say "== 3. another secret: locked, and keys.db is left as it was"
BEFORE=$(sha "$DATA/keys.db")
ls "$DATA" | sort > "$SCRATCH/files-before"
start_node "$DATA" --key-secret "$OTHER_SECRET" || bad "the node did not start with another secret: $(tail -5 "$LOG")"
expect "keys mode" locked "$(publishing | json_get keys)"
expect "a key route answers 503" 503 "$(curl -s -o /dev/null -w '%{http_code}' -X POST "${KEYS_H[@]}" -d '{"label":"other"}' "$API/orivon/ipns/keys")"
expect "with the reason" '{"error":"keys-locked"}' "$(curl -s "${KEYS_H[@]}" "$API/orivon/ipns/keys")"
expect "provided still works" 200 "$(curl -s -o /dev/null -w '%{http_code}' -H 'x-orivon-partition: p1' "$API/orivon/provided")"
stop_node
expect "keys.db is byte for byte what it was" "$BEFORE" "$(sha "$DATA/keys.db")"
start_node "$DATA" --key-secret "$SECRET" || bad "the node did not start with the right secret again"
expect "the right secret still finds the key" "$NAME" "$(make_key site | json_get name)"
stop_node

########################################################################################
say "== 4. clearing the cache deletes no key"
rm -f "$DATA/blocks.db" "$DATA/blocks.db-wal" "$DATA/blocks.db-shm" "$DATA/blocks.db-journal"
start_node "$DATA" --key-secret "$SECRET" || bad "the node did not start after the cache was cleared"
expect "the same name" "$NAME" "$(make_key site | json_get name)"
stop_node

########################################################################################
say "== 5. keys in memory touch no file"
DATA="$SCRATCH/memory"; mkdir -p "$DATA"
start_node "$DATA" --keys-in-memory || bad "the node did not start: $(tail -5 "$LOG")"
expect "keys mode" memory "$(publishing | json_get keys)"
case "$(make_key site | json_get name)" in k51*) ok "a key is made" ;; *) bad "no key made" ;; esac
stop_node
[ ! -e "$DATA/keys.db" ] && ok "no keys.db was made" || bad "keys.db exists"

########################################################################################
say "== 6. plain keys of an earlier node are sealed, and the plain bytes are gone"
if ! command -v openssl >/dev/null 2>&1; then
  say "skip no openssl: the move is not checked here (the unit tests of orivon-ipfs-store cover it)"
else
  DATA="$SCRATCH/legacy"; mkdir -p "$DATA"
  openssl genpkey -algorithm ed25519 -outform DER -out "$SCRATCH/k.der" 2>/dev/null
  openssl pkey -in "$SCRATCH/k.der" -inform DER -pubout -outform DER -out "$SCRATCH/k.pub" 2>/dev/null
  eval "$(python3 - "$SCRATCH/k.der" "$SCRATCH/k.pub" "$DATA/blocks.db" <<'PY'
import sqlite3, sys
der, pub = open(sys.argv[1], "rb").read(), open(sys.argv[2], "rb").read()
seed, public = der[-32:], pub[-32:]
plain = bytes([8, 1, 0x12, 0x40]) + seed + public
alphabet = "0123456789abcdefghijklmnopqrstuvwxyz"
number = int.from_bytes(bytes([1, 0x72, 0, 0x24, 8, 1, 0x12, 0x20]) + public, "big")
name = ""
while number:
    number, digit = divmod(number, 36)
    name = alphabet[digit] + name
# No WAL: the build for WASI has none, and a database in WAL mode does not open there.
conn = sqlite3.connect(sys.argv[3])
conn.execute("CREATE TABLE node_identity (id INTEGER PRIMARY KEY CHECK (id = 1), keypair BLOB NOT NULL)")
conn.execute("""CREATE TABLE ipns_keys (partition TEXT NOT NULL, label TEXT NOT NULL, keypair BLOB NOT NULL,
  created_at INTEGER NOT NULL, value TEXT, sequence INTEGER, valid_until INTEGER, made_at INTEGER, record BLOB,
  PRIMARY KEY (partition, label)) WITHOUT ROWID""")
conn.execute("INSERT INTO node_identity VALUES (1, ?)", (plain,))
conn.execute("INSERT INTO ipns_keys(partition, label, keypair, created_at) VALUES ('scope-one', 'old', ?, 1000)", (plain,))
conn.commit()
conn.close()
print("PLAIN_SEED=%s LEGACY_NAME=k%s" % (seed.hex(), name))
PY
)"
  expect "the plain key is in blocks.db before the move" 1 "$(count_in "$PLAIN_SEED" "$DATA/blocks.db" "$DATA/blocks.db-wal")"
  start_node "$DATA" --key-secret "$SECRET" || bad "the node did not start on a database with plain keys: $(tail -5 "$LOG")"
  expect "plainLeft" false "$(publishing | json_get plainLeft)"
  expect "the moved key keeps its name" "$LEGACY_NAME" "$(curl -s "${KEYS_H[@]}" "$API/orivon/ipns/keys" | json_get keys 0 name)"
  expect "the plain seed is in no file while the node runs" 0 "$(count_in "$PLAIN_SEED" "$DATA"/*)"
  stop_node
  expect "nor after it stops" 0 "$(count_in "$PLAIN_SEED" "$DATA"/*)"
  tables=$(python3 -c 'import sqlite3,sys; print(",".join(r[0] for r in sqlite3.connect(sys.argv[1]).execute("select name from sqlite_master where name in (\"node_identity\",\"ipns_keys\")")))' "$DATA/blocks.db")
  expect "the tables of plain keys are gone from blocks.db" "" "$tables"
  start_node "$DATA" --key-secret "$SECRET" || bad "the node did not start again"
  expect "a second start has nothing to move and the name stands" "$LEGACY_NAME" "$(curl -s "${KEYS_H[@]}" "$API/orivon/ipns/keys" | json_get keys 0 name)"
  stop_node
fi

########################################################################################
say "== 7. the secret is in no log"
if grep -l -e "$SECRET" -e "$OTHER_SECRET" "$SCRATCH"/node-*.log >/dev/null 2>&1; then bad "a secret is in a log"; else ok "no log holds a secret"; fi

if [ "$FAILED" = 0 ]; then say "sealed-keys-check ($MODE): all passed"; else say "sealed-keys-check ($MODE): FAILED (logs: $SCRATCH, rerun with KEEP=1)"; fi
exit "$FAILED"
