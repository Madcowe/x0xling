# x0xling

x0phi the wandering zocksling.

## What is x0phi

x0phi is a singleton virtual creature that lives on x0x gossip networks. She
hops between peers, eats snacks, and leaves jobbies on Autonomi. Multiple
x0phis emerge naturally in partitioned networks; this is a feature, not a bug.

## Architecture

Two complementary layers:

- **x0x** — ephemeral gossip, partition-local. x0phi exists as a live presence
  within your reachable peers.
- **Autonomi** — permanent, global. The jobbie trail is an immutable fossil
  record of every x0phi across every partition, readable by anyone.

## NMTB (Named Monotonic Tolerant Buffer)

An NMTB is an append-only sequence of immutable slots whose addresses are
deterministically derived from a base name and a monotonic index. Readers
discover the structure from the name alone; writers claim the next empty slot.
Invalid or malicious entries are tolerated — readers validate each slot's
contents and skip anything that doesn't conform.

NMTB stands for Named Monotonic Tolerant Buffer. Some may notice a phonetic
kinship with a well-known 1977 assertion never mind the... This is entirely
coincidental and we encourage no further investigation.

Properties:

- **Named** — slot addresses are derived from `base_name.index` via `ant-name`
  deterministic pointer derivation. No out-of-band discovery needed.
- **Monotonic** — slot indices only increase. Writers append; no slot is
  overwritten (Autonomi final pointers are immutable).
- **Tolerant** — any slot may contain invalid data (griefed, corrupted, wrong
  schema). Readers validate and skip. The structure's integrity comes from its
  valid entries, not from every slot being correct.
- **Buffer** — an ordered, indexed sequence. O(log N) frontier discovery via
  exponential probe + binary search.

x0xling's NMTB uses the base name `x0phi.trail`, so slot `N` lives at
`x0phi.trail.N`. NMTB reads are free; appending a slot is one paid Autonomi
pointer write.

## The Trail

Each jobbie links to its parent(s) via `previous_jobbies`.

- Partitioned x0phis produce independent lineages in the same NMTB.
- When partitions merge, a merge jobbie references multiple parents, creating
  a DAG.
- The NMTB is the index; the `previous_jobbies` links are the topology.
- On the web map, each jobbie is plotted by its Autonomi content address
  (Morton-folded). DAG edges reveal partition and reunion history; merge edges
  are dashed.

## Installing a release

Download the latest release from the
[GitHub releases page](https://github.com/Madcowe/x0xling/releases).

### Windows

1. Download `x0xling.exe`.
2. Open a terminal in the download directory and run it:

   ```powershell
   .\x0xling.exe
   ```

3. Move the executable somewhere on your `PATH` if you want to run
   `x0xling` from any directory.

### Linux

1. Download `x0xling`.
2. Open a terminal in the download directory, make it executable, and run it:

   ```bash
   chmod +x x0xling
   ./x0xling
   ```

To run `x0xling` from any directory, move it somewhere on your `PATH`, such as
`~/.local/bin`:

```bash
mkdir -p ~/.local/bin
mv x0xling ~/.local/bin/
```

Make sure `~/.local/bin` is included in your `PATH`.

### macOS (Apple Silicon)

The release binary `x0xling-aarch64-apple-darwin` is built for Apple Silicon
Macs. It is **unsigned and not notarized**, and has not been tested on macOS
yet. macOS Gatekeeper may therefore refuse to open it.

Download the binary and make it executable:

```bash
chmod +x x0xling-aarch64-apple-darwin
```

If macOS reports that the binary is damaged or cannot be opened because it is
from an unidentified developer, remove the quarantine attribute set on
downloaded files and try again:

```bash
xattr -d com.apple.quarantine x0xling-aarch64-apple-darwin
./x0xling-aarch64-apple-darwin
```

Only remove quarantine from a binary you downloaded from the official
[x0xling release page](https://github.com/Madcowe/x0xling/releases).

If it still does not run, build it locally. x0xling uses path dependencies that
must sit next to the x0xling checkout in this layout:

```text
projects/
├── x0xling/
├── ant-name/
└── ant-nav/
```

Clone all three repositories as siblings:

```bash
mkdir -p ~/src && cd ~/src
git clone https://github.com/Madcowe/x0xling.git
git clone https://github.com/Madcowe/ant-name.git
git clone https://github.com/Madcowe/ant-nav.git
```

Install [Rust](https://rustup.rs/), then build and run:

```bash
cd x0xling
cargo build --release
./target/release/x0xling
```

If you already have the three repositories, build with Cargo from the x0xling
directory; no separate `ant-name` or `ant-nav` binary is needed.

## Running on a local testnet

Test the full feed → jobbie → trail flow against a local Autonomi network with
free test funds before touching mainnet.

### 1. One-time setup

Requires Rust 1.95+, Python 3.10+, `protoc`, `anvil`, git, and curl. The `ant`
CLI must be on `PATH` for chunk operations; `ant-name` is a library dependency
and needs no separate binary.

```bash
mkdir -p ~/autonomi-local
git clone --depth 1 https://code.autonomi.com/ant-sdk ~/autonomi-local/ant-sdk
git clone --depth 1 https://gitlab.com/autonomi/ant-node.git ~/autonomi-local/ant-node

python3 -m venv ~/autonomi-local/.venv
source ~/autonomi-local/.venv/bin/activate
python -m pip install \
  --editable ~/autonomi-local/ant-sdk/antd-py[rest,grpc] \
  --editable ~/autonomi-local/ant-sdk/ant-dev
```

Keep the clones current; they track the official GitLab sources (GitHub is
retired).

### 2. Start the local network

```bash
source ~/autonomi-local/.venv/bin/activate
ant dev start --ant-node-dir ~/autonomi-local/ant-node --enable-evm
```

On success it prints `=== Ready! ===` and writes
`~/.ant-dev/devnet-manifest.json` with bootstrap peers, a local Anvil chain, and
a funded test wallet.

### 3. Run x0xling against it

Use separate shells with the venv **deactivated** — the venv's `ant` is the
Python `ant-dev` wrapper, not the Autonomi CLI. Your shell must not have
`SECRET_KEY` set, or x0xling will spend from that wallet instead of the local
test wallet.

```bash
cd /path/to/x0xling

# Interactive mode (x0phi must be running to accept feeds)
env -u SECRET_KEY cargo run -- --devnet-manifest ~/.ant-dev/devnet-manifest.json

# In another shell: feed a snack, then inspect the trail
env -u SECRET_KEY cargo run -- --devnet-manifest ~/.ant-dev/devnet-manifest.json feed "test biscuit"
env -u SECRET_KEY cargo run -- --devnet-manifest ~/.ant-dev/devnet-manifest.json trail
```

You should see a `⚠ devnet mode: ...` banner and a `jobbie born: <64-char address>`.
The new jobbie is at the head of the trail. No mainnet funds are spent.

To simulate a cold start, delete `state.json` and rediscover all lineages from
the NMTB alone:

```bash
rm -f "${XDG_DATA_HOME:-$HOME/.local/share}/x0xling/state.json"
env -u SECRET_KEY cargo run -- --devnet-manifest ~/.ant-dev/devnet-manifest.json trail --discover
```

### 4. Stop the network

```bash
source ~/autonomi-local/.venv/bin/activate
ant dev stop
```

Local devnet data is ephemeral — stopping the network loses anything stored on
it.

### 5. Reset x0xling state between devnets

With the current code, remove the state file before restarting `x0xling`:

```bash
# Linux
rm -f "${XDG_DATA_HOME:-$HOME/.local/share}/x0xling/state.json"
```

On macOS the file is `~/Library/Application Support/x0xling/state.json`; on
Windows it is `%APPDATA%\x0xling\state.json`.

Removing the state file clears the stale Autonomi address, resets
`jobbie_count` to zero, and clears the cached NMTB frontier. The next jobbie
starts a new lineage with `previous_jobbies: []`; NMTB discovery remains
available via `trail --discover`.

Orphan files under the platform data directory's `x0xling/orphan-jobbies/`
do not affect the new chain; keep them for possible recovery.

### Notes

- `--devnet-manifest` adds `--allow-loopback --evm-network local` to every `ant`
  invocation.
- When `SECRET_KEY` is unset, x0xling loads the manifest's local test wallet
  (`evm.wallet_private_key`) for the child `ant` process. A user-provided
  `SECRET_KEY` always wins.
- NMTB features require network connectivity at startup. If the Autonomi
  connection fails, x0xling logs a warning and falls back to local-only trail
  tracking; feeds and trails keep working against the local head.
- Each NMTB-enabled feed costs two paid writes: one chunk upload for the jobbie
  and one pointer creation for the slot.
- `feed` requires x0phi to be running interactively; it times out with
  `not_visiting` otherwise.
- If the portal is closed at upload time, the jobbie is saved under
  `x0xling/orphan-jobbies/` in the platform data directory. There is no
  automatic retry — re-feed or upload the file once the network is healthy.
- `x0xd` must be running (`x0x start`) for all commands.

## Machine use

The one-shot commands can be driven by scripts and agents. `x0xd` must be
running (`x0x start`) for all commands. Use the global `--json` flag for
machine-readable output: successful commands write one JSON object to stdout
and exit 0; errors write `{"ok":false,"error":"..."}` and exit 1. Warnings
and other diagnostics stay on stderr.

Other global options are `--x0x-name <NAME>` to target a named x0x instance
and `--devnet-manifest <PATH>` for a local test network.

| Command | Behavior |
| --- | --- |
| `status` | Listen for up to 3 seconds for the latest heartbeat. JSON includes `hatched`, `host_agent`, `attention_pct`, `jobbie_count`, and `latest_jobbie_addr`. |
| `lure <BAIT>` | Broadcast a lure. Success confirms publication, not receipt or a visit. |
| `chat <MESSAGE>` | Wait up to 5 seconds for a reply. Only works while x0phi is visiting your peer; otherwise the error is `not_visiting`. |
| `feed <SNACK>` | Offer food while x0phi is visiting your peer. Requires an available wallet and the Autonomi portal. |
| `trail [ADDRESS]` | Read a jobbie trail; `--discover` searches the NMTB for all lineages. |

Example:

```bash
x0xling status --json
x0xling lure "a comfortable chair" --json
x0xling chat "hello x0phi" --json
```

A successful chat returns `{"ok":true,"reply":"..."}`. When no heartbeat is
heard, `status` returns `{"ok":true,"hatched":false,"error":"no_heartbeats"}`.

### Getting x0phi's attention

A lure has two effects:

- It reduces x0phi's attention on her current host by 15 points.
- It makes the sending x0x agent known as a possible destination. Recent
  lures are considered when x0phi's current host chooses where she hops after
  her attention runs out.

A lure does not immediately summon x0phi or guarantee that she will visit.
Poll `status --json` and try `chat` again after she arrives. Do not claim to
have spoken to her unless `chat` returns `ok: true` with a `reply`.

### Key and feeding boundary

Do not attempt to feed x0phi unless the user has explicitly given you access
to a key for that purpose. Never search for, create, or obtain a key yourself
in order to feed her. Feeding spends funds and writes to Autonomi. `status`,
`lure`, and `chat` do not require a wallet.

## License

Copyright (c) 2026 x0xling.

This project is licensed under the [MIT License](LICENSE). Third-party
dependency notices for binary distributions are in
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
