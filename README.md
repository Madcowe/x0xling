# x0xling

x0phi the wandering zocksling.

## Running on a local testnet

Test the full feed → jobbie → trail flow against a local Autonomi network with
free test funds before touching mainnet.

### 1. One-time setup

Requires Rust 1.95+, Python 3.10+, `protoc`, `anvil`, git, and curl.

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

You should see a `⚠ devnet mode: ...` banner, a `jobbie born: <64-char address>`,
and the new jobbie at the head of the trail. No mainnet funds are spent.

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

Removing the state file clears the stale Autonomi address and resets
`jobbie_count` to zero, so the next jobbie starts a new chain with
`previous_jobbie: null`.

Orphan files under the platform data directory's `x0xling/orphan-jobbies/`
do not affect the new chain; keep them for possible recovery. A test-specific
`X0XLING_DATA_DIR` override could give every test run fresh storage
automatically, but that override is not implemented yet.

### Notes

- `--devnet-manifest` adds `--allow-loopback --evm-network local` to every `ant`
  invocation.
- When `SECRET_KEY` is unset, x0xling loads the manifest's local test wallet
  (`evm.wallet_private_key`) for the child `ant` process. A user-provided
  `SECRET_KEY` always wins.
- `feed` requires x0phi to be running interactively; it times out with
  `not_visiting` otherwise.
- If the portal is closed at upload time, the jobbie is saved under
  `x0xling/orphan-jobbies/` in the platform data directory. There is no
  automatic retry — re-feed or upload the file once the network is healthy.
- `x0xd` must be running (`x0x start`) for all commands.
