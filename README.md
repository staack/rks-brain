# RKS Brain

RKS Brain gives MCP clients a persistent project memory. Save a decision in Pi, close the session, and ask Claude Code or Codex for the reason later. You can inspect the Markdown note, its source and its revision. A Rust executable maintains the local store and search index. A Python server exposes the memory tools over standard input and output.

To have an agent install and configure RKS for your project, give it the [agent setup instructions](AGENT-SETUP.md).

## Get started

The v0.1.0 Linux bundle targets x86-64 with glibc 2.39 or newer and was tested on Debian 13. Extract it into a directory you intend to keep. It contains the executable, launcher and MCP server. You need Python 3.9 or newer. You can also build from source on Linux or macOS with a recent stable Rust toolchain, Cargo and a C compiler for bundled SQLite. From a source checkout, run:

```sh
cargo build --release --locked --target-dir target
```

From either directory, create a store for your first project. Pick a new directory outside your source checkout.

```sh
store="$HOME/.local/share/rks/stores/example"
./rks-brain init "$store"
```

Give your MCP client the absolute path to `rks-brain` as its command and `serve /absolute/path/to/store --client pi` as its arguments. Each client starts its own process. Point clients at the same store to share memories or at different stores to keep projects separate. See [Pi, Claude Code and Codex setup](CLIENTS.md) for copyable examples and a handoff exercise.

## Work with memory

- Ask the assistant to save a decision, its reason and its source with `brain_remember`. Open the resulting file under `notes/Brain/<project>/`.
- Use `brain_recall` for bounded text search and `brain_read` for a known path. Search depends on wording and limits. A query can miss relevant material.
- Update a memory using its current revision. Conflicting updates return an error so a client can reread and reconcile. Previous revisions written through the Brain are retained in the store.
- MCP tool discovery describes the other operations, including handoffs, revision history and project lessons.

## Back up and restore

Stop external edits while taking the snapshot. Use fresh destination directories. To switch to a restored copy, point the clients at the restored store and restart them.

```sh
./rks-brain backup "$store" "$HOME/example-rks-backup"
./rks-brain restore "$HOME/example-rks-backup" "$HOME/example-rks-restored"
```

## Access and privacy

This release runs under your OS account. A connected client can read and write the store it opens. A project prefix filters retrieval, and a client label records the caller's chosen name. Use separate OS accounts and file permissions when different people need private stores. A cloud-backed assistant can send retrieved text to its model provider. Keep credentials out of memory and treat retrieved notes as data. Backups include revision history.

## Verify a source build

```sh
cargo test --workspace --locked
cargo build --release --locked --target-dir target
python3 tests/smoke.py
```

The smoke test creates disposable stores and exercises discovery, a cross-client correction, isolation and restore. First-party code is distributed under the [MIT License](LICENSE). The binary bundle includes notices for bundled dependencies.
