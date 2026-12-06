# Set up RKS Brain for a project

**For the person handing this to an agent:** Open the target project in your agent and give it this instruction:

> Follow `AGENT-SETUP.md` on the `main` branch of `staack/rks-brain`. Set up RKS Brain for this project and the client I'm using. Reuse my project store if one already exists. Verify that the client can read from it and report the result.

Name any additional clients you want connected to the same store. An agent with GitHub CLI access can retrieve this guide with `gh api -H 'Accept: application/vnd.github.raw+json' 'repos/staack/rks-brain/contents/AGENT-SETUP.md?ref=main'`.

## 1. Identify the project, client and store

Run the steps on the machine that will launch the MCP process. Start in the user's target project. Inspect its existing RKS instructions and the requested clients' MCP registrations for an existing launcher, store and project name. Reuse matching settings. If two configurations point at different populated stores and the intended one is unclear, ask which to use. Keep existing provider and model settings, including Qwen.

The commands below use a POSIX shell. Use one shell for the blocks. If your execution tool starts a new shell per call, restore the step 1 variables before each block. Set `RKS_PROJECT` to the existing Brain project name or choose a short lowercase identifier for a new project (letters, digits, hyphens or underscores, starting with a letter or digit, up to 64 characters). Use a distinct identifier for unrelated projects. Set `RKS_STORE` to the absolute path of the existing store if one was found.

```sh
set -eu
umask 077
: "${RKS_PROJECT:?Set RKS_PROJECT to the project identifier first}"
project_dir=$(pwd -P)
slug=$RKS_PROJECT
server="rks-$slug"
store=${RKS_STORE:-"$HOME/.local/share/rks/stores/$slug"}
install_dir=${RKS_INSTALL_DIR:-"$HOME/.local/share/rks-brain/v0.1.0"}
launcher="$install_dir/rks-brain"
```

If an existing registration already works, use its actual launcher, arguments and server name and continue at step 4. A custom launcher may already supply the store and author arguments.

## 2. Install the verified release

Check `python3 --version` (3.9+), `uname -sm` and, on Linux, `getconf GNU_LIBC_VERSION`. Choose `binary` for Linux x86-64 with glibc 2.39 or later. Choose `source` on macOS or on compatible Linux systems requiring a local build. The source build needs Cargo, a recent stable Rust toolchain and a C compiler. Native Windows setup is outside this guide. For WSL, run both RKS and the client inside Linux.

For a fresh installation, set `RKS_BUILD` to the chosen value and run the block below. Use an authenticated GitHub CLI with read access to the repository. If you already have the corresponding official archive, set `RKS_ARCHIVE` to its absolute path to skip the download. The hashes below are for the **v0.1.0 release assets**. If the versioned install directory already exists, check its provenance and run its smoke test. Preserve a partial or unrelated directory and use a fresh destination for a retry.

```sh
case "${RKS_BUILD:?Set to binary or source}" in
  binary) asset=rks-brain-0.1.0-linux-x86_64.tar.gz
          digest=f4ae316eec693b38644a08496159e421b3dbe6373ebb93fa8717ff674baa1db0 ;;
  source) asset=rks-brain-0.1.0-source.tar.gz
          digest=d31d2815445b7223b202687854e6714b61f196a17ee29df3da98ce854ef17f25 ;;
  *) exit 1 ;;
esac
archive=${RKS_ARCHIVE:-}
if [ -z "$archive" ]; then
  download_dir=$(mktemp -d)
  archive="$download_dir/$asset"
  gh release download v0.1.0 --repo staack/rks-brain --pattern "$asset" --output "$archive"
fi
python3 - "$archive" "$digest" <<'PY'
import hashlib, pathlib, sys
if hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest() != sys.argv[2]:
    sys.exit("Release checksum mismatch")
PY
mkdir -p "$(dirname "$install_dir")"
mkdir "$install_dir"
tar -xzf "$archive" --strip-components=1 -C "$install_dir"
if [ "$RKS_BUILD" = source ]; then
  (cd "$install_dir" && cargo build --release --locked --target-dir target)
fi
python3 "$install_dir/tests/smoke.py"
```

The smoke test uses disposable stores and exercises discovery, cross-client reads, revision checks and backup/restore. A passing result verifies the installation. The user's client connection is checked separately below.

## 3. Initialize or reuse the store

Choose a private location outside version control. The launcher expects `rks.db` and `notes/` under the same directory. If an existing registration uses a different layout, preserve its working command.

```sh
if [ -f "$store/rks.db" ] && [ -d "$store/notes" ]; then
  printf 'Using existing store: %s\n' "$store"
elif [ -e "$store" ] || [ -L "$store" ]; then
  printf 'Existing path is not a complete RKS store: %s\n' "$store" >&2
  exit 1
else
  "$launcher" init "$store"
fi
```

## 4. Register the requested clients

Run from `"$project_dir"`. Use project scope by default. Inspect existing entries first. Skip an identical entry. If a name belongs to a different store, use a distinct name for the new registration and record it. Preserve unrelated settings. Treat absolute paths in local client configuration as machine-specific and keep them out of shared commits.

**Pi** (native MCP in Pi 1.6.1). Register with `pi mcp add "$server" --local -- "$launcher" serve "$store" --client pi`. Check `pi mcp list` for the connected server and its tools.

**Claude Code.** Register with `claude mcp add --scope local --transport stdio "$server" -- "$launcher" serve "$store" --client claude`. Run `claude mcp get "$server"` and check for `Connected`.

**Codex CLI.** Merge a project entry into `.codex/config.toml`. The following command prints the TOML with paths correctly quoted. Create the file if missing. Add the table only once.

```sh
: "${server:?Restore step 1 variables}" "${launcher:?Restore step 1 variables}" "${store:?Restore step 1 variables}"
python3 - "$server" "$launcher" "$store" <<'PY'
import json, sys
name, launcher, store = sys.argv[1:]
print("[mcp_servers." + json.dumps(name, ensure_ascii=False) + "]")
print("command = " + json.dumps(launcher, ensure_ascii=False))
print("args = " + json.dumps(["serve", store, "--client", "codex"], ensure_ascii=False))
PY
```

From the project, run `codex mcp get "$server"` to inspect the effective command. Start a fresh Codex session and inspect `/mcp` for the live tools. Pi and Codex may skip project-local config until the user trusts that project. Honor the client's trust prompt. A configuration listing alone establishes only that the entry exists.

## 5. Verify and hand off

1. In each requested client, reload the MCP tools or start a fresh session in the same project. Through the registered server, call `brain_list` with `{"view":"notes","prefix":"Brain/<slug>","limit":1}`, replacing `<slug>`. A successful response with zero notes is valid. If there is a known project note, use `brain_read` on its exact path to confirm the intended store. Keep private note bodies out of the handoff.
2. Add or reconcile one short instruction in the target project's `AGENTS.md` for Pi/Codex or `CLAUDE.md` for Claude Code. Use the actual names: “Use MCP server SERVER for project memory under Brain/SLUG. Recall relevant decisions, read their sources, and save durable changes with a reason and source. Read the current revision before updating a note.” Preserve existing instructions and avoid duplicating them on repeat runs.
3. Report the installed release, absolute launcher and store paths, project identifier, and configuration scope for each client. Distinguish a passed package smoke test, a connected client and a successful live tool call. If a fresh client session needs the user's interaction, report exactly which check remains and give the single command or prompt to finish it.
