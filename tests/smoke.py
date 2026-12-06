"""Exercise the release launcher and MCP protocol using disposable project data."""
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

LAUNCHER = Path(__file__).resolve().parents[1] / "rks-brain"


def command(*args, check=True):
    return subprocess.run([LAUNCHER, *args], capture_output=True, text=True, timeout=45, check=check)


def client(store, label, tool, arguments, expect_error=False):
    messages = [
        {"id": 1, "method": "initialize", "params": {
            "protocolVersion": "2024-11-05", "capabilities": {},
            "clientInfo": {"name": "smoke", "version": "1"}}},
        {"method": "notifications/initialized"},
        {"id": 2, "method": "tools/list", "params": {}},
        {"id": 3, "method": "tools/call", "params": {"name": tool, "arguments": arguments}},
    ]
    wire = "".join(json.dumps({"jsonrpc": "2.0", **msg}) + "\n" for msg in messages)
    result = subprocess.run([LAUNCHER, "serve", store, "--client", label], input=wire,
                            capture_output=True, text=True, timeout=45, check=True)
    replies = {msg["id"]: msg["result"] for msg in map(json.loads, result.stdout.splitlines())}
    assert replies[1]["serverInfo"]["name"] == "rks-brain"
    assert {"brain_read", "brain_recall", "brain_remember"} <= {t["name"] for t in replies[2]["tools"]}
    reply = replies[3]
    assert bool(reply.get("isError")) == expect_error, reply
    return json.loads(reply["content"][0]["text"])


def main():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        store, other = root / "project one", root / "other"
        command("init", store)
        command("init", other)
        assert command("init", store, check=False).returncode != 0
        assert command("serve", root / "typo", "--client", "pi", check=False).returncode != 0
        fields = dict(project="demo", name="sign-color", title="Sign color", kind="decision",
                      status="confirmed", source="Synthetic test", content="Amber is legible in low light.",
                      request_id="create-1")
        path = "Brain/demo/sign-color.md"
        saved = client(store, "pi", "brain_remember", fields)
        query = dict(prefix="Brain/demo", query="amber", max_chars=4000)
        assert path in json.dumps(client(store, "claude", "brain_recall", query))
        original = client(store, "claude", "brain_read", dict(path=path))
        assert original["revision"] == saved["revision"] and original["provenance"]["author"] == "pi"
        update = dict(fields, expected_revision=original["revision"], content="Amber matches existing signs.",
                      request_id="update-1")
        changed = client(store, "claude", "brain_remember", update)
        client(store, "codex", "brain_remember", dict(update, request_id="stale-1",
               content="Stale edit."), expect_error=True)
        def verify(location):
            note = client(location, "codex", "brain_read", dict(path=path))
            assert note["revision"] == changed["revision"] and note["provenance"]["author"] == "claude"
            assert update["content"] in note["content"]
        verify(store)
        client(other, "pi", "brain_read", dict(path=path), expect_error=True)
        assert path not in json.dumps(client(other, "pi", "brain_recall", query))
        snapshot, restored = root / "snapshot", root / "restored"
        command("backup", store, snapshot)
        command("restore", snapshot, restored)
        verify(restored)
        assert command("restore", snapshot, restored, check=False).returncode != 0
    print("PASS: discovery, save, recall, correction, stale revision, isolation, backup and restore")


if __name__ == "__main__":
    main()
