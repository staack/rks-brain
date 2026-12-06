use serde_json::{json, Value};
use std::io::Write;
use std::process::{Command, Stdio};
fn run(root: &std::path::Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_rks"))
        .arg("--db")
        .arg(root.join("rks.db"))
        .arg("--vault")
        .arg(root.join("notes"))
        .arg("--json")
        .args(args)
        .output()
        .unwrap()
}
#[test]
fn cli_tables_records_and_notes() {
    let temp = tempfile::tempdir().unwrap();
    let p = temp.path();
    for args in [
        vec!["init"],
        vec![
            "table",
            "create",
            "contacts",
            "name:text:required",
            "age:integer",
        ],
        vec!["record", "add", "contacts", r#"{"name":"Riley","age":42}"#],
        vec!["record", "update", "contacts", "1", r#"{"age":43}"#],
        vec![
            "note",
            "create",
            "test.md",
            "--content",
            "# RKS\ninstant retrieval",
        ],
        vec!["search", "retrieval"],
    ] {
        let out = run(p, &args);
        assert!(
            out.status.success(),
            "{:?}: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&out.stdout).unwrap()["ok"],
            true
        );
    }
    let out = run(p, &["record", "get", "contacts", "1"]);
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stdout).unwrap()["result"]["data"]["age"],
        43
    );
    assert!(!run(p, &["record", "add", "contacts", r#"{"name":1}"#])
        .status
        .success());
}
#[test]
fn persistent_api_recovers_after_bad_request() {
    let temp = tempfile::tempdir().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_rks"))
        .arg("--db")
        .arg(temp.path().join("rks.db"))
        .arg("--vault")
        .arg(temp.path().join("notes"))
        .arg("api")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    writeln!(input, "not-json").unwrap();
    writeln!(input,"{}",json!({"version":1,"command":{"method":"note.create","params":{"path":"api.md","content":"# API"}}})).unwrap();
    writeln!(
        input,
        "{}",
        json!({"version":1,"command":{"method":"note.read","params":{"path":"api.md"}}})
    )
    .unwrap();
    drop(input);
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    let lines: Vec<Value> = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[0]["ok"], false);
    assert_eq!(lines[2]["result"]["content"], "# API");
}
