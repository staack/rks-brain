mod tui;
use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use rks_core::record_store::{FieldSpec, FieldType};
use rks_core::{Core, Operation, Request, API_VERSION};
use serde_json::{json, Value};
use std::io::{self, BufRead, IsTerminal, Read, Write};
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    name = "rks",
    version,
    about = "RKS — keyboard-first notes and structured records"
)]
struct Cli {
    #[arg(long, global = true, default_value = "rks.db")]
    db: PathBuf,
    #[arg(long, global = true, default_value = "notes")]
    vault: PathBuf,
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Option<Command>,
}
#[derive(Subcommand)]
enum Command {
    /// Full-screen keyboard note browser.
    Tui,
    /// Initialize a database and note vault.
    Init,
    /// Snapshot notes, attachments and records to a new local directory.
    Backup { destination: PathBuf },
    /// Restore a snapshot to a new directory; never overwrites existing data.
    Restore {
        source: PathBuf,
        destination: PathBuf,
    },
    /// Index Markdown notes and remove stale entries.
    Index,
    /// Search note content.
    Search {
        query: String,
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// Keep RKS open for keyboard commands (default in a terminal).
    Shell,
    /// Versioned JSON requests, one per line on stdin.
    Api,
    #[command(subcommand)]
    Note(NoteCommand),
    #[command(subcommand)]
    Table(TableCommand),
    #[command(subcommand)]
    Record(RecordCommand),
    Events {
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
}
#[derive(Subcommand)]
enum NoteCommand {
    Trash {
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    Restore {
        id: String,
    },
    /// Find notes by title or path.
    Find {
        query: String,
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    Links {
        path: String,
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    Backlinks {
        path: String,
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    Tags {
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    List {
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long, default_value_t = 0)]
        offset: usize,
    },
    Read {
        path: String,
    },
    Create {
        path: String,
        #[arg(long)]
        content: Option<String>,
    },
    Update {
        path: String,
        #[arg(long)]
        content: Option<String>,
    },
    /// Edit in $EDITOR (an executable path), or vi.
    Edit {
        path: String,
    },
    Delete {
        path: String,
    },
}
#[derive(Subcommand)]
enum TableCommand {
    /// Example: table create contacts name:text:required age:integer
    Create {
        name: String,
        #[arg(required = true)]
        fields: Vec<String>,
    },
    List,
    Describe {
        name: String,
    },
}
#[derive(Subcommand)]
enum RecordCommand {
    Add {
        table: String,
        data: Option<String>,
    },
    /// Edit a record using prompts for its defined fields.
    Edit {
        table: String,
        id: i64,
    },
    Get {
        table: String,
        id: i64,
    },
    List {
        table: String,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long, default_value_t = 0)]
        offset: usize,
    },
    Search {
        table: String,
        query: String,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long, default_value_t = 0)]
        offset: usize,
    },
    Update {
        table: String,
        id: i64,
        patch: String,
    },
    Delete {
        table: String,
        id: i64,
    },
}
fn main() {
    let cli = Cli::parse();
    let json_mode = cli.json;
    if let Err(error) = run(cli) {
        if json_mode {
            println!("{}", failure(&error));
        } else {
            eprintln!("Error: {error:#}");
        }
        std::process::exit(1);
    }
}
fn run(cli: Cli) -> Result<()> {
    let command = cli.command.unwrap_or(if io::stdin().is_terminal() {
        Command::Shell
    } else {
        Command::Api
    });
    if let Command::Restore {
        source,
        destination,
    } = &command
    {
        display(&Core::restore(source, destination)?, cli.json);
        return Ok(());
    }
    let mut core = Core::open(&cli.db, &cli.vault)?;
    match command {
        Command::Api => api(&mut core),
        Command::Tui => {
            if cli.json {
                bail!("tui is interactive; use api or shell --json for structured output");
            }
            tui::run(&mut core)
        }
        Command::Shell => shell(&mut core, cli.json),
        command => {
            let result = execute(&mut core, command, false)?;
            display(&result, cli.json);
            Ok(())
        }
    }
}
fn success(result: Value) -> Value {
    json!({"version":API_VERSION,"ok":true,"result":result})
}
fn failure(error: &anyhow::Error) -> Value {
    json!({"version":API_VERSION,"ok":false,"error":{"code":rks_core::error_code(error),"message":format!("{error:#}")}})
}
fn api(core: &mut Core) -> Result<()> {
    let mut input = io::stdin().lock();
    loop {
        let mut line = String::new();
        // Cap a request at 16 MiB before deserializing. A malformed line cannot execute a method.
        let n = input
            .by_ref()
            .take(16 * 1024 * 1024 + 1)
            .read_line(&mut line)?;
        if n == 0 {
            break;
        }
        if n > 16 * 1024 * 1024 {
            bail!("API request exceeds 16 MiB");
        }
        let result = serde_json::from_str::<Request>(&line)
            .map_err(Into::into)
            .and_then(|r| core.request(r));
        println!(
            "{}",
            match result {
                Ok(v) => success(v),
                Err(e) => failure(&e),
            }
        );
        io::stdout().flush()?;
    }
    Ok(())
}
fn shell(core: &mut Core, json_mode: bool) -> Result<()> {
    let interactive = io::stdin().is_terminal();
    if interactive {
        println!("RKS · help · open NUMBER/PATH · edit · links · backlinks · back · exit");
    }
    let mut results = Vec::<Value>::new();
    let mut current: Option<String> = None;
    let mut trail = Vec::<String>::new();
    let mut commands = Vec::<String>::new();
    loop {
        if interactive {
            print!("rks> ");
            io::stdout().flush()?;
        }
        let mut line = String::new();
        if io::stdin().read_line(&mut line)? == 0 {
            break;
        }
        if matches!(line.trim(), "exit" | "quit") {
            break;
        }
        if line.trim().is_empty() {
            continue;
        }
        if line.trim() == "history" {
            for (i, cmd) in commands.iter().enumerate() {
                println!("{}  {}", i + 1, safe_text(cmd));
            }
            continue;
        }
        if let Some(number) = line
            .trim()
            .strip_prefix('!')
            .and_then(|s| s.parse::<usize>().ok())
        {
            match number.checked_sub(1).and_then(|n| commands.get(n)) {
                Some(cmd) => line = cmd.clone(),
                None => {
                    eprintln!("No such history entry");
                    continue;
                }
            }
        }
        commands.push(line.trim().into());
        if commands.len() > 500 {
            commands.remove(0);
        }
        let going_back = line.trim() == "back";
        let result = (|| -> Result<Value> {
            let mut words = shlex::split(&line).context("unclosed quote")?;
            if words.is_empty() {
                bail!("enter a command");
            }
            if words[0] == "back" {
                if words.len() != 1 {
                    bail!("usage: back");
                }
                let path = trail.last().context("no previous note")?.clone();
                return core.execute(Operation::NoteRead { path });
            }
            if matches!(words[0].as_str(), "open" | "edit" | "links" | "backlinks") {
                if words.len() > 2 {
                    bail!("quote paths containing spaces");
                }
                let verb = match words[0].as_str() {
                    "open" => "read",
                    "edit" => "edit",
                    "links" => "links",
                    _ => "backlinks",
                };
                let path = if words.len() == 1 {
                    current.clone().context("open a note first")?
                } else if let Ok(number) = words[1].parse::<usize>() {
                    let row = number
                        .checked_sub(1)
                        .and_then(|n| results.get(n))
                        .context("no such result number")?;
                    if row.get("resolved_path").is_some() {
                        row["resolved_path"]
                            .as_str()
                            .context("link is missing, ambiguous, or external")?
                            .to_owned()
                    } else {
                        row["path"]
                            .as_str()
                            .context("result is not a note")?
                            .to_owned()
                    }
                } else {
                    words[1].clone()
                };
                words = vec!["note".into(), verb.into(), path];
            }
            words.insert(0, "rks".into());
            let parsed = Cli::try_parse_from(words)?;
            match parsed.command {
                Some(Command::Shell | Command::Api) => bail!("already inside RKS"),
                Some(command) => execute(core, command, true),
                None => bail!("enter a command; help lists commands"),
            }
        })();
        match result {
            Ok(value) => {
                if value.get("content").is_some() {
                    if going_back {
                        trail.pop();
                    } else if let Some(previous) = &current {
                        if value["path"].as_str() != Some(previous) {
                            trail.push(previous.clone());
                        }
                    }
                    current = value["path"].as_str().map(str::to_owned);
                }
                if let Some(rows) = value
                    .as_array()
                    .or_else(|| value.get("results").and_then(Value::as_array))
                {
                    results = rows.clone();
                }
                display(&value, json_mode);
            }
            Err(error) => {
                if json_mode {
                    println!("{}", failure(&error));
                } else {
                    eprintln!("{error:#}");
                }
            }
        }
    }
    Ok(())
}

fn content(value: Option<String>, in_shell: bool) -> Result<String> {
    match value {
        Some(value) => Ok(value),
        None if in_shell || io::stdin().is_terminal() => {
            bail!("provide --content, pipe text, or use note edit")
        }
        None => {
            let mut content = String::new();
            io::stdin()
                .take(8 * 1024 * 1024 + 1)
                .read_to_string(&mut content)?;
            Ok(content)
        }
    }
}
fn execute(core: &mut Core, command: Command, in_shell: bool) -> Result<Value> {
    let op = match command {
        Command::Init => return Ok(json!({"ready":true})),
        Command::Backup { destination } => return core.backup(&destination),
        Command::Restore {
            source,
            destination,
        } => return Core::restore(&source, &destination),
        Command::Index => Operation::Index,
        Command::Search { query, limit } => Operation::NoteSearch {
            query,
            limit,
            prefix: None,
            offset: 0,
        },
        Command::Events { limit } => Operation::Events { limit },
        Command::Table(command) => match command {
            TableCommand::Create { name, fields } => Operation::TableCreate {
                name,
                fields: fields.into_iter().map(field).collect::<Result<_>>()?,
            },
            TableCommand::List => Operation::TableList,
            TableCommand::Describe { name } => Operation::TableDescribe { name },
        },
        Command::Record(command) => match command {
            RecordCommand::Add { table, data } => {
                let data = match data {
                    Some(text) => serde_json::from_str(&text)?,
                    None => record_form(core, &table, None)?,
                };
                Operation::RecordInsert { table, data }
            }
            RecordCommand::Edit { table, id } => {
                let previous = core.execute(Operation::RecordGet {
                    table: table.clone(),
                    id,
                })?;
                let patch = record_form(core, &table, previous.get("data"))?;
                // Reject a concurrent edit instead of silently overwriting its values.
                let current = core.execute(Operation::RecordGet {
                    table: table.clone(),
                    id,
                })?;
                if current != previous {
                    bail!("record changed while editing; reload it before retrying");
                }
                Operation::RecordUpdate {
                    table,
                    id,
                    patch,
                    expected_updated_at: previous["updated_at"].as_str().map(str::to_owned),
                }
            }
            RecordCommand::Get { table, id } => Operation::RecordGet { table, id },
            RecordCommand::List {
                table,
                limit,
                offset,
            } => Operation::RecordList {
                table,
                limit,
                offset,
            },
            RecordCommand::Search {
                table,
                query,
                limit,
                offset,
            } => Operation::RecordSearch {
                table,
                query,
                limit,
                offset,
            },
            RecordCommand::Update { table, id, patch } => Operation::RecordUpdate {
                table,
                id,
                patch: serde_json::from_str(&patch)?,
                expected_updated_at: None,
            },
            RecordCommand::Delete { table, id } => Operation::RecordDelete { table, id },
        },
        Command::Note(command) => match command {
            NoteCommand::Trash { limit } => Operation::NoteTrash { limit },
            NoteCommand::Restore { id } => Operation::NoteRestore { id },
            NoteCommand::Find { query, limit } => Operation::NoteFind {
                query,
                limit,
                prefix: None,
                offset: 0,
            },
            NoteCommand::Links { path, limit } => Operation::NoteLinks { path, limit },
            NoteCommand::Backlinks { path, limit } => Operation::NoteBacklinks { path, limit },
            NoteCommand::Tags { limit } => Operation::NoteTags { limit },
            NoteCommand::List { limit, offset } => Operation::NoteList { limit, offset },
            NoteCommand::Read { path } => Operation::NoteRead { path },
            NoteCommand::Create { path, content: c } => {
                if c.is_none() && io::stdin().is_terminal() {
                    return edit_note(core, &path, true);
                }
                Operation::NoteCreate {
                    path,
                    content: content(c, in_shell)?,
                }
            }
            NoteCommand::Update { path, content: c } => Operation::NoteUpdate {
                path,
                content: content(c, in_shell)?,
            },
            NoteCommand::Delete { path } => Operation::NoteDelete { path },
            NoteCommand::Edit { path } => return edit_note(core, &path, false),
        },
        Command::Tui => {
            tui::run(core)?;
            return Ok(json!({"tui":"closed"}));
        }
        Command::Shell | Command::Api => bail!("session command cannot be nested"),
    };
    core.execute(op)
}
fn field(input: String) -> Result<FieldSpec> {
    let parts: Vec<_> = input.split(':').collect();
    if !(2..=3).contains(&parts.len()) || (parts.len() == 3 && parts[2] != "required") {
        bail!("field syntax: name:text|integer|number|boolean[:required]");
    }
    let field_type = match parts[1] {
        "text" => FieldType::Text,
        "integer" => FieldType::Integer,
        "number" => FieldType::Number,
        "boolean" => FieldType::Boolean,
        _ => bail!("unknown field type: {}", parts[1]),
    };
    Ok(FieldSpec {
        name: parts[0].into(),
        field_type,
        required: parts.len() == 3,
        references: None,
    })
}
fn safe_text(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_control() && c != '\n' && c != '\t' {
                '�'
            } else {
                c
            }
        })
        .collect()
}
fn display(value: &Value, json_mode: bool) {
    if json_mode {
        println!("{}", success(value.clone()));
        return;
    }
    if let Some(content) = value.get("content").and_then(Value::as_str) {
        println!("{}", safe_text(content));
        return;
    }
    if let Some(rows) = value
        .as_array()
        .or_else(|| value.get("results").and_then(Value::as_array))
    {
        if rows.is_empty() {
            println!("No results.");
            return;
        }
        if rows.iter().all(|row| row.get("trash_id").is_some()) {
            for row in rows {
                println!(
                    "{}  {}",
                    safe_text(row["trash_id"].as_str().unwrap_or("")),
                    safe_text(row["path"].as_str().unwrap_or(""))
                );
            }
            return;
        }
        if rows.iter().all(|row| row.get("path").is_some()) {
            for (index, row) in rows.iter().enumerate() {
                let path = row
                    .get("resolved_path")
                    .and_then(Value::as_str)
                    .or_else(|| row.get("target").and_then(Value::as_str))
                    .or_else(|| row["path"].as_str())
                    .unwrap_or("");
                let title = row.get("title").and_then(Value::as_str).unwrap_or("");
                let status = row.get("status").and_then(Value::as_str).unwrap_or("");
                println!(
                    "{:>3}  {}  {}{}",
                    index + 1,
                    safe_text(path),
                    safe_text(title),
                    if status.is_empty() {
                        String::new()
                    } else {
                        format!(" [{status}]")
                    }
                );
                if let Some(excerpt) = row.get("excerpt").and_then(Value::as_str) {
                    println!(
                        "     {}",
                        safe_text(&excerpt.replace("<mark>", "").replace("</mark>", ""))
                            .replace('\n', " ")
                    );
                }
            }
            return;
        }
        if rows.iter().all(|row| row.get("tag").is_some()) {
            for row in rows {
                println!(
                    "#{}  ({})",
                    safe_text(row["tag"].as_str().unwrap_or("")),
                    row["uses"]
                );
            }
            return;
        }
    }
    println!("{}", serde_json::to_string_pretty(value).unwrap());
}
fn edit_note(core: &mut Core, path: &str, create: bool) -> Result<Value> {
    let old = if create {
        String::new()
    } else {
        core.read_note(path)?
    };
    let mut temp = tempfile::Builder::new().suffix(".md").tempfile()?;
    temp.write_all(old.as_bytes())?;
    temp.flush()?;
    let editor = std::env::var("EDITOR").unwrap_or_else(|_| "vi".into());
    let mut args = shlex::split(&editor)
        .context("invalid quoting in EDITOR")?
        .into_iter();
    let executable = args.next().context("EDITOR is empty")?;
    let status = std::process::Command::new(executable)
        .args(args)
        .arg(temp.path())
        .status();
    if !matches!(status,Ok(s) if s.success()) {
        let saved = temp.keep()?.1;
        bail!("editor failed; edited copy kept at {}", saved.display());
    }
    if std::fs::metadata(temp.path())?.len() > 8 * 1024 * 1024 {
        let saved = temp.keep()?.1;
        bail!(
            "edited note exceeds 8 MiB; copy kept at {}",
            saved.display()
        );
    }
    let content = match std::fs::read_to_string(temp.path()) {
        Ok(content) => content,
        Err(error) => {
            let saved = temp.keep()?.1;
            return Err(error).context(format!(
                "cannot read edited note; copy kept at {}",
                saved.display()
            ));
        }
    };
    match core.write_note_checked(
        path,
        &content,
        create,
        if create { None } else { Some(&old) },
    ) {
        Ok(value) => Ok(value),
        Err(error) => {
            let saved = temp.keep()?.1;
            Err(error.context(format!("edited copy saved at {}", saved.display())))
        }
    }
}

fn record_form(core: &mut Core, table: &str, previous: Option<&Value>) -> Result<Value> {
    if !io::stdin().is_terminal() {
        bail!("provide record JSON when stdin is not a terminal");
    }
    let definition: rks_core::record_store::TableDefinition =
        serde_json::from_value(core.execute(Operation::TableDescribe { name: table.into() })?)?;
    let mut data = serde_json::Map::new();
    for field in definition.fields {
        let old = previous.and_then(|v| v.get(&field.name));
        loop {
            let default = old
                .map(|v| {
                    if let Some(t) = v.as_str() {
                        t.to_owned()
                    } else {
                        v.to_string()
                    }
                })
                .unwrap_or_default();
            print!(
                "{}{}{}: ",
                field.name,
                if field.required { " *" } else { "" },
                if default.is_empty() {
                    String::new()
                } else {
                    format!(" [{}]", safe_text(&default))
                }
            );
            io::stdout().flush()?;
            let mut line = String::new();
            if io::stdin().read_line(&mut line)? == 0 {
                bail!("input ended; record unchanged");
            }
            let text = line.trim_end_matches(['\r', '\n']);
            if text.is_empty() {
                if let Some(value) = old {
                    data.insert(field.name.clone(), value.clone());
                    break;
                }
                if !field.required {
                    break;
                }
                eprintln!("This field is required.");
                continue;
            }
            let value = match field.field_type {
                FieldType::Text => Some(Value::String(text.into())),
                FieldType::Integer => text.parse::<i64>().ok().map(Value::from),
                FieldType::Number => text
                    .parse::<f64>()
                    .ok()
                    .and_then(serde_json::Number::from_f64)
                    .map(Value::Number),
                FieldType::Boolean => match text.to_ascii_lowercase().as_str() {
                    "true" | "yes" | "y" => Some(Value::Bool(true)),
                    "false" | "no" | "n" => Some(Value::Bool(false)),
                    _ => None,
                },
            };
            if let Some(value) = value {
                data.insert(field.name.clone(), value);
                break;
            } else {
                eprintln!("Invalid value for {:?}.", field.field_type);
            }
        }
    }
    Ok(Value::Object(data))
}
