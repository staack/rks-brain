//! RKS v1 boundary. Frontends use this crate; SQL and indexing are private adapters.
mod api;
mod navigation;
mod recovery;
mod trash;
use anyhow::{bail, Context, Result};
pub use api::{NoteChangeCursor, Operation, Request};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fmt;
use std::fs;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

pub use record_store;
pub const API_VERSION: u32 = 1;
const MAX_NOTE_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoteConflict;

impl fmt::Display for NoteConflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("note changed; reload before retrying")
    }
}

impl std::error::Error for NoteConflict {}

pub fn error_code(error: &anyhow::Error) -> &'static str {
    if error.downcast_ref::<NoteConflict>().is_some() {
        "conflict"
    } else if matches!(
        error.downcast_ref::<record_store::RecordStoreError>(),
        Some(
            record_store::RecordStoreError::KeyConflict(_)
                | record_store::RecordStoreError::TableSchemaConflict(_)
        )
    ) {
        "conflict"
    } else {
        "request_failed"
    }
}

pub struct Core {
    conn: Connection,
    db: PathBuf,
    vault: PathBuf,
    records: record_store::RecordStore,
}

impl Core {
    pub fn open(db: &Path, vault: &Path) -> Result<Self> {
        fs::create_dir_all(vault)?;
        let vault = fs::canonicalize(vault)?;
        if let Some(parent) = db.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        let conn = index_engine::init_db(db)?;
        conn.busy_timeout(Duration::from_secs(3))?;
        conn.execute_batch("CREATE TRIGGER IF NOT EXISTS events_no_update BEFORE UPDATE ON events BEGIN SELECT RAISE(ABORT, 'events are append-only'); END;
            CREATE TRIGGER IF NOT EXISTS events_no_delete BEFORE DELETE ON events BEGIN SELECT RAISE(ABORT, 'events are append-only'); END;")?;
        // A note index belongs to exactly one canonical vault. Prevent accidental cross-vault edits.
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS rks_settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);",
        )?;
        conn.execute(
            "INSERT OR IGNORE INTO rks_settings(key,value) VALUES ('vault',?1)",
            [vault.to_string_lossy().as_ref()],
        )?;
        let stored: String = conn.query_row(
            "SELECT value FROM rks_settings WHERE key='vault'",
            [],
            |r| r.get(0),
        )?;
        if stored != vault.to_string_lossy() {
            bail!("database belongs to another vault: {stored}");
        }
        let records = record_store::RecordStore::open(db)?;
        Ok(Self {
            conn,
            db: fs::canonicalize(db)?,
            vault,
            records,
        })
    }

    fn path(&self, relative: &str) -> Result<PathBuf> {
        let rel = Path::new(relative);
        if rel.as_os_str().is_empty()
            || rel.components().any(|c| !matches!(c, Component::Normal(_)))
            || rel.components().any(
                |c| matches!(c,Component::Normal(name) if name.to_string_lossy().starts_with('.')),
            )
            || rel.extension().and_then(|x| x.to_str()) != Some("md")
        {
            bail!("note path must be a relative .md path without . or .. components");
        }
        let mut path = self.vault.clone();
        for part in rel.components() {
            path.push(part);
            match fs::symlink_metadata(&path) {
                Ok(m) if m.file_type().is_symlink() => {
                    bail!("symlinks are not permitted in note paths")
                }
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(path)
    }

    pub fn read_note(&self, relative: &str) -> Result<String> {
        let path = self.path(relative)?;
        if fs::metadata(&path)?.len() > MAX_NOTE_BYTES as u64 {
            bail!("note exceeds 8 MiB limit");
        }
        Ok(fs::read_to_string(path)?)
    }

    /// File content is authoritative. Reindex after a process/power failure between file and DB commits.
    pub fn write_note(&mut self, relative: &str, content: &str, create: bool) -> Result<Value> {
        self.write_note_guarded(relative, content, create, None, None)
    }
    pub fn write_note_checked(
        &mut self,
        relative: &str,
        content: &str,
        create: bool,
        expected: Option<&str>,
    ) -> Result<Value> {
        self.write_note_guarded(relative, content, create, expected, None)
    }
    pub fn update_note_checked(
        &mut self,
        relative: &str,
        content: &str,
        expected_revision: &str,
    ) -> Result<Value> {
        validate_revision(expected_revision)?;
        self.write_note_guarded(relative, content, false, None, Some(expected_revision))
    }
    fn write_note_guarded(
        &mut self,
        relative: &str,
        content: &str,
        create: bool,
        expected_content: Option<&str>,
        expected_revision: Option<&str>,
    ) -> Result<Value> {
        if content.len() > MAX_NOTE_BYTES {
            bail!("note exceeds 8 MiB limit");
        }
        let path = self.path(relative)?;
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let old = match fs::read(&path) {
            Ok(bytes) => Some(bytes),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        if let Some(expected) = expected_content {
            if old.as_deref() != Some(expected.as_bytes()) {
                bail!("note changed while editing; reload before retrying");
            }
        }
        if let Some(expected) = expected_revision {
            if old.as_deref().map(note_revision).as_deref() != Some(expected) {
                return Err(NoteConflict.into());
            }
        }
        if create && old.is_some() {
            bail!("note already exists");
        }
        if !create && old.is_none() {
            bail!("note does not exist; use note create");
        }
        fs::create_dir_all(path.parent().context("missing parent")?)?;
        atomic_write(&path, content.as_bytes(), create)?;
        let result = (|| -> Result<()> {
            let metadata = entry(&path, content.as_bytes())?;
            index_engine::upsert_document_in_transaction(
                &tx,
                path.to_str().context("non-UTF8 path")?,
                content,
                &metadata,
                "cli",
            )?;
            Ok(())
        })();
        if let Err(error) = result {
            let rollback = match old {
                Some(bytes) => atomic_write(&path, &bytes, false),
                None => fs::remove_file(&path).map_err(Into::into),
            };
            rollback.context(format!(
                "index failed ({error}); file rollback also failed; run index to reconcile"
            ))?;
            return Err(error);
        }
        if let Err(error) = tx.commit() {
            match old {
                Some(bytes) => atomic_write(&path, &bytes, false)?,
                None => fs::remove_file(&path)?,
            };
            return Err(error.into());
        }
        Ok(
            json!({"path": relative, "bytes": content.len(), "revision": note_revision(content.as_bytes())}),
        )
    }

    pub fn delete_note(&mut self, relative: &str) -> Result<Value> {
        self.trash_note(relative)
    }

    pub fn index(&mut self) -> Result<Value> {
        let files = vault_watcher::enumerate(&self.vault)?;
        let mut indexed = 0;
        let mut unchanged = 0;
        for file in &files {
            use rusqlite::OptionalExtension;
            let previous: Option<String> = self
                .conn
                .query_row(
                    "SELECT content_hash FROM notes WHERE file_path=?1",
                    [file.path.to_string_lossy().as_ref()],
                    |r| r.get(0),
                )
                .optional()?;
            if previous.as_deref() == Some(&file.content_hash) {
                unchanged += 1;
                continue;
            }
            let relative = file
                .path
                .strip_prefix(&self.vault)?
                .to_str()
                .context("non-UTF8 path")?;
            let content = self.read_note(relative)?; // applies path and size rules to imported notes
            let metadata = entry(&file.path, content.as_bytes())?;
            index_engine::upsert_document(
                &self.conn,
                file.path.to_str().context("non-UTF8 path")?,
                &content,
                &metadata,
            )?;
            indexed += 1;
        }
        let mut stmt = self.conn.prepare("SELECT file_path FROM notes")?;
        let paths = stmt
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(stmt);
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let mut removed = 0;
        for path in paths {
            if !Path::new(&path).starts_with(&self.vault) {
                bail!("index contains notes from a different vault; use a separate database");
            }
            match fs::symlink_metadata(&path) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    delete_index(&tx, &path)?;
                    removed += 1;
                }
                Err(e) => return Err(e.into()),
                _ => {}
            }
        }
        tx.commit()?;
        Ok(json!({"indexed": indexed, "unchanged": unchanged, "removed": removed}))
    }

    pub fn search(&self, query: &str, limit: usize) -> Result<Value> {
        self.search_scoped(query, limit, None)
    }

    fn search_prefix(&self, prefix: Option<&str>) -> Result<Option<String>> {
        let prefix = match prefix {
            None | Some("") => None,
            Some(raw) => {
                let folder = raw.trim_end_matches('/');
                if raw.len() > 512
                    || folder.is_empty()
                    || folder
                        .split('/')
                        .any(|part| part.is_empty() || part == "." || part == "..")
                    || folder.contains('\\')
                    || folder.contains('\0')
                {
                    bail!("prefix must be a relative note folder");
                }
                // Reuse vault containment and symlink checks; folder need not exist.
                let probe = self.path(&format!("{folder}/__scope__.md"))?;
                Some(format!("{}/", probe.parent().unwrap().to_string_lossy()))
            }
        };
        Ok(prefix)
    }

    pub fn search_scoped(&self, query: &str, limit: usize, prefix: Option<&str>) -> Result<Value> {
        self.search_page(query, limit, prefix, 0)
    }

    pub fn search_page(
        &self,
        query: &str,
        limit: usize,
        prefix: Option<&str>,
        offset: usize,
    ) -> Result<Value> {
        self.search_page_filtered(query, limit, prefix, &[], offset)
    }

    /// Search indexed notes after applying generic folder-prefix exclusions.
    /// Filtering happens in SQLite before count, limit and offset.
    pub fn search_page_filtered(
        &self,
        query: &str,
        limit: usize,
        prefix: Option<&str>,
        exclude_prefixes: &[String],
        offset: usize,
    ) -> Result<Value> {
        check_search_offset(offset)?;
        check_limit(limit)?;
        if exclude_prefixes.len() > 8 {
            bail!("exclude_prefixes must contain at most 8 folders");
        }
        let prefix = self.search_prefix(prefix)?;
        let excluded = exclude_prefixes
            .iter()
            .map(|value| self.search_prefix(Some(value)))
            .collect::<Result<Vec<_>>>()?;
        let excluded = excluded
            .iter()
            .filter_map(Option::as_deref)
            .collect::<Vec<_>>();
        let mut value = serde_json::to_value(query_service::search_page_filtered(
            &self.conn,
            query,
            limit,
            prefix.as_deref(),
            &excluded,
            offset,
        )?)?;
        if let Some(results) = value["results"].as_array_mut() {
            for row in results {
                if let Some(path) = row["file_path"].as_str() {
                    let relative = Path::new(path)
                        .strip_prefix(&self.vault)?
                        .to_string_lossy()
                        .into_owned();
                    row["path"] = json!(relative);
                }
            }
        }
        Ok(value)
    }
    pub fn notes(&self, limit: usize, offset: usize) -> Result<Value> {
        check_limit(limit)?;
        let mut stmt = self
            .conn
            .prepare("SELECT file_path,title FROM notes ORDER BY file_path LIMIT ?1 OFFSET ?2")?;
        let rows = stmt.query_map(params![limit as i64, i64::try_from(offset)?], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?;
        let mut result = Vec::new();
        for row in rows {
            let (path, title) = row?;
            let rel = Path::new(&path)
                .strip_prefix(&self.vault)?
                .to_string_lossy();
            result.push(json!({"path":rel,"title":title}));
        }
        Ok(json!(result))
    }
    /// List indexed notes after applying generic folder-prefix rules.
    /// Filtering happens in SQLite before limit/offset; no Brain-specific paths live here.
    pub fn notes_filtered(
        &self,
        limit: usize,
        offset: usize,
        prefix: Option<&str>,
        exclude_prefixes: &[String],
    ) -> Result<Value> {
        check_limit(limit)?;
        check_search_offset(offset)?;
        if exclude_prefixes.len() > 8 {
            bail!("exclude_prefixes must contain at most 8 folders");
        }
        let include = self.search_prefix(prefix)?;
        let mut excluded = Vec::with_capacity(8);
        for value in exclude_prefixes {
            excluded.push(self.search_prefix(Some(value))?);
        }
        while excluded.len() < 8 {
            excluded.push(None);
        }
        let mut stmt = self.conn.prepare(
            "SELECT file_path,title FROM notes
             WHERE (?1 IS NULL OR substr(file_path,1,length(?1)) = ?1)
               AND (?2 IS NULL OR substr(file_path,1,length(?2)) != ?2)
               AND (?3 IS NULL OR substr(file_path,1,length(?3)) != ?3)
               AND (?4 IS NULL OR substr(file_path,1,length(?4)) != ?4)
               AND (?5 IS NULL OR substr(file_path,1,length(?5)) != ?5)
               AND (?6 IS NULL OR substr(file_path,1,length(?6)) != ?6)
               AND (?7 IS NULL OR substr(file_path,1,length(?7)) != ?7)
               AND (?8 IS NULL OR substr(file_path,1,length(?8)) != ?8)
               AND (?9 IS NULL OR substr(file_path,1,length(?9)) != ?9)
             ORDER BY file_path LIMIT ?10 OFFSET ?11",
        )?;
        let rows = stmt.query_map(
            params![
                include.as_deref(),
                excluded[0].as_deref(),
                excluded[1].as_deref(),
                excluded[2].as_deref(),
                excluded[3].as_deref(),
                excluded[4].as_deref(),
                excluded[5].as_deref(),
                excluded[6].as_deref(),
                excluded[7].as_deref(),
                i64::try_from(limit)?,
                i64::try_from(offset)?,
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )?;
        let mut result = Vec::new();
        for row in rows {
            let (path, title) = row?;
            let relative = Path::new(&path)
                .strip_prefix(&self.vault)?
                .to_string_lossy();
            result.push(json!({"path":relative,"title":title}));
        }
        Ok(json!(result))
    }
    /// Current indexed note revisions saved at or after `since`, newest first.
    /// The cursor is the last returned `(modified_time, path)` key.
    pub fn note_changes(
        &self,
        since: i64,
        limit: usize,
        prefix: Option<&str>,
        before: Option<&NoteChangeCursor>,
    ) -> Result<Value> {
        if since < 0 {
            bail!("since must be a nonnegative Unix timestamp");
        }
        check_limit(limit)?;
        let prefix = self.search_prefix(prefix)?;
        let prefix_pattern = prefix.as_ref().map(|value| {
            value
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_")
                + "%"
        });
        let (before_time, before_path) = match before {
            None => (None, None),
            Some(cursor) => {
                if cursor.modified_time < since {
                    bail!("change cursor predates since");
                }
                let path = self.path(&cursor.path)?;
                let absolute = path.to_string_lossy().into_owned();
                if let Some(scope) = &prefix {
                    if !absolute.starts_with(scope) {
                        bail!("change cursor is outside prefix");
                    }
                }
                (Some(cursor.modified_time), Some(absolute))
            }
        };
        let query_limit = i64::try_from(limit)? + 1;
        let mut stmt = self.conn.prepare(
            "SELECT file_path,title,content_hash,modified_time FROM notes
             WHERE modified_time >= ?1
               AND (?2 IS NULL OR file_path LIKE ?2 ESCAPE '\\')
               AND (?3 IS NULL OR modified_time < ?3 OR (modified_time = ?3 AND file_path > ?4))
             ORDER BY modified_time DESC, file_path ASC LIMIT ?5",
        )?;
        let rows = stmt.query_map(
            params![since, prefix_pattern, before_time, before_path, query_limit],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            },
        )?;
        let mut changes = Vec::new();
        for row in rows {
            let (path, title, revision, modified_time) = row?;
            let relative = Path::new(&path)
                .strip_prefix(&self.vault)?
                .to_string_lossy()
                .into_owned();
            changes.push(json!({"path":relative,"title":title,"revision":revision,
                                "modified_time":modified_time}));
        }
        let has_more = changes.len() > limit;
        changes.truncate(limit);
        let next_cursor = if has_more {
            changes
                .last()
                .map(|row| json!({"modified_time":row["modified_time"],"path":row["path"]}))
        } else {
            None
        };
        let returned_count = changes.len();
        Ok(json!({"changes":changes,"next_cursor":next_cursor,
                  "returned_count":returned_count,"may_have_more":has_more}))
    }
    pub fn events(&self, limit: usize) -> Result<Value> {
        check_limit(limit)?;
        let mut stmt = self
            .conn
            .prepare("SELECT id,ts_utc,kind,path,details FROM events ORDER BY id DESC LIMIT ?1")?;
        let rows = stmt.query_map([limit as i64], |r| Ok(json!({"id":r.get::<_,i64>(0)?,"time":r.get::<_,String>(1)?,"kind":r.get::<_,String>(2)?,"path":r.get::<_,Option<String>>(3)?,"details":r.get::<_,String>(4)?})))?;
        Ok(Value::Array(rows.collect::<rusqlite::Result<Vec<_>>>()?))
    }
}
fn check_limit(limit: usize) -> Result<()> {
    if !(1..=1000).contains(&limit) {
        bail!("limit must be 1..1000");
    }
    Ok(())
}
pub(crate) fn note_revision(content: &[u8]) -> String {
    format!("{:x}", Sha256::digest(content))
}
fn check_search_offset(offset: usize) -> Result<()> {
    if offset > 1_000_000 {
        bail!("search offset must not exceed 1000000");
    }
    Ok(())
}

fn validate_revision(revision: &str) -> Result<()> {
    if revision.len() != 64
        || !revision
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        bail!("expected_revision must be a lowercase SHA-256 hex digest");
    }
    Ok(())
}
fn entry(path: &Path, content: &[u8]) -> Result<vault_watcher::FileEntry> {
    Ok(vault_watcher::FileEntry {
        path: path.to_owned(),
        modified: fs::metadata(path)?.modified()?,
        size: content.len() as u64,
        content_hash: note_revision(content),
    })
}
fn atomic_write(path: &Path, bytes: &[u8], create: bool) -> Result<()> {
    let mut temp = tempfile::NamedTempFile::new_in(path.parent().context("missing parent")?)?;
    temp.write_all(bytes)?;
    if !create {
        temp.as_file()
            .set_permissions(fs::metadata(path)?.permissions())?;
    }
    temp.as_file().sync_all()?;
    if create {
        temp.persist_noclobber(path)?;
    } else {
        temp.persist(path)?;
    }
    Ok(())
}
fn delete_index(conn: &Connection, path: &str) -> Result<()> {
    conn.execute("DELETE FROM notes_fts WHERE file_path=?1", [path])?;
    conn.execute("DELETE FROM notes WHERE file_path=?1", [path])?;
    let details = json!({"path":path});
    event_system::EventWriter::new(conn).emit_index_delete(
        &chrono::Utc::now().to_rfc3339(),
        "cli",
        path,
        "",
        details,
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn setup() -> (tempfile::TempDir, Core) {
        let dir = tempfile::tempdir().unwrap();
        let core = Core::open(&dir.path().join("rks.db"), &dir.path().join("notes")).unwrap();
        (dir, core)
    }
    #[test]
    fn search_pages_are_deterministic_scoped_and_report_exhaustion() {
        let (_dir, mut core) = setup();
        for i in (0..7).rev() {
            for folder in ["target", "target2"] {
                core.write_note(
                    &format!("{folder}/entry-{i}.md"),
                    "# Same title\nSame body",
                    true,
                )
                .unwrap();
            }
        }
        let expected = (0..7)
            .map(|i| format!("target/entry-{i}.md"))
            .collect::<Vec<_>>();
        for method in ["note.search", "note.find"] {
            let mut paths = Vec::new();
            for offset in [0, 3, 6, 9] {
                let request: api::Request = serde_json::from_value(json!({"version":1,"command":{"method":method,"params":{"query":"Same","limit":3,"prefix":"target","offset":offset}}})).unwrap();
                let result = core.request(request).unwrap();
                let rows = if method == "note.search" {
                    assert_eq!(result["total_count"], 7);
                    assert_eq!(result["has_more"], offset < 6);
                    result["results"].as_array().unwrap()
                } else {
                    result.as_array().unwrap()
                };
                paths.extend(rows.iter().map(|r| r["path"].as_str().unwrap().to_owned()));
            }
            assert_eq!(paths, expected);
            let bad: api::Request = serde_json::from_value(json!({"version":1,"command":{"method":method,"params":{"query":"Same","limit":3,"offset":1000001}}})).unwrap();
            assert!(core.request(bad).is_err());
            assert!(serde_json::from_value::<api::Request>(json!({"version":1,"command":{"method":method,"params":{"query":"Same","limit":3,"offset":-1}}})).is_err());
        }
        assert_eq!(
            core.search_page("Same", 3, Some("missing"), 9).unwrap()["has_more"],
            false
        );
        assert_eq!(core.search("Same", 100).unwrap()["total_count"], 14);
        assert_eq!(
            core.search_page("Same", 3, Some("target"), 1_000_000)
                .unwrap()["results"],
            json!([])
        );
        assert!(core
            .find_notes_page("Same", 3, Some("target"), 1_000_000)
            .unwrap()
            .as_array()
            .unwrap()
            .is_empty());
    }

    #[test]
    fn recent_note_changes_are_scoped_stable_and_cursor_paged() {
        let (_dir, mut core) = setup();
        for path in [
            "Brain/demo/a.md",
            "Brain/demo/b.md",
            "Brain/demo/c.md",
            "Brain/other/z.md",
        ] {
            core.write_note(path, &format!("# {path}"), true).unwrap();
        }
        for (path, modified) in [
            ("Brain/demo/a.md", 200_i64),
            ("Brain/demo/b.md", 200),
            ("Brain/demo/c.md", 150),
            ("Brain/other/z.md", 300),
        ] {
            let absolute = core.vault.join(path).to_string_lossy().into_owned();
            core.conn
                .execute(
                    "UPDATE notes SET modified_time=?1 WHERE file_path=?2",
                    params![modified, absolute],
                )
                .unwrap();
        }
        let request: Request = serde_json::from_value(json!({
            "version": 1,
            "command": {"method": "note.changes", "params": {
                "since": 100, "limit": 1, "prefix": "Brain/demo"
            }}
        }))
        .unwrap();
        let first = core.request(request).unwrap();
        assert_eq!(first["changes"][0]["path"], "Brain/demo/a.md");
        assert_eq!(first["changes"][0]["modified_time"], 200);
        assert_eq!(first["may_have_more"], true);
        let cursor: NoteChangeCursor =
            serde_json::from_value(first["next_cursor"].clone()).unwrap();
        let second = core
            .note_changes(100, 1, Some("Brain/demo"), Some(&cursor))
            .unwrap();
        assert_eq!(second["changes"][0]["path"], "Brain/demo/b.md");
        let cursor: NoteChangeCursor =
            serde_json::from_value(second["next_cursor"].clone()).unwrap();
        let third = core
            .note_changes(100, 1, Some("Brain/demo"), Some(&cursor))
            .unwrap();
        assert_eq!(third["changes"][0]["path"], "Brain/demo/c.md");
        assert_eq!(third["next_cursor"], Value::Null);
        assert!(core
            .note_changes(201, 10, Some("Brain/demo"), None)
            .unwrap()["changes"]
            .as_array()
            .unwrap()
            .is_empty());
        assert!(core
            .note_changes(
                100,
                1,
                Some("Brain/demo"),
                Some(&NoteChangeCursor {
                    modified_time: 200,
                    path: "Brain/other/z.md".into(),
                })
            )
            .is_err());
        assert!(serde_json::from_value::<Request>(json!({
            "version": 1,
            "command": {"method": "note.changes", "params": {
                "since": 100, "limit": 1,
                "before": {"modified_time": 200, "path": "Brain/demo/a.md", "extra": true}
            }}
        }))
        .is_err());
    }

    #[test]
    fn scoped_search_filters_before_limits_and_preserves_legacy_requests() {
        let (_dir, mut core) = setup();
        for i in 0..45 {
            core.write_note(&format!("Brain/neighbor/{i}.md"), "Cobalt orchard", true)
                .unwrap();
        }
        core.write_note(
            "Brain/target/a.md",
            &("background ".repeat(500) + "Cobalt orchard"),
            true,
        )
        .unwrap();
        core.write_note("Brain/target/b.md", "Cobalt orchard", true)
            .unwrap();
        core.write_note("Brain/target2/a.md", "Cobalt orchard", true)
            .unwrap();
        for prefix in ["Brain/target", "Brain/target/"] {
            let result = core
                .search_scoped("Cobalt orchard", 1, Some(prefix))
                .unwrap();
            assert_eq!(result["total_count"], 2);
            assert_eq!(result["has_more"], true);
            assert!(result["results"][0]["path"]
                .as_str()
                .unwrap()
                .starts_with("Brain/target/"));
            let result = core
                .search_scoped("Cobalt orchard", 10, Some(prefix))
                .unwrap();
            assert_eq!(result["results"].as_array().unwrap().len(), 2);
            assert_eq!(result["has_more"], false);
        }
        for folder in ["Café_%", "Café_X"] {
            core.write_note(&format!("{folder}/a.md"), "Cobalt orchard", true)
                .unwrap();
        }
        assert_eq!(
            core.search_scoped("Cobalt orchard", 10, Some("Café_%"))
                .unwrap()["total_count"],
            1
        );
        assert_eq!(
            core.search_scoped("Cobalt orchard", 10, Some("missing"))
                .unwrap()["total_count"],
            0
        );
        for bad in [
            "/",
            "/tmp",
            "../outside",
            "Brain/../target",
            "Brain/./target",
            "Brain//target",
            "Brain\\target",
        ] {
            assert!(
                core.search_scoped("Cobalt orchard", 10, Some(bad)).is_err(),
                "{bad}"
            );
        }
        for prefix in [None, Some("")] {
            assert_eq!(
                core.search_scoped("Cobalt orchard", 100, prefix).unwrap()["total_count"],
                50
            );
        }
        let legacy: api::Request = serde_json::from_value(json!({"version":1,"command":{"method":"note.search","params":{"query":"Cobalt orchard","limit":100}}})).unwrap();
        assert_eq!(core.request(legacy).unwrap()["total_count"], 50);
        let scoped: api::Request = serde_json::from_value(json!({"version":1,"command":{"method":"note.search","params":{"query":"Cobalt orchard","limit":1,"prefix":"Brain/target"}}})).unwrap();
        assert_eq!(core.request(scoped).unwrap()["total_count"], 2);
    }

    #[test]
    fn filtered_search_applies_folder_rules_before_count_and_pagination() {
        let (_dir, mut core) = setup();
        for path in [
            "Brain/History/old.md",
            "Brain/Usage/use.md",
            "Brain/rks/a.md",
            "Brain/rks/b.md",
            "Other/c.md",
            "Brain/%literal/percent.md",
        ] {
            core.write_note(path, "Filtered phrase", true).unwrap();
        }
        let excluded = vec!["Brain/History".into(), "Brain/Usage/".into()];
        let first = core
            .search_page_filtered("Filtered phrase", 1, Some("Brain"), &excluded, 0)
            .unwrap();
        let second = core
            .search_page_filtered("Filtered phrase", 1, Some("Brain"), &excluded, 1)
            .unwrap();
        assert_eq!(first["total_count"], 3);
        assert_eq!(first["has_more"], true);
        assert_eq!(first["results"][0]["path"], "Brain/%literal/percent.md");
        assert_eq!(second["results"][0]["path"], "Brain/rks/a.md");

        let all = core
            .search_page_filtered("Filtered phrase", 10, None, &excluded, 0)
            .unwrap();
        assert_eq!(all["total_count"], 4);
        assert_eq!(all["has_more"], false);
        let literal = core
            .search_page_filtered("Filtered phrase", 10, Some("Brain/%literal"), &[], 0)
            .unwrap();
        assert_eq!(literal["total_count"], 1);
        assert!(core
            .search_page_filtered("Filtered phrase", 10, None, &vec!["Brain".into(); 9], 0,)
            .is_err());
        assert!(core
            .search_page_filtered("Filtered phrase", 10, None, &["../Brain".into()], 0,)
            .is_err());

        let request: Request = serde_json::from_value(json!({
            "version": 1,
            "command": {"method": "note.search_filtered", "params": {
                "query": "Filtered phrase", "limit": 10, "offset": 0,
                "prefix": "Brain",
                "exclude_prefixes": ["Brain/History", "Brain/Usage"]
            }}
        }))
        .unwrap();
        let result = core.request(request).unwrap();
        assert_eq!(result["total_count"], 3);
        assert_eq!(result["results"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn filtered_note_listing_applies_folder_rules_before_pagination() {
        let (_dir, mut core) = setup();
        for path in [
            "Brain/History/old.md",
            "Brain/Usage/use.md",
            "Brain/rks/a.md",
            "Brain/rks/b.md",
            "Other/c.md",
            "Brain/%literal/percent.md",
        ] {
            core.write_note(path, "Fixture", true).unwrap();
        }
        let excluded = vec!["Brain/History".into(), "Brain/Usage/".into()];
        let first = core.notes_filtered(1, 0, Some("Brain"), &excluded).unwrap();
        let second = core.notes_filtered(1, 1, Some("Brain"), &excluded).unwrap();
        assert_eq!(first[0]["path"], "Brain/%literal/percent.md");
        assert_eq!(second[0]["path"], "Brain/rks/a.md");
        let all = core.notes_filtered(10, 0, None, &excluded).unwrap();
        assert_eq!(all.as_array().unwrap().len(), 4);
        assert_eq!(all[3]["path"], "Other/c.md");
        let literal = core
            .notes_filtered(10, 0, Some("Brain/%literal"), &[])
            .unwrap();
        assert_eq!(literal.as_array().unwrap().len(), 1);
        assert_eq!(literal[0]["path"], "Brain/%literal/percent.md");
        assert!(core
            .notes_filtered(10, 0, None, &vec!["Brain".into(); 9])
            .is_err());
        assert!(core.notes_filtered(10, 0, Some("../Brain"), &[]).is_err());
        assert!(core.notes_filtered(10, 1_000_001, None, &[]).is_err());

        let request: Request = serde_json::from_value(json!({
            "version": 1,
            "command": {"method": "note.list_filtered", "params": {
                "limit": 10, "offset": 0, "prefix": "Brain",
                "exclude_prefixes": ["Brain/History", "Brain/Usage"]
            }}
        }))
        .unwrap();
        assert_eq!(core.request(request).unwrap().as_array().unwrap().len(), 3);
    }

    #[test]
    fn note_lifecycle_search_and_reconcile() {
        let (_dir, mut core) = setup();
        core.write_note("folder/test.md", "# Terminal\nImmediate knowledge", true)
            .unwrap();
        assert!(core
            .write_note("folder/test.md", "overwrite", true)
            .is_err());
        assert_eq!(core.search("knowledge", 10).unwrap()["total_count"], 1);
        core.write_note("folder/test.md", "# Terminal\nUpdated facts", false)
            .unwrap();
        assert_eq!(core.search("knowledge", 10).unwrap()["total_count"], 0);
        assert_eq!(core.search("facts", 10).unwrap()["total_count"], 1);
        fs::write(
            core.vault.join("external.md"),
            "# Outside\nImported content",
        )
        .unwrap();
        assert_eq!(core.index().unwrap()["indexed"], 1);
        assert_eq!(core.index().unwrap()["unchanged"], 2);
        fs::remove_file(core.vault.join("external.md")).unwrap();
        assert_eq!(core.index().unwrap()["removed"], 1);
        core.delete_note("folder/test.md").unwrap();
        assert_eq!(core.search("facts", 10).unwrap()["total_count"], 0);
        assert!(core.read_note("folder/test.md").is_err());
    }
    #[test]
    fn rejects_path_escape_and_vault_mismatch() {
        let (dir, mut core) = setup();
        for path in ["../outside.md", "/tmp/outside.md", "test.txt", "x/../y.md"] {
            assert!(core.write_note(path, "bad", true).is_err());
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(dir.path(), core.vault.join("link")).unwrap();
            assert!(core.write_note("link/escape.md", "bad", true).is_err());
        }
        assert!(Core::open(&dir.path().join("rks.db"), &dir.path().join("different")).is_err());
    }
    #[test]
    fn note_mutations_restore_files_when_event_write_fails() {
        let (_dir, mut core) = setup();
        core.write_note("test.md", "original", true).unwrap();
        core.conn.execute_batch("CREATE TRIGGER fail_event BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT,'test failure'); END;").unwrap();
        assert!(core.write_note("test.md", "changed", false).is_err());
        assert_eq!(core.read_note("test.md").unwrap(), "original");
        assert_eq!(core.search("original", 10).unwrap()["total_count"], 1);
        assert!(core.write_note("new.md", "new", true).is_err());
        assert!(!core.vault.join("new.md").exists());
        assert!(core.delete_note("test.md").is_err());
        assert_eq!(core.read_note("test.md").unwrap(), "original");
        assert!(core
            .conn
            .execute("UPDATE events SET actor='x'", [])
            .is_err());
        assert!(core.conn.execute("DELETE FROM events", []).is_err());
    }
    #[test]
    fn api_rejects_version_unknown_methods_and_fields() {
        let (_dir, mut core) = setup();
        assert!(core
            .request(Request {
                version: 2,
                command: Operation::TableList
            })
            .is_err());
        for text in [
            r#"{"version":1,"command":{"method":"sql","params":{"query":"DELETE FROM notes"}}}"#,
            r#"{"version":1,"extra":true,"command":{"method":"table.list"}}"#,
            r#"{"version":1,"command":{"method":"note.read","params":{"path":"x.md","extra":true}}}"#,
            r#"{"version":1,"command":{"method":"note.update_checked","params":{"path":"x.md","content":"new"}}}"#,
        ] {
            assert!(
                serde_json::from_str::<Request>(text).is_err(),
                "accepted {text}"
            );
        }
    }

    #[test]
    fn keyed_record_api_replays_and_gets_by_caller_key() {
        let (_dir, mut core) = setup();
        let create: Request = serde_json::from_value(json!({
            "version": 1,
            "command": {"method": "table.create", "params": {
                "name": "memories",
                "fields": [{"name": "path", "field_type": "text", "required": true}]
            }}
        }))
        .unwrap();
        core.request(create).unwrap();
        let insert = || {
            serde_json::from_value::<Request>(json!({
                "version": 1,
                "command": {"method": "record.insert_keyed", "params": {
                    "table": "memories", "key": "Brain/rks/item.md@revision",
                    "data": {"path": "Brain/rks/item.md"}
                }}
            }))
            .unwrap()
        };
        let first = core.request(insert()).unwrap();
        assert_eq!(first["replayed"], false);
        assert_eq!(first["record"]["id"], 1);
        let second = core.request(insert()).unwrap();
        assert_eq!(second["replayed"], true);
        assert_eq!(second["record"], first["record"]);

        let get: Request = serde_json::from_value(json!({
            "version": 1,
            "command": {"method": "record.get_keyed", "params": {
                "table": "memories", "key": "Brain/rks/item.md@revision"
            }}
        }))
        .unwrap();
        assert_eq!(core.request(get).unwrap(), first["record"]);

        let changed: Request = serde_json::from_value(json!({
            "version": 1,
            "command": {"method": "record.insert_keyed", "params": {
                "table": "memories", "key": "Brain/rks/item.md@revision",
                "data": {"path": "Brain/rks/other.md"}
            }}
        }))
        .unwrap();
        let error = core.request(changed).unwrap_err();
        assert_eq!(error_code(&error), "conflict");
        assert!(serde_json::from_value::<Request>(json!({
            "version": 1,
            "command": {"method": "record.insert_keyed", "params": {
                "table": "memories", "key": "k", "data": {}, "extra": true
            }}
        }))
        .is_err());
    }

    #[test]
    fn table_ensure_api_replays_identical_schema_and_conflicts_on_change() {
        let (_dir, mut core) = setup();
        let request = |required| {
            serde_json::from_value::<Request>(json!({
                "version": 1,
                "command": {"method": "table.ensure", "params": {
                    "name": "usage_index",
                    "fields": [{"name": "path", "field_type": "text", "required": required}]
                }}
            }))
            .unwrap()
        };
        let first = core.request(request(true)).unwrap();
        assert_eq!(first, json!({"table":"usage_index","replayed":false}));
        let second = core.request(request(true)).unwrap();
        assert_eq!(second, json!({"table":"usage_index","replayed":true}));
        let error = core.request(request(false)).unwrap_err();
        assert_eq!(error_code(&error), "conflict");
        assert!(serde_json::from_value::<Request>(json!({
            "version": 1,
            "command": {"method": "table.ensure", "params": {
                "name": "usage_index", "fields": [], "extra": true
            }}
        }))
        .is_err());
    }

    #[test]
    fn checked_note_update_rejects_stale_two_client_revision() {
        let (dir, mut first) = setup();
        first.write_note("shared.md", "original", true).unwrap();
        let mut second = Core::open(&dir.path().join("rks.db"), &dir.path().join("notes")).unwrap();
        let stale = note_revision(second.read_note("shared.md").unwrap().as_bytes());

        first
            .update_note_checked("shared.md", "first", &stale)
            .unwrap();
        let error = second
            .update_note_checked("shared.md", "second", &stale)
            .unwrap_err();

        assert!(error.downcast_ref::<NoteConflict>().is_some());
        assert_eq!(error_code(&error), "conflict");
        assert_eq!(second.read_note("shared.md").unwrap(), "first");
    }

    #[test]
    fn checked_note_update_validates_and_detects_external_edits() {
        let (_dir, mut core) = setup();
        core.write_note("external.md", "original", true).unwrap();
        let stale = note_revision(b"original");
        assert!(core
            .update_note_checked(
                "external.md",
                "new",
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            )
            .unwrap_err()
            .downcast_ref::<NoteConflict>()
            .is_none());

        fs::write(core.vault.join("external.md"), "outside").unwrap();
        let error = core
            .update_note_checked("external.md", "new", &stale)
            .unwrap_err();
        assert!(error.downcast_ref::<NoteConflict>().is_some());
        assert_eq!(core.read_note("external.md").unwrap(), "outside");
    }

    #[test]
    fn note_results_report_exact_content_revision() {
        let (_dir, mut core) = setup();
        let created = core
            .execute(Operation::NoteCreate {
                path: "hash.md".into(),
                content: "one".into(),
            })
            .unwrap();
        assert_eq!(created["revision"], note_revision(b"one"));

        let updated = core
            .execute(Operation::NoteUpdateChecked {
                path: "hash.md".into(),
                content: "two".into(),
                expected_revision: created["revision"].as_str().unwrap().into(),
            })
            .unwrap();
        let read = core
            .execute(Operation::NoteRead {
                path: "hash.md".into(),
            })
            .unwrap();
        assert_eq!(updated["revision"], note_revision(b"two"));
        assert_eq!(read["content"], "two");
        assert_eq!(read["revision"], updated["revision"]);
    }
}
