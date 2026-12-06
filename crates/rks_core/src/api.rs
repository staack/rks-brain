use crate::{Core, API_VERSION};
use anyhow::{bail, Result};
use record_store::FieldSpec;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub version: u32,
    pub command: Operation,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NoteChangeCursor {
    pub modified_time: i64,
    pub path: String,
}

/// Explicit v1 allowlist. No SQL, plugin execution, networking, or arbitrary file access.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "method", content = "params", deny_unknown_fields)]
pub enum Operation {
    #[serde(rename = "index")]
    Index,
    #[serde(rename = "note.trash")]
    NoteTrash { limit: usize },
    #[serde(rename = "note.restore")]
    NoteRestore { id: String },
    #[serde(rename = "note.find")]
    NoteFind {
        query: String,
        limit: usize,
        #[serde(default)]
        prefix: Option<String>,
        #[serde(default)]
        offset: usize,
    },
    #[serde(rename = "note.links")]
    NoteLinks { path: String, limit: usize },
    #[serde(rename = "note.backlinks")]
    NoteBacklinks { path: String, limit: usize },
    #[serde(rename = "note.tags")]
    NoteTags { limit: usize },
    #[serde(rename = "note.list")]
    NoteList { limit: usize, offset: usize },
    #[serde(rename = "note.list_filtered")]
    NoteListFiltered {
        limit: usize,
        offset: usize,
        #[serde(default)]
        prefix: Option<String>,
        #[serde(default)]
        exclude_prefixes: Vec<String>,
    },
    #[serde(rename = "note.changes")]
    NoteChanges {
        since: i64,
        limit: usize,
        #[serde(default)]
        prefix: Option<String>,
        #[serde(default)]
        before: Option<NoteChangeCursor>,
    },
    #[serde(rename = "note.read")]
    NoteRead { path: String },
    #[serde(rename = "note.create")]
    NoteCreate { path: String, content: String },
    #[serde(rename = "note.update")]
    NoteUpdate { path: String, content: String },
    #[serde(rename = "note.update_checked")]
    NoteUpdateChecked {
        path: String,
        content: String,
        expected_revision: String,
    },
    #[serde(rename = "note.delete")]
    NoteDelete { path: String },
    #[serde(rename = "note.search")]
    NoteSearch {
        query: String,
        limit: usize,
        #[serde(default)]
        prefix: Option<String>,
        #[serde(default)]
        offset: usize,
    },
    #[serde(rename = "note.search_filtered")]
    NoteSearchFiltered {
        query: String,
        limit: usize,
        #[serde(default)]
        prefix: Option<String>,
        #[serde(default)]
        exclude_prefixes: Vec<String>,
        #[serde(default)]
        offset: usize,
    },
    #[serde(rename = "table.create")]
    TableCreate {
        name: String,
        fields: Vec<FieldSpec>,
    },
    #[serde(rename = "table.ensure")]
    TableEnsure {
        name: String,
        fields: Vec<FieldSpec>,
    },
    #[serde(rename = "table.list")]
    TableList,
    #[serde(rename = "table.describe")]
    TableDescribe { name: String },
    #[serde(rename = "record.insert")]
    RecordInsert { table: String, data: Value },
    #[serde(rename = "record.insert_keyed")]
    RecordInsertKeyed {
        table: String,
        key: String,
        data: Value,
    },
    #[serde(rename = "record.get")]
    RecordGet { table: String, id: i64 },
    #[serde(rename = "record.get_keyed")]
    RecordGetKeyed { table: String, key: String },
    #[serde(rename = "record.list")]
    RecordList {
        table: String,
        limit: usize,
        offset: usize,
    },
    #[serde(rename = "record.search")]
    RecordSearch {
        table: String,
        query: String,
        limit: usize,
        offset: usize,
    },
    #[serde(rename = "record.update")]
    RecordUpdate {
        table: String,
        id: i64,
        patch: Value,
        #[serde(default)]
        expected_updated_at: Option<String>,
    },
    #[serde(rename = "record.delete")]
    RecordDelete { table: String, id: i64 },
    #[serde(rename = "events")]
    Events { limit: usize },
}
impl Core {
    pub fn request(&mut self, request: Request) -> Result<Value> {
        if request.version != API_VERSION {
            bail!("unsupported API version: {}", request.version);
        }
        self.execute(request.command)
    }
    pub fn execute(&mut self, operation: Operation) -> Result<Value> {
        Ok(match operation {
            Operation::Index => self.index()?,
            Operation::NoteTrash { limit } => self.list_trash(limit)?,
            Operation::NoteRestore { id } => self.restore_note(&id)?,
            Operation::NoteFind {
                query,
                limit,
                prefix,
                offset,
            } => self.find_notes_page(&query, limit, prefix.as_deref(), offset)?,
            Operation::NoteLinks { path, limit } => self.note_links(&path, limit)?,
            Operation::NoteBacklinks { path, limit } => self.note_backlinks(&path, limit)?,
            Operation::NoteTags { limit } => self.note_tags(limit)?,
            Operation::NoteList { limit, offset } => self.notes(limit, offset)?,
            Operation::NoteListFiltered {
                limit,
                offset,
                prefix,
                exclude_prefixes,
            } => self.notes_filtered(limit, offset, prefix.as_deref(), &exclude_prefixes)?,
            Operation::NoteChanges {
                since,
                limit,
                prefix,
                before,
            } => self.note_changes(since, limit, prefix.as_deref(), before.as_ref())?,
            Operation::NoteRead { path } => {
                let content = self.read_note(&path)?;
                json!({"path":path,"revision":crate::note_revision(content.as_bytes()),"content":content})
            }
            Operation::NoteCreate { path, content } => self.write_note(&path, &content, true)?,
            Operation::NoteUpdate { path, content } => self.write_note(&path, &content, false)?,
            Operation::NoteUpdateChecked {
                path,
                content,
                expected_revision,
            } => self.update_note_checked(&path, &content, &expected_revision)?,
            Operation::NoteDelete { path } => self.delete_note(&path)?,
            Operation::NoteSearch {
                query,
                limit,
                prefix,
                offset,
            } => self.search_page(&query, limit, prefix.as_deref(), offset)?,
            Operation::NoteSearchFiltered {
                query,
                limit,
                prefix,
                exclude_prefixes,
                offset,
            } => self.search_page_filtered(
                &query,
                limit,
                prefix.as_deref(),
                &exclude_prefixes,
                offset,
            )?,
            Operation::TableCreate { name, fields } => {
                self.records.create_table(&name, fields)?;
                json!({"table":name})
            }
            Operation::TableEnsure { name, fields } => {
                let replayed = self.records.ensure_table(&name, fields)?;
                json!({"table":name,"replayed":replayed})
            }
            Operation::TableList => serde_json::to_value(self.records.list_tables()?)?,
            Operation::TableDescribe { name } => {
                serde_json::to_value(self.records.describe_table(&name)?)?
            }
            Operation::RecordInsert { table, data } => {
                json!({"id":self.records.insert(&table,data)?})
            }
            Operation::RecordInsertKeyed { table, key, data } => {
                let (record, replayed) = self.records.insert_keyed(&table, &key, data)?;
                json!({"key":key,"record":record,"replayed":replayed})
            }
            Operation::RecordGet { table, id } => serde_json::to_value(
                self.records
                    .get(&table, id)?
                    .ok_or_else(|| anyhow::anyhow!("record not found: {id}"))?,
            )?,
            Operation::RecordGetKeyed { table, key } => serde_json::to_value(
                self.records
                    .get_keyed(&table, &key)?
                    .ok_or_else(|| anyhow::anyhow!("record key not found: {key}"))?,
            )?,
            Operation::RecordList {
                table,
                limit,
                offset,
            } => serde_json::to_value(self.records.list(&table, limit, offset)?)?,
            Operation::RecordSearch {
                table,
                query,
                limit,
                offset,
            } => serde_json::to_value(self.records.search(&table, &query, limit, offset)?)?,
            Operation::RecordUpdate {
                table,
                id,
                patch,
                expected_updated_at,
            } => serde_json::to_value(match expected_updated_at {
                Some(expected) => self
                    .records
                    .update_if_current(&table, id, patch, &expected)?,
                None => self.records.update(&table, id, patch)?,
            })?,
            Operation::RecordDelete { table, id } => {
                self.records.delete(&table, id)?;
                json!({"deleted":id})
            }
            Operation::Events { limit } => {
                json!({"notes":self.events(limit)?,"records":self.records.list_events(limit,0)?})
            }
        })
    }
}
