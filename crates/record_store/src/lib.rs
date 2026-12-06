use chrono::{SecondsFormat, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;
use std::time::Duration;
use thiserror::Error;

const MAX_JSON_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum FieldType {
    Text,
    Integer,
    Number,
    Boolean,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FieldSpec {
    pub name: String,
    pub field_type: FieldType,
    #[serde(default)]
    pub required: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references: Option<String>,
}

pub type Field = FieldSpec;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TableDefinition {
    pub name: String,
    pub fields: Vec<FieldSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TableSummary {
    pub name: String,
    pub field_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Record {
    pub id: i64,
    pub data: Value,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EventRecord {
    pub id: i64,
    pub ts_utc: String,
    pub kind: String,
    pub table_name: Option<String>,
    pub record_id: Option<i64>,
    pub details_json: String,
}

#[derive(Debug, Error)]
pub enum RecordStoreError {
    #[error("database error: {0}")]
    Database(#[from] rusqlite::Error),
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("invalid identifier: {0}")]
    InvalidIdentifier(String),
    #[error("table already exists: {0}")]
    TableExists(String),
    #[error("table exists with a different schema: {0}")]
    TableSchemaConflict(String),
    #[error("table not found: {0}")]
    TableNotFound(String),
    #[error("record not found: {0}")]
    RecordNotFound(i64),
    #[error("record is referenced: {0}:{1}")]
    RecordReferenced(String, i64),
    #[error("record changed since {0}")]
    Conflict(String),
    #[error("record key already exists with different data: {0}")]
    KeyConflict(String),
    #[error("invalid record key")]
    InvalidKey,
    #[error("invalid record: {0}")]
    InvalidRecord(String),
    #[error("invalid listing bound: limit must be 1..=1000")]
    InvalidLimit,
}

pub struct RecordStore {
    conn: Connection,
}

impl RecordStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, RecordStoreError> {
        let conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(3))?;
        conn.execute_batch("PRAGMA foreign_keys=ON;
            CREATE TABLE IF NOT EXISTS rks_record_tables (
                name TEXT PRIMARY KEY, schema_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS rks_record_rows (
                table_name TEXT NOT NULL, record_id INTEGER NOT NULL,
                data_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                PRIMARY KEY(table_name, record_id),
                FOREIGN KEY(table_name) REFERENCES rks_record_tables(name) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS rks_record_sequences (
                table_name TEXT PRIMARY KEY, next_id INTEGER NOT NULL,
                FOREIGN KEY(table_name) REFERENCES rks_record_tables(name) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS rks_record_keys (
                table_name TEXT NOT NULL, record_key TEXT NOT NULL, record_id INTEGER NOT NULL,
                PRIMARY KEY(table_name, record_key),
                UNIQUE(table_name, record_id),
                FOREIGN KEY(table_name, record_id)
                    REFERENCES rks_record_rows(table_name, record_id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS rks_record_references (
                source_table TEXT NOT NULL, source_id INTEGER NOT NULL,
                field_name TEXT NOT NULL, target_table TEXT NOT NULL, target_id INTEGER NOT NULL,
                PRIMARY KEY(source_table, source_id, field_name),
                FOREIGN KEY(source_table, source_id)
                    REFERENCES rks_record_rows(table_name, record_id) ON DELETE CASCADE,
                FOREIGN KEY(target_table, target_id)
                    REFERENCES rks_record_rows(table_name, record_id) ON DELETE RESTRICT
            );
            CREATE TABLE IF NOT EXISTS rks_core_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT NOT NULL,
                kind TEXT NOT NULL, table_name TEXT, record_id INTEGER,
                details_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_rks_record_rows_table ON rks_record_rows(table_name, record_id);
            CREATE INDEX IF NOT EXISTS idx_rks_core_events_ts ON rks_core_events(ts_utc DESC);
            CREATE INDEX IF NOT EXISTS idx_rks_record_references_target
                ON rks_record_references(target_table, target_id);
            CREATE TRIGGER IF NOT EXISTS rks_core_events_no_update
                BEFORE UPDATE ON rks_core_events BEGIN SELECT RAISE(ABORT, 'rks_core_events is append-only'); END;
            CREATE TRIGGER IF NOT EXISTS rks_core_events_no_delete
                BEFORE DELETE ON rks_core_events BEGIN SELECT RAISE(ABORT, 'rks_core_events is append-only'); END;
        ")?;
        Ok(Self { conn })
    }

    pub fn create_table(
        &mut self,
        name: &str,
        fields: Vec<FieldSpec>,
    ) -> Result<(), RecordStoreError> {
        validate_identifier(name)?;
        validate_fields(&fields)?;
        let schema = serde_json::to_string(&fields)?;
        validate_size(schema.as_bytes().len())?;
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if table_exists(&tx, name)? {
            return Err(RecordStoreError::TableExists(name.into()));
        }
        for target in fields
            .iter()
            .filter_map(|field| field.references.as_deref())
        {
            if !table_exists(&tx, target)? {
                return Err(RecordStoreError::TableNotFound(target.into()));
            }
        }
        tx.execute(
            "INSERT INTO rks_record_tables(name,schema_json) VALUES (?1,?2)",
            params![name, schema],
        )?;
        tx.execute(
            "INSERT INTO rks_record_sequences(table_name,next_id) VALUES (?1,1)",
            params![name],
        )?;
        emit(
            &tx,
            "record.table.create",
            name,
            None,
            serde_json::json!({"fields": fields}),
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Create a table once, or replay successfully when its exact schema exists.
    /// Returns true only when this call replayed an existing definition.
    pub fn ensure_table(
        &mut self,
        name: &str,
        fields: Vec<FieldSpec>,
    ) -> Result<bool, RecordStoreError> {
        validate_identifier(name)?;
        validate_fields(&fields)?;
        let schema = serde_json::to_string(&fields)?;
        validate_size(schema.as_bytes().len())?;
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let existing = tx
            .query_row(
                "SELECT schema_json FROM rks_record_tables WHERE name=?1",
                params![name],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        if let Some(existing) = existing {
            let existing_fields: Vec<FieldSpec> = serde_json::from_str(&existing)?;
            if existing_fields != fields {
                return Err(RecordStoreError::TableSchemaConflict(name.into()));
            }
            tx.commit()?;
            return Ok(true);
        }
        for target in fields
            .iter()
            .filter_map(|field| field.references.as_deref())
        {
            if !table_exists(&tx, target)? {
                return Err(RecordStoreError::TableNotFound(target.into()));
            }
        }
        tx.execute(
            "INSERT INTO rks_record_tables(name,schema_json) VALUES (?1,?2)",
            params![name, schema],
        )?;
        tx.execute(
            "INSERT INTO rks_record_sequences(table_name,next_id) VALUES (?1,1)",
            params![name],
        )?;
        emit(
            &tx,
            "record.table.create",
            name,
            None,
            serde_json::json!({"fields": fields}),
        )?;
        tx.commit()?;
        Ok(false)
    }

    pub fn list_tables(&self) -> Result<Vec<TableSummary>, RecordStoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT name,schema_json FROM rks_record_tables ORDER BY name")?;
        let rows = stmt.query_map([], |r| {
            let n: String = r.get(0)?;
            let s: String = r.get(1)?;
            Ok((n, s))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (name, schema) = row?;
            let fields: Vec<FieldSpec> = serde_json::from_str(&schema)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            out.push(TableSummary {
                name,
                field_count: fields.len(),
            });
        }
        Ok(out)
    }

    pub fn list_events(
        &self,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<EventRecord>, RecordStoreError> {
        if !(1..=1000).contains(&limit) {
            return Err(RecordStoreError::InvalidLimit);
        }
        let mut stmt = self.conn.prepare("SELECT id,ts_utc,kind,table_name,record_id,details_json FROM rks_core_events ORDER BY id DESC LIMIT ?1 OFFSET ?2")?;
        let rows = stmt.query_map(
            params![
                limit as i64,
                i64::try_from(offset).map_err(|_| RecordStoreError::InvalidLimit)?
            ],
            |r| {
                Ok(EventRecord {
                    id: r.get(0)?,
                    ts_utc: r.get(1)?,
                    kind: r.get(2)?,
                    table_name: r.get(3)?,
                    record_id: r.get(4)?,
                    details_json: r.get(5)?,
                })
            },
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn describe_table(&self, name: &str) -> Result<TableDefinition, RecordStoreError> {
        let fields = self.fields(name)?;
        Ok(TableDefinition {
            name: name.into(),
            fields,
        })
    }

    pub fn insert(&mut self, table: &str, data: Value) -> Result<i64, RecordStoreError> {
        let fields = self.fields(table)?;
        validate_record(&data, &fields, false)?;
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Nanos, true);
        let json = serde_json::to_string(&data)?;
        validate_size(json.as_bytes().len())?;
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute("INSERT OR IGNORE INTO rks_record_sequences(table_name,next_id) SELECT ?1,COALESCE(MAX(record_id),0)+1 FROM rks_record_rows WHERE table_name=?1",params![table])?;
        let id: i64 = tx.query_row(
            "SELECT next_id FROM rks_record_sequences WHERE table_name=?1",
            params![table],
            |r| r.get(0),
        )?;
        tx.execute(
            "UPDATE rks_record_sequences SET next_id=next_id+1 WHERE table_name=?1",
            params![table],
        )?;
        tx.execute("INSERT INTO rks_record_rows(table_name,record_id,data_json,created_at,updated_at) VALUES (?1,?2,?3,?4,?4)",params![table,id,json,now])?;
        sync_references(&tx, table, id, &data, &fields)?;
        emit(
            &tx,
            "record.insert",
            table,
            Some(id),
            serde_json::json!({"data":data}),
        )?;
        tx.commit()?;
        Ok(id)
    }

    /// Insert one record under a caller-owned stable key.
    /// An exact retry returns the original record without emitting another event.
    pub fn insert_keyed(
        &mut self,
        table: &str,
        key: &str,
        data: Value,
    ) -> Result<(Record, bool), RecordStoreError> {
        validate_record_key(key)?;
        let fields = self.fields(table)?;
        validate_record(&data, &fields, false)?;
        let json = serde_json::to_string(&data)?;
        validate_size(json.as_bytes().len())?;
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let existing = tx
            .query_row(
                "SELECT record_id FROM rks_record_keys WHERE table_name=?1 AND record_key=?2",
                params![table, key],
                |row| row.get::<_, i64>(0),
            )
            .optional()?;
        if let Some(id) = existing {
            let record = tx
                .query_row(
                    "SELECT record_id,data_json,created_at,updated_at FROM rks_record_rows WHERE table_name=?1 AND record_id=?2",
                    params![table, id],
                    parse_row,
                )
                .optional()?
                .ok_or(RecordStoreError::RecordNotFound(id))?;
            if record.data != data {
                return Err(RecordStoreError::KeyConflict(key.into()));
            }
            tx.commit()?;
            return Ok((record, true));
        }
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Nanos, true);
        tx.execute("INSERT OR IGNORE INTO rks_record_sequences(table_name,next_id) SELECT ?1,COALESCE(MAX(record_id),0)+1 FROM rks_record_rows WHERE table_name=?1",params![table])?;
        let id: i64 = tx.query_row(
            "SELECT next_id FROM rks_record_sequences WHERE table_name=?1",
            params![table],
            |row| row.get(0),
        )?;
        tx.execute(
            "UPDATE rks_record_sequences SET next_id=next_id+1 WHERE table_name=?1",
            params![table],
        )?;
        tx.execute("INSERT INTO rks_record_rows(table_name,record_id,data_json,created_at,updated_at) VALUES (?1,?2,?3,?4,?4)",params![table,id,json,now])?;
        sync_references(&tx, table, id, &data, &fields)?;
        tx.execute(
            "INSERT INTO rks_record_keys(table_name,record_key,record_id) VALUES (?1,?2,?3)",
            params![table, key, id],
        )?;
        emit(
            &tx,
            "record.insert_keyed",
            table,
            Some(id),
            serde_json::json!({"key":key,"data":data}),
        )?;
        tx.commit()?;
        Ok((
            Record {
                id,
                data,
                created_at: now.clone(),
                updated_at: now,
            },
            false,
        ))
    }

    pub fn get_keyed(&self, table: &str, key: &str) -> Result<Option<Record>, RecordStoreError> {
        self.fields(table)?;
        validate_record_key(key)?;
        self.conn
            .query_row(
                "SELECT r.record_id,r.data_json,r.created_at,r.updated_at
                 FROM rks_record_keys k JOIN rks_record_rows r
                   ON r.table_name=k.table_name AND r.record_id=k.record_id
                 WHERE k.table_name=?1 AND k.record_key=?2",
                params![table, key],
                parse_row,
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn get(&self, table: &str, id: i64) -> Result<Option<Record>, RecordStoreError> {
        self.fields(table)?;
        self.row(table, id)
    }

    pub fn list(
        &self,
        table: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<Record>, RecordStoreError> {
        self.fields(table)?;
        if !(1..=1000).contains(&limit) {
            return Err(RecordStoreError::InvalidLimit);
        }
        let mut stmt=self.conn.prepare("SELECT record_id,data_json,created_at,updated_at FROM rks_record_rows WHERE table_name=?1 ORDER BY record_id LIMIT ?2 OFFSET ?3")?;
        let rows = stmt.query_map(
            params![
                table,
                limit as i64,
                i64::try_from(offset).map_err(|_| RecordStoreError::InvalidLimit)?
            ],
            |r| parse_row(r),
        )?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Case-insensitive literal search over serialized row JSON. Result count is
    /// bounded; the baseline scan may inspect all rows when no term matches.
    pub fn search(
        &self,
        table: &str,
        query: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<Record>, RecordStoreError> {
        self.fields(table)?;
        if !(1..=1000).contains(&limit) {
            return Err(RecordStoreError::InvalidLimit);
        }
        let pattern = format!("%{}%", query.to_lowercase());
        let mut stmt = self.conn.prepare("SELECT record_id,data_json,created_at,updated_at FROM rks_record_rows WHERE table_name=?1 AND lower(data_json) LIKE ?2 ORDER BY record_id LIMIT ?3 OFFSET ?4")?;
        let rows = stmt.query_map(
            params![
                table,
                pattern,
                limit as i64,
                i64::try_from(offset).map_err(|_| RecordStoreError::InvalidLimit)?
            ],
            |r| parse_row(r),
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn update(
        &mut self,
        table: &str,
        id: i64,
        patch: Value,
    ) -> Result<Record, RecordStoreError> {
        self.update_inner(table, id, patch, None)
    }

    pub fn update_if_current(
        &mut self,
        table: &str,
        id: i64,
        patch: Value,
        expected_updated_at: &str,
    ) -> Result<Record, RecordStoreError> {
        self.update_inner(table, id, patch, Some(expected_updated_at))
    }

    fn update_inner(
        &mut self,
        table: &str,
        id: i64,
        patch: Value,
        expected_updated_at: Option<&str>,
    ) -> Result<Record, RecordStoreError> {
        let fields = self.fields(table)?;
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let old: Record = tx.query_row("SELECT record_id,data_json,created_at,updated_at FROM rks_record_rows WHERE table_name=?1 AND record_id=?2",params![table,id],|r|parse_row(r)).optional()?.ok_or(RecordStoreError::RecordNotFound(id))?;
        if let Some(expected) = expected_updated_at {
            if old.updated_at != expected {
                return Err(RecordStoreError::Conflict(expected.into()));
            }
        }
        let mut merged = old.data.as_object().cloned().unwrap_or_default();
        let p = patch.as_object().ok_or_else(|| {
            RecordStoreError::InvalidRecord("record must be a JSON object".into())
        })?;
        for (k, v) in p {
            merged.insert(k.clone(), v.clone());
        }
        let data = Value::Object(merged);
        validate_record(&data, &fields, false)?;
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Nanos, true);
        let json = serde_json::to_string(&data)?;
        validate_size(json.as_bytes().len())?;
        tx.execute("UPDATE rks_record_rows SET data_json=?1,updated_at=?2 WHERE table_name=?3 AND record_id=?4",params![json,now,table,id])?;
        sync_references(&tx, table, id, &data, &fields)?;
        emit(
            &tx,
            "record.update",
            table,
            Some(id),
            serde_json::json!({"patch":patch}),
        )?;
        tx.commit()?;
        Ok(Record {
            id,
            data,
            created_at: old.created_at,
            updated_at: now,
        })
    }

    pub fn delete(&mut self, table: &str, id: i64) -> Result<(), RecordStoreError> {
        self.fields(table)?;
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if tx
            .query_row(
                "SELECT 1 FROM rks_record_references WHERE target_table=?1 AND target_id=?2 LIMIT 1",
                params![table, id],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
            .is_some()
        {
            return Err(RecordStoreError::RecordReferenced(table.into(), id));
        }
        let n = tx.execute(
            "DELETE FROM rks_record_rows WHERE table_name=?1 AND record_id=?2",
            params![table, id],
        )?;
        if n == 0 {
            return Err(RecordStoreError::RecordNotFound(id));
        }
        emit(&tx, "record.delete", table, Some(id), serde_json::json!({}))?;
        tx.commit()?;
        Ok(())
    }

    fn fields(&self, n: &str) -> Result<Vec<FieldSpec>, RecordStoreError> {
        let s: String = self
            .conn
            .query_row(
                "SELECT schema_json FROM rks_record_tables WHERE name=?1",
                params![n],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| RecordStoreError::TableNotFound(n.into()))?;
        Ok(serde_json::from_str(&s)?)
    }
    fn row(&self, t: &str, id: i64) -> Result<Option<Record>, RecordStoreError> {
        self.conn.query_row("SELECT record_id,data_json,created_at,updated_at FROM rks_record_rows WHERE table_name=?1 AND record_id=?2",params![t,id],|r|parse_row(r)).optional().map_err(Into::into)
    }
}

fn table_exists(conn: &Connection, name: &str) -> Result<bool, RecordStoreError> {
    Ok(conn
        .query_row(
            "SELECT 1 FROM rks_record_tables WHERE name=?1",
            params![name],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
        .is_some())
}

fn sync_references(
    tx: &rusqlite::Transaction<'_>,
    table: &str,
    id: i64,
    data: &Value,
    fields: &[FieldSpec],
) -> Result<(), RecordStoreError> {
    tx.execute(
        "DELETE FROM rks_record_references WHERE source_table=?1 AND source_id=?2",
        params![table, id],
    )?;
    let values = data.as_object().expect("validated record object");
    for field in fields.iter().filter(|field| field.references.is_some()) {
        let Some(target_id) = values.get(&field.name).and_then(Value::as_i64) else {
            continue;
        };
        let target = field.references.as_deref().unwrap();
        if tx
            .query_row(
                "SELECT 1 FROM rks_record_rows WHERE table_name=?1 AND record_id=?2",
                params![target, target_id],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
            .is_none()
        {
            return Err(RecordStoreError::InvalidRecord(format!(
                "field {} references missing record {target}:{target_id}",
                field.name
            )));
        }
        tx.execute(
            "INSERT INTO rks_record_references(source_table,source_id,field_name,target_table,target_id) VALUES (?1,?2,?3,?4,?5)",
            params![table, id, field.name, target, target_id],
        )?;
    }
    Ok(())
}

fn parse_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Record> {
    Ok(Record {
        id: r.get(0)?,
        data: serde_json::from_str(&r.get::<_, String>(1)?).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(1, rusqlite::types::Type::Text, Box::new(e))
        })?,
        created_at: r.get(2)?,
        updated_at: r.get(3)?,
    })
}
fn validate_size(size: usize) -> Result<(), RecordStoreError> {
    if size > MAX_JSON_BYTES {
        return Err(RecordStoreError::InvalidRecord(format!(
            "JSON payload exceeds {} bytes",
            MAX_JSON_BYTES
        )));
    }
    Ok(())
}
fn emit(
    tx: &rusqlite::Transaction<'_>,
    kind: &str,
    table: &str,
    id: Option<i64>,
    details: Value,
) -> Result<(), RecordStoreError> {
    tx.execute("INSERT INTO rks_core_events(ts_utc,kind,table_name,record_id,details_json) VALUES (?1,?2,?3,?4,?5)",params![Utc::now().to_rfc3339(),kind,table,id,serde_json::to_string(&details)?])?;
    Ok(())
}
fn validate_identifier(s: &str) -> Result<(), RecordStoreError> {
    if s.is_empty()
        || s.len() > 64
        || !s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        || s.as_bytes()[0].is_ascii_digit()
    {
        return Err(RecordStoreError::InvalidIdentifier(s.into()));
    }
    Ok(())
}

fn validate_record_key(key: &str) -> Result<(), RecordStoreError> {
    if key.is_empty() || key.len() > 256 || key.chars().any(char::is_control) {
        return Err(RecordStoreError::InvalidKey);
    }
    Ok(())
}
fn validate_fields(fields: &[FieldSpec]) -> Result<(), RecordStoreError> {
    let mut seen = std::collections::HashSet::new();
    for f in fields {
        validate_identifier(&f.name)?;
        if !seen.insert(&f.name) {
            return Err(RecordStoreError::InvalidRecord(format!(
                "duplicate field: {}",
                f.name
            )));
        }
        if let Some(target) = &f.references {
            validate_identifier(target)?;
            if f.field_type != FieldType::Integer {
                return Err(RecordStoreError::InvalidRecord(format!(
                    "reference field {} must be integer",
                    f.name
                )));
            }
        }
    }
    Ok(())
}
fn validate_record(
    v: &Value,
    fields: &[FieldSpec],
    _partial: bool,
) -> Result<(), RecordStoreError> {
    let o = v
        .as_object()
        .ok_or_else(|| RecordStoreError::InvalidRecord("record must be a JSON object".into()))?;
    let known: std::collections::HashSet<_> = fields.iter().map(|f| f.name.as_str()).collect();
    for k in o.keys() {
        if !known.contains(k.as_str()) {
            return Err(RecordStoreError::InvalidRecord(format!(
                "unknown field: {k}"
            )));
        }
    }
    for f in fields {
        match o.get(&f.name) {
            None if f.required => {
                return Err(RecordStoreError::InvalidRecord(format!(
                    "missing required field: {}",
                    f.name
                )))
            }
            None => continue,
            Some(x) if x.is_null() && !f.required => continue,
            Some(x) => {
                let ok = match f.field_type {
                    FieldType::Text => x.is_string(),
                    FieldType::Integer => x.as_i64().is_some(),
                    FieldType::Number => x.as_f64().is_some(),
                    FieldType::Boolean => x.is_boolean(),
                };
                if !ok {
                    return Err(RecordStoreError::InvalidRecord(format!(
                        "field {} has wrong type",
                        f.name
                    )));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;
    fn fields() -> Vec<FieldSpec> {
        vec![
            FieldSpec {
                name: "name".into(),
                field_type: FieldType::Text,
                required: true,
                references: None,
            },
            FieldSpec {
                name: "done".into(),
                field_type: FieldType::Boolean,
                required: false,
                references: None,
            },
        ]
    }
    #[test]
    fn crud_persists_and_events() {
        let f = NamedTempFile::new().unwrap();
        {
            let mut s = RecordStore::open(f.path()).unwrap();
            s.create_table("tasks", fields()).unwrap();
            let id = s
                .insert("tasks", serde_json::json!({"name":"one"}))
                .unwrap();
            assert_eq!(s.get("tasks", id).unwrap().unwrap().data["name"], "one");
            s.update("tasks", id, serde_json::json!({"done":true}))
                .unwrap();
            s.delete("tasks", id).unwrap();
        }
        let s = RecordStore::open(f.path()).unwrap();
        assert!(s.list("tasks", 10, 0).unwrap().is_empty());
        let n: i64 = s
            .conn
            .query_row("SELECT count(*) FROM rks_core_events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 4)
    }

    #[test]
    fn ensure_table_is_concurrent_exact_schema_replay() {
        use std::sync::{Arc, Barrier};

        let f = NamedTempFile::new().unwrap();
        drop(RecordStore::open(f.path()).unwrap());
        let path = f.path().to_path_buf();
        let barrier = Arc::new(Barrier::new(3));
        let mut handles = Vec::new();
        for _ in 0..2 {
            let path = path.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let mut store = RecordStore::open(path).unwrap();
                barrier.wait();
                store.ensure_table("tasks", fields()).unwrap()
            }));
        }
        barrier.wait();
        let mut replayed = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();
        replayed.sort();
        assert_eq!(replayed, vec![false, true]);

        let mut store = RecordStore::open(f.path()).unwrap();
        let events = store
            .list_events(100, 0)
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == "record.table.create")
            .count();
        assert_eq!(events, 1);
        let mut changed = fields();
        changed[1].required = true;
        assert!(matches!(
            store.ensure_table("tasks", changed),
            Err(RecordStoreError::TableSchemaConflict(_))
        ));
        assert_eq!(store.describe_table("tasks").unwrap().fields, fields());
    }

    #[test]
    fn keyed_insert_replays_across_connections_and_rejects_changed_data() {
        let f = NamedTempFile::new().unwrap();
        let first_record;
        {
            let mut first = RecordStore::open(f.path()).unwrap();
            first.create_table("tasks", fields()).unwrap();
            let (record, replayed) = first
                .insert_keyed(
                    "tasks",
                    "source:request-1",
                    serde_json::json!({"name":"one"}),
                )
                .unwrap();
            assert!(!replayed);
            assert_eq!(
                first.get_keyed("tasks", "source:request-1").unwrap(),
                Some(record.clone())
            );
            first_record = record;
        }
        let mut second = RecordStore::open(f.path()).unwrap();
        let events_before = second.list_events(100, 0).unwrap().len();
        let (replayed_record, replayed) = second
            .insert_keyed(
                "tasks",
                "source:request-1",
                serde_json::json!({"name":"one"}),
            )
            .unwrap();
        assert!(replayed);
        assert_eq!(replayed_record, first_record);
        assert_eq!(second.list_events(100, 0).unwrap().len(), events_before);
        assert!(matches!(
            second.insert_keyed(
                "tasks",
                "source:request-1",
                serde_json::json!({"name":"changed"})
            ),
            Err(RecordStoreError::KeyConflict(_))
        ));
        assert_eq!(second.list("tasks", 10, 0).unwrap(), vec![first_record]);
    }

    #[test]
    fn keyed_insert_validates_keys_and_rolls_back_event_failure() {
        let f = NamedTempFile::new().unwrap();
        let mut store = RecordStore::open(f.path()).unwrap();
        store.create_table("tasks", fields()).unwrap();
        for key in ["", "bad\nkey", &"x".repeat(257)] {
            assert!(matches!(
                store.insert_keyed("tasks", key, serde_json::json!({"name":"one"})),
                Err(RecordStoreError::InvalidKey)
            ));
        }
        store.conn.execute("CREATE TRIGGER fail_keyed_insert BEFORE INSERT ON rks_core_events WHEN NEW.kind='record.insert_keyed' BEGIN SELECT RAISE(ABORT, 'injected'); END",[]).unwrap();
        assert!(store
            .insert_keyed("tasks", "stable", serde_json::json!({"name":"rolled back"}))
            .is_err());
        assert!(store.get_keyed("tasks", "stable").unwrap().is_none());
        assert!(store.list("tasks", 10, 0).unwrap().is_empty());
    }
    #[test]
    fn rejects_bad_records() {
        let f = NamedTempFile::new().unwrap();
        let mut s = RecordStore::open(f.path()).unwrap();
        s.create_table("tasks", fields()).unwrap();
        assert!(s.insert("tasks", serde_json::json!({"name":3})).is_err());
        assert!(s
            .insert("tasks", serde_json::json!({"name":"x","bad":1}))
            .is_err());
        assert!(s.create_table("bad-name", vec![]).is_err());
    }
    #[test]
    fn event_failure_rolls_back_and_events_are_immutable() {
        let f = NamedTempFile::new().unwrap();
        let mut s = RecordStore::open(f.path()).unwrap();
        s.create_table("tasks", fields()).unwrap();
        s.conn.execute("CREATE TRIGGER fail_record_insert BEFORE INSERT ON rks_core_events WHEN NEW.kind='record.insert' BEGIN SELECT RAISE(ABORT, 'injected'); END",[]).unwrap();
        assert!(s
            .insert("tasks", serde_json::json!({"name":"rolled back"}))
            .is_err());
        assert!(s.list("tasks", 10, 0).unwrap().is_empty());
        assert!(s
            .conn
            .execute(
                "UPDATE rks_core_events SET kind='changed' WHERE kind='record.table.create'",
                []
            )
            .is_err());
        assert!(s.conn.execute("DELETE FROM rks_core_events", []).is_err());
    }
    #[test]
    fn stale_update_is_rejected_without_mutation() {
        let f = NamedTempFile::new().unwrap();
        let mut s = RecordStore::open(f.path()).unwrap();
        s.create_table("tasks", fields()).unwrap();
        let id = s
            .insert("tasks", serde_json::json!({"name":"one"}))
            .unwrap();
        let before = s.get("tasks", id).unwrap().unwrap();
        let events_before = s.list_events(100, 0).unwrap().len();
        assert!(matches!(
            s.update_if_current("tasks", id, serde_json::json!({"name":"two"}), "stale"),
            Err(RecordStoreError::Conflict(_))
        ));
        assert_eq!(s.get("tasks", id).unwrap().unwrap(), before);
        assert_eq!(s.list_events(100, 0).unwrap().len(), events_before);
    }

    fn reference_field(target: &str) -> FieldSpec {
        FieldSpec {
            name: "parent_id".into(),
            field_type: FieldType::Integer,
            required: false,
            references: Some(target.into()),
        }
    }

    #[test]
    fn reference_schema_is_validated_and_serde_compatible() {
        let old: FieldSpec = serde_json::from_value(serde_json::json!({
            "name": "legacy",
            "field_type": "text",
            "required": false
        }))
        .unwrap();
        assert_eq!(old.references, None);
        assert!(serde_json::to_value(&old)
            .unwrap()
            .get("references")
            .is_none());

        let f = NamedTempFile::new().unwrap();
        let mut store = RecordStore::open(f.path()).unwrap();
        assert!(matches!(
            store.create_table("children", vec![reference_field("missing")]),
            Err(RecordStoreError::TableNotFound(_))
        ));
        store.create_table("parents", fields()).unwrap();
        let mut invalid = reference_field("parents");
        invalid.field_type = FieldType::Text;
        assert!(matches!(
            store.create_table("bad_refs", vec![invalid]),
            Err(RecordStoreError::InvalidRecord(_))
        ));
        store
            .create_table("children", vec![reference_field("parents")])
            .unwrap();
        assert_eq!(
            store.describe_table("children").unwrap().fields[0].references,
            Some("parents".into())
        );
    }

    #[test]
    fn references_restrict_delete_across_connections_and_release_targets() {
        let f = NamedTempFile::new().unwrap();
        let mut first = RecordStore::open(f.path()).unwrap();
        first.create_table("parents", fields()).unwrap();
        first
            .create_table("children", vec![reference_field("parents")])
            .unwrap();
        let one = first
            .insert("parents", serde_json::json!({"name":"one"}))
            .unwrap();
        let two = first
            .insert("parents", serde_json::json!({"name":"two"}))
            .unwrap();
        assert!(matches!(
            first.insert("children", serde_json::json!({"parent_id":999})),
            Err(RecordStoreError::InvalidRecord(_))
        ));
        let child = first
            .insert("children", serde_json::json!({"parent_id":one}))
            .unwrap();
        let mut second = RecordStore::open(f.path()).unwrap();
        assert!(matches!(
            second.delete("parents", one),
            Err(RecordStoreError::RecordReferenced(_, _))
        ));

        first
            .update("children", child, serde_json::json!({"parent_id":two}))
            .unwrap();
        second.delete("parents", one).unwrap();
        assert!(matches!(
            second.delete("parents", two),
            Err(RecordStoreError::RecordReferenced(_, _))
        ));
        first
            .update("children", child, serde_json::json!({"parent_id":null}))
            .unwrap();
        second.delete("parents", two).unwrap();
    }

    #[test]
    fn event_failure_rolls_back_row_and_reference_edges() {
        let f = NamedTempFile::new().unwrap();
        let mut store = RecordStore::open(f.path()).unwrap();
        store.create_table("parents", fields()).unwrap();
        store
            .create_table("children", vec![reference_field("parents")])
            .unwrap();
        let one = store
            .insert("parents", serde_json::json!({"name":"one"}))
            .unwrap();
        let two = store
            .insert("parents", serde_json::json!({"name":"two"}))
            .unwrap();
        let child = store
            .insert("children", serde_json::json!({"parent_id":one}))
            .unwrap();
        store.conn.execute("CREATE TRIGGER fail_reference_update BEFORE INSERT ON rks_core_events WHEN NEW.kind='record.update' BEGIN SELECT RAISE(ABORT, 'injected'); END", []).unwrap();

        assert!(store
            .update("children", child, serde_json::json!({"parent_id":two}))
            .is_err());
        assert_eq!(
            store.get("children", child).unwrap().unwrap().data["parent_id"],
            one
        );
        store.delete("parents", two).unwrap();
        assert!(matches!(
            store.delete("parents", one),
            Err(RecordStoreError::RecordReferenced(_, _))
        ));
    }
}
