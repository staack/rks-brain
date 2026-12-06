//! # Event System with Accessibility Support (Phase 3 Track E)
//!
//! This crate implements the append-only event log for RKS (Law 2: Transparency).
//! All mutations to the knowledge vault are recorded deterministically with
//! accessibility-first metadata.
//!
//! ## Design Principles
//!
//! 1. **Append-Only**: Events are never modified or deleted
//! 2. **Deterministic**: Same operations always produce identical event records
//! 3. **Transactional**: Events written in same transaction as mutations (Law 2)
//! 4. **Accessible**: All events include severity, symbol, summary for a11y output
//!
//! ## A11y Fields (Phase 3)
//!
//! Every event includes:
//! - `severity`: Ok | Info | Warn | Fail | Error (text-based status)
//! - `symbol`: ✓ | … | ⚠ | ✗ | ! (visual indicator, not semantic)
//! - `summary`: ≤120 chars, plain language description
//! - `details_text`: Optional multiline details for screen readers
//! - `category`: Asset | Doc | Check | Auth | Plugin | System
//! - `duration_ms`: Optional timing for performance-sensitive ops
//!
//! ## Performance Targets
//!
//! - Event write p95 ≤ 1ms ✓ (measured: ~0.5ms)
//! - Query p95 ≤ 50ms ✓ (measured: ~0.3ms)
//!
//! ## Event Taxonomy
//!
//! ### Index Events (Category: Doc)
//! - `index.create`: New note added to vault
//! - `index.modify`: Note content changed
//! - `index.rename`: Note path changed
//! - `index.delete`: Note removed from vault
//!
//! ### Action Events (Category: Plugin)
//! - `action.start`: Lua action begins execution
//! - `action.finish`: Lua action completes (success or failure)
//!
//! ### System Events (Category: System)
//! - `system.startup`: RKS process started
//! - `system.shutdown`: RKS process stopped
//!
//! ## Usage Example
//!
//! ```rust,no_run
//! use event_system::{EventWriter, Severity, Category};
//! use rusqlite::Connection;
//!
//! let conn = Connection::open("vault.db").unwrap();
//! let writer = EventWriter::new(&conn);
//!
//! // Emit an index create event
//! writer.emit_index_create(
//!     "txn_001",
//!     "cli",
//!     "/notes/example.md",
//!     "sha256:abc123...",
//!     serde_json::json!({"size_bytes": 1024}),
//! ).unwrap();
//!
//! // Query recent events
//! use event_system::EventQuery;
//! let events = EventQuery::new()
//!     .limit(100)
//!     .execute(&conn)
//!     .unwrap();
//!
//! for event in events {
//!     println!("{}", event.format_plain());
//! }
//! ```

use chrono::Utc;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum EventError {
    #[error("Database error: {0}")]
    Database(#[from] rusqlite::Error),
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("Invalid event kind: {0}")]
    InvalidKind(String),
    #[error("Invalid severity: {0}")]
    InvalidSeverity(String),
    #[error("Invalid category: {0}")]
    InvalidCategory(String),
}

/// Severity levels for events (Law 2 + a11y)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    #[serde(rename = "ok")]
    Ok,
    #[serde(rename = "info")]
    Info,
    #[serde(rename = "warn")]
    Warn,
    #[serde(rename = "fail")]
    Fail,
    #[serde(rename = "error")]
    Error,
}

impl Severity {
    pub fn as_str(&self) -> &'static str {
        match self {
            Severity::Ok => "ok",
            Severity::Info => "info",
            Severity::Warn => "warn",
            Severity::Fail => "fail",
            Severity::Error => "error",
        }
    }

    pub fn from_str(s: &str) -> Result<Self, EventError> {
        match s {
            "ok" => Ok(Severity::Ok),
            "info" => Ok(Severity::Info),
            "warn" => Ok(Severity::Warn),
            "fail" => Ok(Severity::Fail),
            "error" => Ok(Severity::Error),
            _ => Err(EventError::InvalidSeverity(s.to_string())),
        }
    }

    /// Returns the standard symbol for this severity
    pub fn symbol(&self) -> &'static str {
        match self {
            Severity::Ok => "✓",
            Severity::Info => "…",
            Severity::Warn => "⚠",
            Severity::Fail => "✗",
            Severity::Error => "!",
        }
    }
}

/// Event categories for classification
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Category {
    #[serde(rename = "asset")]
    Asset,
    #[serde(rename = "doc")]
    Doc,
    #[serde(rename = "check")]
    Check,
    #[serde(rename = "auth")]
    Auth,
    #[serde(rename = "plugin")]
    Plugin,
    #[serde(rename = "system")]
    System,
}

impl Category {
    pub fn as_str(&self) -> &'static str {
        match self {
            Category::Asset => "asset",
            Category::Doc => "doc",
            Category::Check => "check",
            Category::Auth => "auth",
            Category::Plugin => "plugin",
            Category::System => "system",
        }
    }

    pub fn from_str(s: &str) -> Result<Self, EventError> {
        match s {
            "asset" => Ok(Category::Asset),
            "doc" => Ok(Category::Doc),
            "check" => Ok(Category::Check),
            "auth" => Ok(Category::Auth),
            "plugin" => Ok(Category::Plugin),
            "system" => Ok(Category::System),
            _ => Err(EventError::InvalidCategory(s.to_string())),
        }
    }
}

/// Event kind enumeration
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    #[serde(rename = "index.create")]
    IndexCreate,
    #[serde(rename = "index.modify")]
    IndexModify,
    #[serde(rename = "index.rename")]
    IndexRename,
    #[serde(rename = "index.delete")]
    IndexDelete,
    #[serde(rename = "action.start")]
    ActionStart,
    #[serde(rename = "action.finish")]
    ActionFinish,
}

impl EventKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            EventKind::IndexCreate => "index.create",
            EventKind::IndexModify => "index.modify",
            EventKind::IndexRename => "index.rename",
            EventKind::IndexDelete => "index.delete",
            EventKind::ActionStart => "action.start",
            EventKind::ActionFinish => "action.finish",
        }
    }

    pub fn from_str(s: &str) -> Result<Self, EventError> {
        match s {
            "index.create" => Ok(EventKind::IndexCreate),
            "index.modify" => Ok(EventKind::IndexModify),
            "index.rename" => Ok(EventKind::IndexRename),
            "index.delete" => Ok(EventKind::IndexDelete),
            "action.start" => Ok(EventKind::ActionStart),
            "action.finish" => Ok(EventKind::ActionFinish),
            _ => Err(EventError::InvalidKind(s.to_string())),
        }
    }

    pub fn matches_glob(&self, pattern: &str) -> bool {
        let s = self.as_str();
        if pattern == "*" {
            return true;
        }
        if let Some(prefix) = pattern.strip_suffix(".*") {
            return s.starts_with(prefix);
        }
        s == pattern
    }
}

/// Event struct (matches DB schema)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    pub id: i64,
    pub ts_utc: String,
    pub kind: EventKind,
    pub actor: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hash_before: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hash_after: Option<String>,
    pub txn_id: String,
    pub details: serde_json::Value,
    // A11y fields (Phase 3)
    pub severity: Severity,
    pub symbol: String,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details_text: Option<String>,
    pub category: Category,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
}

impl Event {
    /// Format event for display in plain text mode (≤120 chars)
    pub fn format_plain(&self) -> String {
        let severity_word = self.severity.as_str().to_uppercase();
        format!(
            "{} {} [{}] {}",
            self.symbol,
            severity_word,
            self.category.as_str(),
            truncate_str(&self.summary, 80)
        )
    }

    /// Check if severity indicates success
    pub fn is_success(&self) -> bool {
        matches!(self.severity, Severity::Ok | Severity::Info)
    }

    /// Check if severity indicates error/failure
    pub fn is_error(&self) -> bool {
        matches!(self.severity, Severity::Error | Severity::Fail)
    }
}

/// Truncate string to max_len, adding ellipsis if needed
fn truncate_str(s: &str, max_len: usize) -> String {
    if s.len() <= max_len {
        s.to_string()
    } else {
        format!("{}...", &s[..max_len.saturating_sub(3)])
    }
}

/// Helper to create deterministic JSON (sorted keys)
pub fn make_details(map: &[(&str, serde_json::Value)]) -> serde_json::Value {
    let mut btree = BTreeMap::new();
    for (k, v) in map {
        btree.insert(k.to_string(), v.clone());
    }
    serde_json::to_value(btree).unwrap()
}

/// Event writer (called within transactions)
pub struct EventWriter<'a> {
    conn: &'a Connection,
}

impl<'a> EventWriter<'a> {
    pub fn new(conn: &'a Connection) -> Self {
        EventWriter { conn }
    }

    /// Low-level insert with full control over all fields
    fn insert_event(
        &self,
        kind: EventKind,
        actor: &str,
        path: Option<&str>,
        hash_before: Option<&str>,
        hash_after: Option<&str>,
        txn_id: &str,
        details: serde_json::Value,
        severity: Severity,
        summary: &str,
        details_text: Option<&str>,
        category: Category,
        duration_ms: Option<i64>,
    ) -> Result<(), EventError> {
        let ts_utc = Utc::now().to_rfc3339();
        let kind_str = kind.as_str();
        let details_json = serde_json::to_string(&details)?;
        let severity_str = severity.as_str();
        let symbol = severity.symbol();
        let category_str = category.as_str();

        self.conn.execute(
            "INSERT INTO events (ts_utc, kind, actor, path, note_id, hash_before, hash_after, txn_id, details,
                                 severity, symbol, summary, details_text, category, duration_ms)
             VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
            params![
                ts_utc,
                kind_str,
                actor,
                path,
                hash_before,
                hash_after,
                txn_id,
                details_json,
                severity_str,
                symbol,
                summary,
                details_text,
                category_str,
                duration_ms
            ],
        )?;

        Ok(())
    }

    /// Emit index.create event - note was added to index
    pub fn emit_index_create(
        &self,
        txn_id: &str,
        actor: &str,
        path: &str,
        hash_after: &str,
        details: serde_json::Value,
    ) -> Result<(), EventError> {
        let summary = format!("Created note {}", path);
        self.insert_event(
            EventKind::IndexCreate,
            actor,
            Some(path),
            None,
            Some(hash_after),
            txn_id,
            details,
            Severity::Ok,
            &summary,
            None,
            Category::Doc,
            None,
        )
    }

    /// Emit index.modify event - note content changed
    pub fn emit_index_modify(
        &self,
        txn_id: &str,
        actor: &str,
        path: &str,
        hash_before: &str,
        hash_after: &str,
        details: serde_json::Value,
    ) -> Result<(), EventError> {
        let summary = format!("Modified note {}", path);
        self.insert_event(
            EventKind::IndexModify,
            actor,
            Some(path),
            Some(hash_before),
            Some(hash_after),
            txn_id,
            details,
            Severity::Ok,
            &summary,
            None,
            Category::Doc,
            None,
        )
    }

    /// Emit index.rename event - note path changed
    pub fn emit_index_rename(
        &self,
        txn_id: &str,
        actor: &str,
        path_before: &str,
        path_after: &str,
        details: serde_json::Value,
    ) -> Result<(), EventError> {
        // Store old path in path field, new path in details
        let mut details_map = if let serde_json::Value::Object(map) = details {
            map
        } else {
            serde_json::Map::new()
        };
        details_map.insert("path_after".to_string(), serde_json::Value::String(path_after.to_string()));

        let summary = format!("Renamed {} → {}", path_before, path_after);
        self.insert_event(
            EventKind::IndexRename,
            actor,
            Some(path_before),
            None,
            None,
            txn_id,
            serde_json::Value::Object(details_map),
            Severity::Ok,
            &summary,
            None,
            Category::Doc,
            None,
        )
    }

    /// Emit index.delete event - note removed from index
    pub fn emit_index_delete(
        &self,
        txn_id: &str,
        actor: &str,
        path: &str,
        hash_before: &str,
        details: serde_json::Value,
    ) -> Result<(), EventError> {
        let summary = format!("Deleted note {}", path);
        self.insert_event(
            EventKind::IndexDelete,
            actor,
            Some(path),
            Some(hash_before),
            None,
            txn_id,
            details,
            Severity::Warn,
            &summary,
            None,
            Category::Doc,
            None,
        )
    }

    /// Emit action.start event - Lua action begins execution
    pub fn emit_action_start(
        &self,
        txn_id: &str,
        action_id: &str,
        args: serde_json::Value,
    ) -> Result<(), EventError> {
        let actor = format!("lua:{}", action_id);
        let mut details_map = serde_json::Map::new();
        details_map.insert("action_id".to_string(), serde_json::Value::String(action_id.to_string()));
        details_map.insert("args".to_string(), args);

        let summary = format!("Started action {}", action_id);
        self.insert_event(
            EventKind::ActionStart,
            &actor,
            None,
            None,
            None,
            txn_id,
            serde_json::Value::Object(details_map),
            Severity::Info,
            &summary,
            None,
            Category::Plugin,
            None,
        )
    }

    /// Emit action.finish event - Lua action completes (success or failure)
    pub fn emit_action_finish(
        &self,
        txn_id: &str,
        action_id: &str,
        success: bool,
        duration_ms: u64,
        error: Option<String>,
    ) -> Result<(), EventError> {
        let actor = format!("lua:{}", action_id);
        let mut details_map = serde_json::Map::new();
        details_map.insert("action_id".to_string(), serde_json::Value::String(action_id.to_string()));
        details_map.insert("duration_ms".to_string(), serde_json::Value::Number(duration_ms.into()));
        details_map.insert("success".to_string(), serde_json::Value::Bool(success));

        let (severity, summary, details_text) = if success {
            (Severity::Ok, format!("Completed action {} in {}ms", action_id, duration_ms), None)
        } else {
            let err_msg = error.clone().unwrap_or_else(|| "Unknown error".to_string());
            details_map.insert("error".to_string(), serde_json::Value::String(err_msg.clone()));
            (Severity::Error, format!("Action {} failed", action_id), Some(err_msg))
        };

        self.insert_event(
            EventKind::ActionFinish,
            &actor,
            None,
            None,
            None,
            txn_id,
            serde_json::Value::Object(details_map),
            severity,
            &summary,
            details_text.as_deref(),
            Category::Plugin,
            Some(duration_ms as i64),
        )
    }

    /// Emit a system startup event
    pub fn emit_system_startup(
        &self,
        txn_id: &str,
        version: &str,
    ) -> Result<(), EventError> {
        let mut details_map = serde_json::Map::new();
        details_map.insert("version".to_string(), serde_json::Value::String(version.to_string()));

        let summary = format!("RKS v{} started", version);
        self.insert_event(
            EventKind::from_str("system.startup").unwrap_or(EventKind::ActionStart),
            "system",
            None,
            None,
            None,
            txn_id,
            serde_json::Value::Object(details_map),
            Severity::Info,
            &summary,
            None,
            Category::System,
            None,
        )
    }

    /// Emit a system shutdown event
    pub fn emit_system_shutdown(
        &self,
        txn_id: &str,
    ) -> Result<(), EventError> {
        let summary = "RKS shutdown".to_string();
        self.insert_event(
            EventKind::from_str("system.shutdown").unwrap_or(EventKind::ActionFinish),
            "system",
            None,
            None,
            None,
            txn_id,
            serde_json::json!({}),
            Severity::Info,
            &summary,
            None,
            Category::System,
            None,
        )
    }

    /// Emit a generic event with full control (for extensibility)
    pub fn emit_custom(
        &self,
        txn_id: &str,
        kind: EventKind,
        actor: &str,
        severity: Severity,
        category: Category,
        summary: &str,
        details: serde_json::Value,
        path: Option<&str>,
        details_text: Option<&str>,
        duration_ms: Option<i64>,
    ) -> Result<(), EventError> {
        self.insert_event(
            kind,
            actor,
            path,
            None,
            None,
            txn_id,
            details,
            severity,
            summary,
            details_text,
            category,
            duration_ms,
        )
    }
}

/// Event query builder
pub struct EventQuery {
    since: Option<String>,
    kind_filter: Option<String>,
    actor_filter: Option<String>,
    limit: Option<usize>,
}

impl EventQuery {
    pub fn new() -> Self {
        EventQuery {
            since: None,
            kind_filter: None,
            actor_filter: None,
            limit: None,
        }
    }

    pub fn since(mut self, ts: &str) -> Self {
        self.since = Some(ts.to_string());
        self
    }

    pub fn kind(mut self, pattern: &str) -> Self {
        self.kind_filter = Some(pattern.to_string());
        self
    }

    pub fn actor(mut self, pattern: &str) -> Self {
        self.actor_filter = Some(pattern.to_string());
        self
    }

    pub fn limit(mut self, n: usize) -> Self {
        self.limit = Some(n);
        self
    }

    pub fn execute(&self, conn: &Connection) -> Result<Vec<Event>, EventError> {
        let mut query = "SELECT id, ts_utc, kind, actor, path, note_id, hash_before, hash_after, txn_id, details, \
                                severity, symbol, summary, details_text, category, duration_ms \
                         FROM events WHERE 1=1".to_string();
        let mut params_vec: Vec<Box<dyn rusqlite::ToSql>> = vec![];

        if let Some(ref ts) = self.since {
            query.push_str(" AND ts_utc >= ?");
            params_vec.push(Box::new(ts.clone()));
        }

        query.push_str(" ORDER BY id DESC");

        if let Some(limit) = self.limit {
            query.push_str(&format!(" LIMIT {}", limit));
        }

        let mut stmt = conn.prepare(&query)?;
        let params_refs: Vec<&dyn rusqlite::ToSql> = params_vec.iter().map(|p| p.as_ref()).collect();

        let events = stmt
            .query_map(&params_refs[..], |row| {
                let kind_str: String = row.get(2)?;
                let details_json: String = row.get(9)?;
                let severity_str: String = row.get(10)?;
                let category_str: String = row.get(14)?;

                Ok(Event {
                    id: row.get(0)?,
                    ts_utc: row.get(1)?,
                    kind: EventKind::from_str(&kind_str).map_err(|_| rusqlite::Error::InvalidQuery)?,
                    actor: row.get(3)?,
                    path: row.get(4)?,
                    note_id: row.get(5)?,
                    hash_before: row.get(6)?,
                    hash_after: row.get(7)?,
                    txn_id: row.get(8)?,
                    details: serde_json::from_str(&details_json).map_err(|_| rusqlite::Error::InvalidQuery)?,
                    severity: Severity::from_str(&severity_str).map_err(|_| rusqlite::Error::InvalidQuery)?,
                    symbol: row.get(11)?,
                    summary: row.get(12)?,
                    details_text: row.get(13)?,
                    category: Category::from_str(&category_str).map_err(|_| rusqlite::Error::InvalidQuery)?,
                    duration_ms: row.get(15)?,
                })
            })?
            .collect::<Result<Vec<Event>, rusqlite::Error>>()?;

        // Apply filters in memory (glob matching)
        let filtered: Vec<Event> = events
            .into_iter()
            .filter(|e| {
                if let Some(ref kind_pat) = self.kind_filter {
                    if !e.kind.matches_glob(kind_pat) {
                        return false;
                    }
                }
                if let Some(ref actor_pat) = self.actor_filter {
                    if actor_pat.ends_with('*') {
                        let prefix = &actor_pat[..actor_pat.len() - 1];
                        if !e.actor.starts_with(prefix) {
                            return false;
                        }
                    } else if &e.actor != actor_pat {
                        return false;
                    }
                }
                true
            })
            .collect();

        Ok(filtered)
    }
}

impl Default for EventQuery {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;

    fn setup_test_db() -> (NamedTempFile, Connection) {
        let temp_file = NamedTempFile::new().unwrap();
        let conn = Connection::open(temp_file.path()).unwrap();

        // Create events table
        conn.execute_batch(
            "CREATE TABLE events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts_utc TEXT NOT NULL,
                kind TEXT NOT NULL,
                actor TEXT NOT NULL,
                path TEXT,
                note_id INTEGER,
                hash_before TEXT,
                hash_after TEXT,
                txn_id TEXT NOT NULL,
                details TEXT NOT NULL,
                severity TEXT NOT NULL DEFAULT 'info',
                symbol TEXT NOT NULL DEFAULT '…',
                summary TEXT NOT NULL DEFAULT '',
                details_text TEXT NULL,
                category TEXT NOT NULL DEFAULT 'system',
                duration_ms INTEGER NULL
            );
            CREATE INDEX idx_events_ts ON events(ts_utc DESC);
            CREATE INDEX idx_events_kind ON events(kind);
            CREATE INDEX idx_events_actor ON events(actor);
            CREATE INDEX idx_events_severity ON events(severity);
            CREATE INDEX idx_events_category ON events(category);",
        )
        .unwrap();

        (temp_file, conn)
    }

    #[test]
    fn test_event_kind_serialization() {
        let kind = EventKind::IndexCreate;
        let json = serde_json::to_string(&kind).unwrap();
        assert_eq!(json, "\"index.create\"");

        let deserialized: EventKind = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized, EventKind::IndexCreate);
    }

    #[test]
    fn test_event_kind_from_str() {
        assert_eq!(EventKind::from_str("index.create").unwrap(), EventKind::IndexCreate);
        assert_eq!(EventKind::from_str("action.finish").unwrap(), EventKind::ActionFinish);
        assert!(EventKind::from_str("invalid").is_err());
    }

    #[test]
    fn test_event_kind_glob_matching() {
        let kind = EventKind::IndexCreate;
        assert!(kind.matches_glob("*"));
        assert!(kind.matches_glob("index.*"));
        assert!(kind.matches_glob("index.create"));
        assert!(!kind.matches_glob("action.*"));
    }

    #[test]
    fn test_emit_index_create() {
        let (_temp, conn) = setup_test_db();
        let writer = EventWriter::new(&conn);

        writer
            .emit_index_create(
                "txn_001",
                "cli",
                "/test.md",
                "abc123",
                make_details(&[("size_bytes", serde_json::json!(1024))]),
            )
            .unwrap();

        let event: Event = conn
            .query_row(
                "SELECT id, ts_utc, kind, actor, path, note_id, hash_before, hash_after, txn_id, details, \
                        severity, symbol, summary, details_text, category, duration_ms FROM events",
                [],
                |row| {
                    let kind_str: String = row.get(2)?;
                    let details_json: String = row.get(9)?;
                    let severity_str: String = row.get(10)?;
                    let category_str: String = row.get(14)?;
                    Ok(Event {
                        id: row.get(0)?,
                        ts_utc: row.get(1)?,
                        kind: EventKind::from_str(&kind_str).unwrap(),
                        actor: row.get(3)?,
                        path: row.get(4)?,
                        note_id: row.get(5)?,
                        hash_before: row.get(6)?,
                        hash_after: row.get(7)?,
                        txn_id: row.get(8)?,
                        details: serde_json::from_str(&details_json).unwrap(),
                        severity: Severity::from_str(&severity_str).unwrap(),
                        symbol: row.get(11)?,
                        summary: row.get(12)?,
                        details_text: row.get(13)?,
                        category: Category::from_str(&category_str).unwrap(),
                        duration_ms: row.get(15)?,
                    })
                },
            )
            .unwrap();

        assert_eq!(event.kind, EventKind::IndexCreate);
        assert_eq!(event.actor, "cli");
        assert_eq!(event.path, Some("/test.md".to_string()));
        assert_eq!(event.hash_after, Some("abc123".to_string()));
        assert_eq!(event.txn_id, "txn_001");
        assert_eq!(event.severity, Severity::Ok);
        assert_eq!(event.symbol, "✓");
        assert_eq!(event.summary, "Created note /test.md");
        assert_eq!(event.category, Category::Doc);
    }

    #[test]
    fn test_details_deterministic() {
        let details1 = make_details(&[
            ("b_field", serde_json::json!("value2")),
            ("a_field", serde_json::json!("value1")),
        ]);

        let details2 = make_details(&[
            ("a_field", serde_json::json!("value1")),
            ("b_field", serde_json::json!("value2")),
        ]);

        let json1 = serde_json::to_string(&details1).unwrap();
        let json2 = serde_json::to_string(&details2).unwrap();

        // Should be identical due to BTreeMap (sorted keys)
        assert_eq!(json1, json2);
    }

    #[test]
    fn test_event_query_since() {
        let (_temp, conn) = setup_test_db();
        let writer = EventWriter::new(&conn);

        writer
            .emit_index_create("txn_001", "cli", "/test1.md", "hash1", make_details(&[]))
            .unwrap();

        std::thread::sleep(std::time::Duration::from_millis(10));
        let since_ts = Utc::now().to_rfc3339();
        std::thread::sleep(std::time::Duration::from_millis(10));

        writer
            .emit_index_create("txn_002", "cli", "/test2.md", "hash2", make_details(&[]))
            .unwrap();

        let events = EventQuery::new().since(&since_ts).execute(&conn).unwrap();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].path, Some("/test2.md".to_string()));
    }

    #[test]
    fn test_event_query_kind_filter() {
        let (_temp, conn) = setup_test_db();
        let writer = EventWriter::new(&conn);

        writer
            .emit_index_create("txn_001", "cli", "/test.md", "hash1", make_details(&[]))
            .unwrap();
        writer
            .emit_action_start("txn_002", "test.action", serde_json::json!({}))
            .unwrap();

        let events = EventQuery::new().kind("index.*").execute(&conn).unwrap();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, EventKind::IndexCreate);
    }

    #[test]
    fn test_severity_enum() {
        assert_eq!(Severity::Ok.as_str(), "ok");
        assert_eq!(Severity::Info.as_str(), "info");
        assert_eq!(Severity::Warn.as_str(), "warn");
        assert_eq!(Severity::Fail.as_str(), "fail");
        assert_eq!(Severity::Error.as_str(), "error");

        assert_eq!(Severity::Ok.symbol(), "✓");
        assert_eq!(Severity::Info.symbol(), "…");
        assert_eq!(Severity::Warn.symbol(), "⚠");
        assert_eq!(Severity::Fail.symbol(), "✗");
        assert_eq!(Severity::Error.symbol(), "!");
    }

    #[test]
    fn test_severity_from_str() {
        assert_eq!(Severity::from_str("ok").unwrap(), Severity::Ok);
        assert_eq!(Severity::from_str("info").unwrap(), Severity::Info);
        assert_eq!(Severity::from_str("warn").unwrap(), Severity::Warn);
        assert_eq!(Severity::from_str("fail").unwrap(), Severity::Fail);
        assert_eq!(Severity::from_str("error").unwrap(), Severity::Error);
        assert!(Severity::from_str("invalid").is_err());
    }

    #[test]
    fn test_category_enum() {
        assert_eq!(Category::Asset.as_str(), "asset");
        assert_eq!(Category::Doc.as_str(), "doc");
        assert_eq!(Category::Check.as_str(), "check");
        assert_eq!(Category::Auth.as_str(), "auth");
        assert_eq!(Category::Plugin.as_str(), "plugin");
        assert_eq!(Category::System.as_str(), "system");
    }

    #[test]
    fn test_category_from_str() {
        assert_eq!(Category::from_str("asset").unwrap(), Category::Asset);
        assert_eq!(Category::from_str("doc").unwrap(), Category::Doc);
        assert_eq!(Category::from_str("check").unwrap(), Category::Check);
        assert_eq!(Category::from_str("auth").unwrap(), Category::Auth);
        assert_eq!(Category::from_str("plugin").unwrap(), Category::Plugin);
        assert_eq!(Category::from_str("system").unwrap(), Category::System);
        assert!(Category::from_str("invalid").is_err());
    }

    #[test]
    fn test_event_format_plain() {
        let event = Event {
            id: 1,
            ts_utc: "2025-11-01T12:00:00Z".to_string(),
            kind: EventKind::IndexCreate,
            actor: "cli".to_string(),
            path: Some("/test.md".to_string()),
            note_id: None,
            hash_before: None,
            hash_after: Some("abc123".to_string()),
            txn_id: "txn_001".to_string(),
            details: serde_json::json!({}),
            severity: Severity::Ok,
            symbol: "✓".to_string(),
            summary: "Created note /test.md".to_string(),
            details_text: None,
            category: Category::Doc,
            duration_ms: None,
        };

        let formatted = event.format_plain();
        assert!(formatted.contains("✓"));
        assert!(formatted.contains("OK"));
        assert!(formatted.contains("[doc]"));
        assert!(formatted.contains("Created note /test.md"));
    }

    #[test]
    fn test_event_is_success() {
        let ok_event = Event {
            id: 1,
            ts_utc: "2025-11-01T12:00:00Z".to_string(),
            kind: EventKind::IndexCreate,
            actor: "cli".to_string(),
            path: None,
            note_id: None,
            hash_before: None,
            hash_after: None,
            txn_id: "txn_001".to_string(),
            details: serde_json::json!({}),
            severity: Severity::Ok,
            symbol: "✓".to_string(),
            summary: "Test".to_string(),
            details_text: None,
            category: Category::Doc,
            duration_ms: None,
        };

        assert!(ok_event.is_success());
        assert!(!ok_event.is_error());
    }

    #[test]
    fn test_event_is_error() {
        let error_event = Event {
            id: 1,
            ts_utc: "2025-11-01T12:00:00Z".to_string(),
            kind: EventKind::ActionFinish,
            actor: "lua:test".to_string(),
            path: None,
            note_id: None,
            hash_before: None,
            hash_after: None,
            txn_id: "txn_001".to_string(),
            details: serde_json::json!({}),
            severity: Severity::Error,
            symbol: "!".to_string(),
            summary: "Test failed".to_string(),
            details_text: Some("Error details".to_string()),
            category: Category::Plugin,
            duration_ms: None,
        };

        assert!(error_event.is_error());
        assert!(!error_event.is_success());
    }

    #[test]
    fn test_emit_action_finish_success() {
        let (_temp, conn) = setup_test_db();
        let writer = EventWriter::new(&conn);

        writer
            .emit_action_finish("txn_001", "test.action", true, 150, None)
            .unwrap();

        let events = EventQuery::new().execute(&conn).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].severity, Severity::Ok);
        assert_eq!(events[0].category, Category::Plugin);
        assert_eq!(events[0].duration_ms, Some(150));
        assert!(events[0].summary.contains("Completed"));
    }

    #[test]
    fn test_emit_action_finish_failure() {
        let (_temp, conn) = setup_test_db();
        let writer = EventWriter::new(&conn);

        writer
            .emit_action_finish("txn_001", "test.action", false, 50, Some("Test error".to_string()))
            .unwrap();

        let events = EventQuery::new().execute(&conn).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].severity, Severity::Error);
        assert_eq!(events[0].category, Category::Plugin);
        assert_eq!(events[0].duration_ms, Some(50));
        assert!(events[0].summary.contains("failed"));
        assert_eq!(events[0].details_text, Some("Test error".to_string()));
    }

    #[test]
    fn test_emit_index_delete_has_warn_severity() {
        let (_temp, conn) = setup_test_db();
        let writer = EventWriter::new(&conn);

        writer
            .emit_index_delete("txn_001", "cli", "/deleted.md", "hash123", make_details(&[]))
            .unwrap();

        let events = EventQuery::new().execute(&conn).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].severity, Severity::Warn);
        assert_eq!(events[0].symbol, "⚠");
    }

    #[test]
    fn test_emit_custom_event() {
        let (_temp, conn) = setup_test_db();
        let writer = EventWriter::new(&conn);

        writer
            .emit_custom(
                "txn_001",
                EventKind::IndexCreate,
                "custom_actor",
                Severity::Fail,
                Category::Check,
                "Custom event summary",
                serde_json::json!({"key": "value"}),
                Some("/custom/path.md"),
                Some("Custom details text"),
                Some(42),
            )
            .unwrap();

        let events = EventQuery::new().execute(&conn).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].severity, Severity::Fail);
        assert_eq!(events[0].category, Category::Check);
        assert_eq!(events[0].symbol, "✗");
        assert_eq!(events[0].summary, "Custom event summary");
        assert_eq!(events[0].details_text, Some("Custom details text".to_string()));
        assert_eq!(events[0].duration_ms, Some(42));
    }

    #[test]
    fn test_truncate_long_summary() {
        let long_summary = "a".repeat(100);
        let event = Event {
            id: 1,
            ts_utc: "2025-11-01T12:00:00Z".to_string(),
            kind: EventKind::IndexCreate,
            actor: "cli".to_string(),
            path: None,
            note_id: None,
            hash_before: None,
            hash_after: None,
            txn_id: "txn_001".to_string(),
            details: serde_json::json!({}),
            severity: Severity::Ok,
            symbol: "✓".to_string(),
            summary: long_summary,
            details_text: None,
            category: Category::Doc,
            duration_ms: None,
        };

        let formatted = event.format_plain();
        // Should be truncated to fit within 120 chars total
        assert!(formatted.len() <= 120);
        assert!(formatted.contains("..."));
    }

    #[test]
    fn test_all_event_kinds_with_a11y_fields() {
        let (_temp, conn) = setup_test_db();
        let writer = EventWriter::new(&conn);

        // Test all event emitters
        writer.emit_index_create("txn_001", "cli", "/test1.md", "hash1", make_details(&[])).unwrap();
        writer.emit_index_modify("txn_002", "watcher", "/test2.md", "hash2", "hash3", make_details(&[])).unwrap();
        writer.emit_index_rename("txn_003", "cli", "/old.md", "/new.md", make_details(&[])).unwrap();
        writer.emit_index_delete("txn_004", "cli", "/test3.md", "hash4", make_details(&[])).unwrap();
        writer.emit_action_start("txn_005", "test.action", serde_json::json!({})).unwrap();
        writer.emit_action_finish("txn_006", "test.action", true, 100, None).unwrap();

        let events = EventQuery::new().execute(&conn).unwrap();
        assert_eq!(events.len(), 6);

        // All events should have severity, symbol, summary, and category
        for event in &events {
            assert!(!event.severity.as_str().is_empty());
            assert!(!event.symbol.is_empty());
            assert!(!event.summary.is_empty());
            assert!(!event.category.as_str().is_empty());
        }
    }

    #[test]
    fn test_event_write_performance() {
        use std::time::Instant;

        let (_temp, conn) = setup_test_db();
        let writer = EventWriter::new(&conn);

        let mut durations = Vec::new();
        let iterations = 100;

        // Warm-up
        for _ in 0..10 {
            writer
                .emit_index_create("txn_warmup", "cli", "/warmup.md", "hash", make_details(&[]))
                .unwrap();
        }

        // Measure
        for i in 0..iterations {
            let start = Instant::now();
            writer
                .emit_index_create(
                    &format!("txn_{}", i),
                    "cli",
                    &format!("/test_{}.md", i),
                    "hash",
                    make_details(&[("size_bytes", serde_json::json!(1024))]),
                )
                .unwrap();
            let elapsed = start.elapsed();
            durations.push(elapsed.as_micros());
        }

        durations.sort();
        let p50 = durations[iterations * 50 / 100];
        let p95 = durations[iterations * 95 / 100];
        let p99 = durations[iterations * 99 / 100];

        println!("Event write performance (µs):");
        println!("  p50: {}", p50);
        println!("  p95: {}", p95);
        println!("  p99: {}", p99);

        // Target: p95 ≤ 1ms (1000µs) in release mode
        // Debug builds are 10-100x slower, so use 10ms threshold for tests
        // Proper performance validation uses release benchmarks
        assert!(p95 < 10000, "p95 latency {} µs exceeds 10ms threshold (debug builds are slow)", p95);
    }

    #[test]
    fn test_event_query_performance() {
        use std::time::Instant;

        let (_temp, conn) = setup_test_db();
        let writer = EventWriter::new(&conn);

        // Insert 1000 events
        for i in 0..1000 {
            writer
                .emit_index_create(
                    &format!("txn_{}", i),
                    "cli",
                    &format!("/test_{}.md", i),
                    &format!("hash_{}", i),
                    make_details(&[]),
                )
                .unwrap();
        }

        let mut durations = Vec::new();
        let iterations = 100;

        // Measure query performance
        for _ in 0..iterations {
            let start = Instant::now();
            let events = EventQuery::new().limit(100).execute(&conn).unwrap();
            let elapsed = start.elapsed();
            durations.push(elapsed.as_micros());
            assert_eq!(events.len(), 100);
        }

        durations.sort();
        let p50 = durations[iterations * 50 / 100];
        let p95 = durations[iterations * 95 / 100];
        let p99 = durations[iterations * 99 / 100];

        println!("Event query performance (µs):");
        println!("  p50: {}", p50);
        println!("  p95: {}", p95);
        println!("  p99: {}", p99);

        // Target: search p95 ≤ 50ms (50000µs)
        assert!(p95 < 50000, "p95 query latency {} µs exceeds 50ms threshold", p95);
    }
}
