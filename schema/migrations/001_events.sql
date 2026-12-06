-- Migration 001: Event System (Law 2 - Transparency)
-- Date: 2025-11-01
-- Description: Adds append-only events table for audit trail

-- Events table (append-only audit log)
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_utc TEXT NOT NULL,           -- ISO8601: "2025-11-01T17:30:00Z"
    kind TEXT NOT NULL,              -- "index.create" | "index.modify" | "index.rename" | "index.delete" | "action.start" | "action.finish"
    actor TEXT NOT NULL,             -- "watcher" | "cli" | "lua:<action_id>"
    path TEXT,                       -- affected note path (NULL for actions without file context)
    note_id INTEGER,                 -- reserved for future internal ID tracking
    hash_before TEXT,                -- content hash before mutation (NULL for create)
    hash_after TEXT,                 -- content hash after mutation (NULL for delete)
    txn_id TEXT NOT NULL,            -- transaction correlation ID (ISO8601 + counter or UUID)
    details TEXT NOT NULL            -- JSON object with deterministic key order
);

-- Indexes for efficient querying
CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts_utc DESC);
CREATE INDEX IF NOT EXISTS idx_events_kind ON events(kind);
CREATE INDEX IF NOT EXISTS idx_events_actor ON events(actor);
CREATE INDEX IF NOT EXISTS idx_events_txn ON events(txn_id);

-- Note: No UPDATE or DELETE operations allowed on events table
-- This is enforced by application logic, not DB triggers
