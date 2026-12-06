-- RKS Schema v1.0
-- Optimized for <50ms search on 10k notes

-- Enable WAL mode for concurrent reads
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;

-- Main notes table (metadata)
CREATE TABLE IF NOT EXISTS notes (
    file_path TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    modified_time INTEGER NOT NULL,  -- Unix timestamp
    size_bytes INTEGER NOT NULL,
    word_count INTEGER NOT NULL DEFAULT 0,
    indexed_at INTEGER NOT NULL DEFAULT (strftime('%s', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_notes_modified ON notes(modified_time DESC);

-- FTS5 virtual table (full-text search)
CREATE VIRTUAL TABLE IF NOT EXISTS notes_fts USING fts5(
    file_path UNINDEXED,
    title,
    content,
    tokenize='porter unicode61'
);

-- Tags table (normalized)
CREATE TABLE IF NOT EXISTS tags (
    tag_id INTEGER PRIMARY KEY AUTOINCREMENT,
    tag_name TEXT NOT NULL UNIQUE
);

CREATE INDEX IF NOT EXISTS idx_tags_name ON tags(tag_name);

-- Note-tag associations (many-to-many)
CREATE TABLE IF NOT EXISTS note_tags (
    file_path TEXT NOT NULL,
    tag_id INTEGER NOT NULL,
    PRIMARY KEY (file_path, tag_id),
    FOREIGN KEY (file_path) REFERENCES notes(file_path) ON DELETE CASCADE,
    FOREIGN KEY (tag_id) REFERENCES tags(tag_id) ON DELETE CASCADE
);

-- Links table (directed graph)
CREATE TABLE IF NOT EXISTS links (
    source_path TEXT NOT NULL,
    target_path TEXT NOT NULL,
    link_text TEXT,
    PRIMARY KEY (source_path, target_path),
    FOREIGN KEY (source_path) REFERENCES notes(file_path) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_links_target ON links(target_path);

-- Metadata cache (denormalized for performance)
CREATE TABLE IF NOT EXISTS metadata_cache (
    file_path TEXT PRIMARY KEY,
    outbound_links INTEGER NOT NULL DEFAULT 0,
    backlinks INTEGER NOT NULL DEFAULT 0,
    folder TEXT NOT NULL,
    extension TEXT NOT NULL DEFAULT 'md',
    FOREIGN KEY (file_path) REFERENCES notes(file_path) ON DELETE CASCADE
);

-- Update backlink counts trigger
CREATE TRIGGER IF NOT EXISTS update_backlinks_insert
AFTER INSERT ON links
BEGIN
    UPDATE metadata_cache
    SET backlinks = backlinks + 1
    WHERE file_path = NEW.target_path;
END;

CREATE TRIGGER IF NOT EXISTS update_backlinks_delete
AFTER DELETE ON links
BEGIN
    UPDATE metadata_cache
    SET backlinks = backlinks - 1
    WHERE file_path = OLD.target_path;
END;
