mod parser;
mod schema;

pub use parser::{parse_markdown, ParsedDocument};
pub use schema::init_db;

use rusqlite::{params, Connection, OptionalExtension};
use std::path::Path;
use std::time::{Instant, SystemTime};
use thiserror::Error;
use vault_watcher::{read_content, FileEntry, WatchEvent, WatchStats};

#[derive(Debug, Error)]
pub enum IndexError {
    #[error("Database error: {0}")]
    Database(#[from] rusqlite::Error),
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
}

pub struct IndexStats {
    pub total_notes: usize,
    pub total_tags: usize,
    pub db_size_bytes: u64,
}

/// Insert or update document in index
pub fn upsert_document(
    conn: &Connection,
    file_path: &str,
    content: &str,
    metadata: &FileEntry,
) -> Result<(), IndexError> {
    upsert_document_with_actor(conn, file_path, content, metadata, "cli")
}

/// Insert or update document in index with specified actor for event logging
pub fn upsert_document_with_actor(
    conn: &Connection,
    file_path: &str,
    content: &str,
    metadata: &FileEntry,
    actor: &str,
) -> Result<(), IndexError> {
    let tx = conn.unchecked_transaction()?;
    upsert_document_in_transaction(&tx, file_path, content, metadata, actor)?;
    tx.commit()?;
    Ok(())
}

/// Internal storage adapter. Caller must hold a write transaction.
pub fn upsert_document_in_transaction(
    tx: &Connection, file_path: &str, content: &str, metadata: &FileEntry, actor: &str,
) -> Result<(), IndexError> {
    let parsed = parse_markdown(content);


    // Check if document already exists (to determine create vs modify)
    let existing_hash: Option<String> = tx
        .query_row(
            "SELECT content_hash FROM notes WHERE file_path = ?1",
            params![file_path],
            |row| row.get(0),
        )
        .optional()?;

    let is_create = existing_hash.is_none();
    let hash_before = existing_hash;

    // Extract folder and extension
    let path = Path::new(file_path);
    let folder = path
        .parent()
        .and_then(|p| p.file_name())
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_string();
    let extension = path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("md")
        .to_string();

    // Upsert notes table
    tx.execute(
        "INSERT INTO notes (file_path, title, content_hash, modified_time, size_bytes, word_count)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(file_path) DO UPDATE SET
            title = excluded.title,
            content_hash = excluded.content_hash,
            modified_time = excluded.modified_time,
            size_bytes = excluded.size_bytes,
            word_count = excluded.word_count,
            indexed_at = strftime('%s', 'now')",
        params![
            file_path,
            parsed.title,
            metadata.content_hash,
            metadata
                .modified
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64,
            metadata.size,
            parsed.word_count,
        ],
    )?;

    // Update FTS table (delete + insert, as FTS5 doesn't support UPSERT)
    tx.execute(
        "DELETE FROM notes_fts WHERE file_path = ?1",
        params![file_path],
    )?;
    tx.execute(
        "INSERT INTO notes_fts (file_path, title, content) VALUES (?1, ?2, ?3)",
        params![file_path, parsed.title, content],
    )?;

    // Delete existing tags and links for this note
    tx.execute("DELETE FROM note_tags WHERE file_path = ?1", params![file_path])?;
    tx.execute("DELETE FROM links WHERE source_path = ?1", params![file_path])?;

    // Insert tags
    for tag in &parsed.tags {
        // Insert tag if not exists
        tx.execute(
            "INSERT OR IGNORE INTO tags (tag_name) VALUES (?1)",
            params![tag],
        )?;

        // Get tag_id
        let tag_id: i64 = tx.query_row(
            "SELECT tag_id FROM tags WHERE tag_name = ?1",
            params![tag],
            |row| row.get(0),
        )?;

        // Associate tag with note
        tx.execute(
            "INSERT INTO note_tags (file_path, tag_id) VALUES (?1, ?2)",
            params![file_path, tag_id],
        )?;
    }

    // Insert links
    for link_target in &parsed.links {
        tx.execute(
            "INSERT INTO links (source_path, target_path, link_text) VALUES (?1, ?2, ?3)",
            params![file_path, link_target, link_target],
        )?;
    }

    // Upsert metadata cache
    let outbound_links = parsed.links.len();
    tx.execute(
        "INSERT INTO metadata_cache (file_path, outbound_links, backlinks, folder, extension)
         VALUES (?1, ?2, 0, ?3, ?4)
         ON CONFLICT(file_path) DO UPDATE SET
            outbound_links = excluded.outbound_links,
            folder = excluded.folder,
            extension = excluded.extension",
        params![file_path, outbound_links, folder, extension],
    )?;

    // Emit event for audit trail
    let event_writer = event_system::EventWriter::new(&tx);
    let txn_id = format!("{}", chrono::Utc::now().format("%Y%m%d_%H%M%S_%f"));
    let details = event_system::make_details(&[
        ("size_bytes", serde_json::json!(metadata.size)),
        ("word_count", serde_json::json!(parsed.word_count)),
        ("tag_count", serde_json::json!(parsed.tags.len())),
        ("link_count", serde_json::json!(parsed.links.len())),
    ]);

    if is_create {
        event_writer.emit_index_create(&txn_id, actor, file_path, &metadata.content_hash, details)
            .map_err(|e| IndexError::Io(std::io::Error::new(std::io::ErrorKind::Other, e.to_string())))?;
    } else if let Some(old_hash) = hash_before {
        if old_hash != metadata.content_hash {
            event_writer.emit_index_modify(&txn_id, actor, file_path, &old_hash, &metadata.content_hash, details)
                .map_err(|e| IndexError::Io(std::io::Error::new(std::io::ErrorKind::Other, e.to_string())))?;
        }
    }

    Ok(())
}

/// Get indexing statistics
pub fn get_stats(conn: &Connection) -> Result<IndexStats, IndexError> {
    let total_notes: usize = conn.query_row("SELECT COUNT(*) FROM notes", [], |row| row.get(0))?;

    let total_tags: usize = conn.query_row("SELECT COUNT(*) FROM tags", [], |row| row.get(0))?;

    // Get DB file size
    let db_size_bytes: u64 = conn.query_row(
        "SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()",
        [],
        |row| row.get(0),
    )?;

    Ok(IndexStats {
        total_notes,
        total_tags,
        db_size_bytes,
    })
}

/// Apply a batch of watch events to the index
///
/// This function processes file system events and updates the index accordingly.
/// It skips reindexing files whose content hash hasn't changed.
pub fn apply_watch_events(
    conn: &Connection,
    events: &[WatchEvent],
) -> Result<WatchStats, IndexError> {
    let start = Instant::now();
    let mut events_processed = 0;
    let mut events_skipped = 0;

    for event in events {
        match event {
            WatchEvent::Created { path, hash } | WatchEvent::Modified { path, hash } => {
                // Check if content hash changed (skip if unchanged)
                let existing_hash: Option<String> = conn
                    .query_row(
                        "SELECT content_hash FROM notes WHERE file_path = ?1",
                        params![path.to_str().unwrap()],
                        |row| row.get(0),
                    )
                    .ok();

                if let Some(existing) = existing_hash {
                    if existing == *hash {
                        // Content unchanged, skip reindex
                        events_skipped += 1;
                        continue;
                    }
                }

                // Read content and update index
                match read_content(path) {
                    Ok(content) => {
                        let metadata = FileEntry {
                            path: path.clone(),
                            modified: SystemTime::now(),
                            size: content.len() as u64,
                            content_hash: hash.clone(),
                        };

                        match upsert_document_with_actor(
                            conn,
                            path.to_str().unwrap(),
                            &content,
                            &metadata,
                            "watcher",
                        ) {
                            Ok(_) => events_processed += 1,
                            Err(e) => {
                                eprintln!("[INDEX] Error upserting {}: {}", path.display(), e);
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("[INDEX] Error reading {}: {}", path.display(), e);
                    }
                }
            }

            WatchEvent::Renamed { from, to } => {
                // Update file_path in all tables
                // Use DEFERRED transaction to allow updating foreign keys
                conn.execute("PRAGMA defer_foreign_keys = ON", [])?;
                let tx = conn.unchecked_transaction()?;

                let from_str = from.to_str().unwrap();
                let to_str = to.to_str().unwrap();

                // Update notes table (primary key)
                tx.execute(
                    "UPDATE notes SET file_path = ?1 WHERE file_path = ?2",
                    params![to_str, from_str],
                )?;

                // Update FTS table
                tx.execute(
                    "UPDATE notes_fts SET file_path = ?1 WHERE file_path = ?2",
                    params![to_str, from_str],
                )?;

                // Update metadata_cache
                tx.execute(
                    "UPDATE metadata_cache SET file_path = ?1 WHERE file_path = ?2",
                    params![to_str, from_str],
                )?;

                // Update note_tags
                tx.execute(
                    "UPDATE note_tags SET file_path = ?1 WHERE file_path = ?2",
                    params![to_str, from_str],
                )?;

                // Update links (both source and target)
                tx.execute(
                    "UPDATE links SET source_path = ?1 WHERE source_path = ?2",
                    params![to_str, from_str],
                )?;
                tx.execute(
                    "UPDATE links SET target_path = ?1 WHERE target_path = ?2",
                    params![to_str, from_str],
                )?;

                // Emit rename event
                let event_writer = event_system::EventWriter::new(&tx);
                let txn_id = format!("{}", chrono::Utc::now().format("%Y%m%d_%H%M%S_%f"));
                let details = event_system::make_details(&[]);
                let _ = event_writer.emit_index_rename(&txn_id, "watcher", from_str, to_str, details);

                tx.commit()?;
                conn.execute("PRAGMA defer_foreign_keys = OFF", [])?;
                events_processed += 1;
            }

            WatchEvent::Deleted { path } => {
                // Remove from all tables
                let tx = conn.unchecked_transaction()?;

                let path_str = path.to_str().unwrap();

                // Get hash before deletion for event
                let hash_before: Option<String> = tx
                    .query_row(
                        "SELECT content_hash FROM notes WHERE file_path = ?1",
                        params![path_str],
                        |row| row.get(0),
                    )
                    .optional()?;

                // Delete from notes (cascade will handle other tables due to foreign keys)
                tx.execute("DELETE FROM notes WHERE file_path = ?1", params![path_str])?;

                // Delete from FTS (not covered by cascade)
                tx.execute(
                    "DELETE FROM notes_fts WHERE file_path = ?1",
                    params![path_str],
                )?;

                // Delete from metadata_cache
                tx.execute(
                    "DELETE FROM metadata_cache WHERE file_path = ?1",
                    params![path_str],
                )?;

                // Delete tags associations
                tx.execute(
                    "DELETE FROM note_tags WHERE file_path = ?1",
                    params![path_str],
                )?;

                // Delete links
                tx.execute(
                    "DELETE FROM links WHERE source_path = ?1",
                    params![path_str],
                )?;

                // Emit delete event
                if let Some(hash) = hash_before {
                    let event_writer = event_system::EventWriter::new(&tx);
                    let txn_id = format!("{}", chrono::Utc::now().format("%Y%m%d_%H%M%S_%f"));
                    let details = event_system::make_details(&[]);
                    let _ = event_writer.emit_index_delete(&txn_id, "watcher", path_str, &hash, details);
                }

                tx.commit()?;
                events_processed += 1;
            }
        }
    }

    let elapsed = start.elapsed().as_millis() as u64;

    Ok(WatchStats {
        events_received: events.len(),
        events_processed,
        events_skipped,
        apply_time_ms: elapsed,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::SystemTime;
    use tempfile::NamedTempFile;

    #[test]
    fn test_init_db() {
        let temp_file = NamedTempFile::new().unwrap();
        let conn = init_db(temp_file.path()).unwrap();

        // Verify tables exist
        let table_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table'",
                [],
                |row| row.get(0),
            )
            .unwrap();

        assert!(table_count >= 6); // notes, notes_fts, tags, note_tags, links, metadata_cache
    }

    #[test]
    fn test_upsert_document() {
        let temp_file = NamedTempFile::new().unwrap();
        let conn = init_db(temp_file.path()).unwrap();

        let content = "# Test Note\n\nThis has #tag1 and #tag2.\n\nLink: [[other-note]]";

        let file_entry = FileEntry {
            path: "/test/note.md".into(),
            modified: SystemTime::now(),
            size: content.len() as u64,
            content_hash: "abc123".to_string(),
        };

        upsert_document(&conn, "/test/note.md", content, &file_entry).unwrap();

        // Verify note was inserted
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM notes", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 1);

        // Verify tags were inserted
        let tag_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM tags", [], |row| row.get(0))
            .unwrap();
        assert_eq!(tag_count, 2);

        // Verify link was inserted
        let link_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM links", [], |row| row.get(0))
            .unwrap();
        assert_eq!(link_count, 1);
    }

    #[test]
    fn test_get_stats() {
        let temp_file = NamedTempFile::new().unwrap();
        let conn = init_db(temp_file.path()).unwrap();

        let stats = get_stats(&conn).unwrap();
        assert_eq!(stats.total_notes, 0);
        assert_eq!(stats.total_tags, 0);
        assert!(stats.db_size_bytes > 0);
    }
}
