use rusqlite::{Connection, OptionalExtension};
use std::path::Path;

use crate::IndexError;

/// Initialize database with schema from rks_schema_v1.sql
/// Idempotent: safe to call multiple times
pub fn init_db(db_path: &Path) -> Result<Connection, IndexError> {
    let conn = Connection::open(db_path)?;

    // Execute schema SQL
    let schema_sql = include_str!("../../../schema/rks_schema_v1.sql");
    conn.execute_batch(schema_sql)?;

    // Create migrations tracking table if not exists
    conn.execute(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
            migration_id TEXT PRIMARY KEY,
            applied_at INTEGER NOT NULL DEFAULT (strftime('%s', 'now'))
        )",
        [],
    )?;

    // Apply migration 001 if not already applied
    let migration_001_applied: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE migration_id = '001_events'",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);

    if !migration_001_applied {
        let events_migration = include_str!("../../../schema/migrations/001_events.sql");
        conn.execute_batch(events_migration)?;
        conn.execute(
            "INSERT INTO schema_migrations (migration_id) VALUES ('001_events')",
            [],
        )?;
    }

    // Apply migration 002 if not already applied
    let migration_002_applied: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE migration_id = '002_events_a11y'",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);

    if !migration_002_applied {
        let events_a11y_migration = include_str!("../../../schema/migrations/002_events_a11y.sql");
        conn.execute_batch(events_a11y_migration)?;
        conn.execute(
            "INSERT INTO schema_migrations (migration_id) VALUES ('002_events_a11y')",
            [],
        )?;
    }

    Ok(conn)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;

    #[test]
    fn test_init_db_creates_tables() {
        let temp_file = NamedTempFile::new().unwrap();
        let conn = init_db(temp_file.path()).unwrap();

        // Verify notes table exists
        conn.query_row(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='notes'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap();

        // Verify FTS table exists
        conn.query_row(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='notes_fts'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap();
    }

    #[test]
    fn test_init_db_idempotent() {
        let temp_file = NamedTempFile::new().unwrap();

        // Initialize twice
        init_db(temp_file.path()).unwrap();
        init_db(temp_file.path()).unwrap();

        // Should not error
    }
}
