mod snippet;

use chrono::{DateTime, TimeZone, Utc};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::time::Instant;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum QueryError {
    #[error("Database error: {0}")]
    Database(#[from] rusqlite::Error),
    #[error("Invalid query: {0}")]
    InvalidQuery(String),
}

/// SearchResponse v1 (matches UX contract)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResponse {
    pub results: Vec<SearchResult>,
    pub total_count: usize,
    pub query_time_ms: u64,
    pub has_more: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResult {
    pub file_path: String,
    pub title: String,
    pub excerpt: String,
    pub score: f64,
    pub tags: Vec<String>,
    pub modified: DateTime<Utc>,
    pub metadata: NoteMetadata,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NoteMetadata {
    pub outbound_links: usize,
    pub backlinks: usize,
    pub word_count: usize,
    pub folder: String,
    pub extension: String,
}

/// Escape FTS5 special characters to prevent syntax errors
///
/// FTS5 treats certain characters as special operators (*, (), ", etc.).
/// This function escapes the query by:
/// 1. Doubling any existing double quotes (FTS5 standard: " → "")
/// 2. Wrapping the entire query in double quotes to treat it as a literal phrase
fn escape_fts5_query(query: &str) -> String {
    // Escape double quotes by doubling them
    let escaped = query.replace('"', "\"\"");
    // Wrap in double quotes to treat as literal phrase
    format!("\"{}\"", escaped)
}

/// Execute full-text search and return SearchResponse v1
pub fn search(conn: &Connection, query: &str, limit: usize) -> Result<SearchResponse, QueryError> {
    search_scoped(conn, query, limit, None)
}

/// Literal absolute folder prefix, supplied and validated by the core.
pub fn search_scoped(
    conn: &Connection,
    query: &str,
    limit: usize,
    prefix: Option<&str>,
) -> Result<SearchResponse, QueryError> {
    search_page(conn, query, limit, prefix, 0)
}

pub fn search_page(
    conn: &Connection,
    query: &str,
    limit: usize,
    prefix: Option<&str>,
    offset: usize,
) -> Result<SearchResponse, QueryError> {
    search_page_filtered(conn, query, limit, prefix, &[], offset)
}

/// Execute full-text search after applying caller-validated absolute folder exclusions.
/// Filtering occurs before count, limit and offset.
pub fn search_page_filtered(
    conn: &Connection,
    query: &str,
    limit: usize,
    prefix: Option<&str>,
    exclude_prefixes: &[&str],
    offset: usize,
) -> Result<SearchResponse, QueryError> {
    let start = Instant::now();

    if query.trim().is_empty() {
        return Err(QueryError::InvalidQuery(
            "Query cannot be empty".to_string(),
        ));
    }

    // Escape query to prevent FTS5 syntax errors
    let escaped_query = escape_fts5_query(query);

    if exclude_prefixes.len() > 8 {
        return Err(QueryError::InvalidQuery(
            "exclude_prefixes must contain at most 8 folders".to_string(),
        ));
    }
    let mut excluded = [None; 8];
    for (index, value) in exclude_prefixes.iter().enumerate() {
        excluded[index] = Some(*value);
    }

    // Get total count first
    let total_count: usize = conn.query_row(
        "SELECT COUNT(*) FROM notes_fts WHERE notes_fts MATCH ?1
         AND (?2 IS NULL OR substr(file_path, 1, length(?2)) = ?2)
         AND (?3 IS NULL OR substr(file_path, 1, length(?3)) != ?3)
         AND (?4 IS NULL OR substr(file_path, 1, length(?4)) != ?4)
         AND (?5 IS NULL OR substr(file_path, 1, length(?5)) != ?5)
         AND (?6 IS NULL OR substr(file_path, 1, length(?6)) != ?6)
         AND (?7 IS NULL OR substr(file_path, 1, length(?7)) != ?7)
         AND (?8 IS NULL OR substr(file_path, 1, length(?8)) != ?8)
         AND (?9 IS NULL OR substr(file_path, 1, length(?9)) != ?9)
         AND (?10 IS NULL OR substr(file_path, 1, length(?10)) != ?10)",
        params![
            escaped_query,
            prefix,
            excluded[0],
            excluded[1],
            excluded[2],
            excluded[3],
            excluded[4],
            excluded[5],
            excluded[6],
            excluded[7],
        ],
        |row| row.get(0),
    )?;

    // Execute search with snippet extraction
    // Note: snippet() must be called in the FTS table context, so we use a CTE
    let sql = r#"
        WITH fts_results AS (
            SELECT
                file_path,
                snippet(notes_fts, 2, '<mark>', '</mark>', '...', 32) AS excerpt,
                rank AS raw_rank
            FROM notes_fts
            WHERE notes_fts MATCH ?1
              AND (?2 IS NULL OR substr(file_path, 1, length(?2)) = ?2)
              AND (?3 IS NULL OR substr(file_path, 1, length(?3)) != ?3)
              AND (?4 IS NULL OR substr(file_path, 1, length(?4)) != ?4)
              AND (?5 IS NULL OR substr(file_path, 1, length(?5)) != ?5)
              AND (?6 IS NULL OR substr(file_path, 1, length(?6)) != ?6)
              AND (?7 IS NULL OR substr(file_path, 1, length(?7)) != ?7)
              AND (?8 IS NULL OR substr(file_path, 1, length(?8)) != ?8)
              AND (?9 IS NULL OR substr(file_path, 1, length(?9)) != ?9)
              AND (?10 IS NULL OR substr(file_path, 1, length(?10)) != ?10)
            ORDER BY rank, file_path
            LIMIT ?11 OFFSET ?12
        )
        SELECT
            fr.file_path,
            n.title,
            fr.excerpt,
            fr.raw_rank,
            n.modified_time,
            n.word_count,
            mc.outbound_links,
            mc.backlinks,
            mc.folder,
            mc.extension,
            GROUP_CONCAT(t.tag_name, ',') AS tags
        FROM fts_results fr
        JOIN notes n ON n.file_path = fr.file_path
        JOIN metadata_cache mc ON mc.file_path = fr.file_path
        LEFT JOIN note_tags nt ON nt.file_path = n.file_path
        LEFT JOIN tags t ON t.tag_id = nt.tag_id
        GROUP BY fr.file_path
        ORDER BY fr.raw_rank, fr.file_path
    "#;

    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map(
        params![
            escaped_query,
            prefix,
            excluded[0],
            excluded[1],
            excluded[2],
            excluded[3],
            excluded[4],
            excluded[5],
            excluded[6],
            excluded[7],
            limit,
            offset,
        ],
        |row| {
            let file_path: String = row.get(0)?;
            let title: String = row.get(1)?;
            let excerpt: String = row.get(2)?;
            let raw_rank: f64 = row.get(3)?;
            let modified_time: i64 = row.get(4)?;
            let word_count: usize = row.get(5)?;
            let outbound_links: usize = row.get(6)?;
            let backlinks: usize = row.get(7)?;
            let folder: String = row.get(8)?;
            let extension: String = row.get(9)?;
            let tags_str: Option<String> = row.get(10)?;

            // Parse tags
            let tags: Vec<String> = tags_str
                .map(|s| s.split(',').map(|t| t.to_string()).collect())
                .unwrap_or_default();

            // Convert Unix timestamp to DateTime
            let modified = Utc.timestamp_opt(modified_time, 0).unwrap();

            // Normalize BM25 rank to 0-1 score (lower rank is better, invert)
            let score = 1.0 / (1.0 + raw_rank.abs());

            Ok(SearchResult {
                file_path,
                title,
                excerpt,
                score,
                tags,
                modified,
                metadata: NoteMetadata {
                    outbound_links,
                    backlinks,
                    word_count,
                    folder,
                    extension,
                },
            })
        },
    )?;

    let mut results = Vec::new();
    for row_result in rows {
        results.push(row_result?);
    }

    let query_time_ms = start.elapsed().as_millis() as u64;
    let has_more = total_count > offset.saturating_add(results.len());

    Ok(SearchResponse {
        results,
        total_count,
        query_time_ms,
        has_more,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use index_engine::{init_db, upsert_document};
    use std::time::SystemTime;
    use tempfile::NamedTempFile;
    use vault_watcher::FileEntry;

    #[test]
    fn test_search_basic() {
        let temp_file = NamedTempFile::new().unwrap();
        let conn = init_db(temp_file.path()).unwrap();

        // Index a test document
        let content = "# Rust Programming\n\nRust is a systems programming language. #rust";
        let file_entry = FileEntry {
            path: "/test/rust.md".into(),
            modified: SystemTime::now(),
            size: content.len() as u64,
            content_hash: "abc123".to_string(),
        };

        upsert_document(&conn, "/test/rust.md", content, &file_entry).unwrap();

        // Search
        let response = search(&conn, "rust", 10).unwrap();

        assert_eq!(response.results.len(), 1);
        assert_eq!(response.total_count, 1);
        assert_eq!(response.has_more, false);
        assert!(response.query_time_ms < 100);

        let result = &response.results[0];
        assert_eq!(result.file_path, "/test/rust.md");
        assert_eq!(result.title, "Rust Programming");
        assert!(result.excerpt.contains("<mark>"));
        assert!(result.score > 0.0 && result.score <= 1.0);
        assert_eq!(result.tags.len(), 1);
        assert_eq!(result.tags[0], "rust");
    }

    #[test]
    fn test_search_empty_query() {
        let temp_file = NamedTempFile::new().unwrap();
        let conn = init_db(temp_file.path()).unwrap();

        let result = search(&conn, "", 10);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), QueryError::InvalidQuery(_)));
    }

    #[test]
    fn test_search_no_results() {
        let temp_file = NamedTempFile::new().unwrap();
        let conn = init_db(temp_file.path()).unwrap();

        let response = search(&conn, "nonexistent", 10).unwrap();
        assert_eq!(response.results.len(), 0);
        assert_eq!(response.total_count, 0);
        assert_eq!(response.has_more, false);
    }

    #[test]
    fn test_search_with_special_chars_dot() {
        let temp_file = NamedTempFile::new().unwrap();
        let conn = init_db(temp_file.path()).unwrap();

        // Index a document with domain names
        let content = "# Web Resources\n\nCheck out example.com and github.com for resources.";
        let file_entry = FileEntry {
            path: "/test/web.md".into(),
            modified: SystemTime::now(),
            size: content.len() as u64,
            content_hash: "def456".to_string(),
        };

        upsert_document(&conn, "/test/web.md", content, &file_entry).unwrap();

        // Search for ".com" should not cause FTS5 syntax error
        let response = search(&conn, ".com", 10).unwrap();

        // Should find the document containing .com domains
        assert_eq!(response.results.len(), 1);
        assert_eq!(response.total_count, 1);
        assert!(response.query_time_ms < 100);
        assert_eq!(response.results[0].file_path, "/test/web.md");
    }

    #[test]
    fn test_search_with_special_chars_quotes() {
        let temp_file = NamedTempFile::new().unwrap();
        let conn = init_db(temp_file.path()).unwrap();

        // Index a document with quotes
        let content = "# Quotes\n\nThe phrase \"hello world\" is a classic example.";
        let file_entry = FileEntry {
            path: "/test/quotes.md".into(),
            modified: SystemTime::now(),
            size: content.len() as u64,
            content_hash: "ghi789".to_string(),
        };

        upsert_document(&conn, "/test/quotes.md", content, &file_entry).unwrap();

        // Search for text with quotes should not cause FTS5 syntax error
        let response = search(&conn, "\"hello world\"", 10).unwrap();

        // Should find the document
        assert_eq!(response.results.len(), 1);
        assert_eq!(response.total_count, 1);
        assert!(response.query_time_ms < 100);
        assert_eq!(response.results[0].file_path, "/test/quotes.md");
    }

    #[test]
    fn test_search_with_special_chars_parens() {
        let temp_file = NamedTempFile::new().unwrap();
        let conn = init_db(temp_file.path()).unwrap();

        // Index a document with parentheses
        let content = "# Programming\n\nThe function call foo() returns a value (42).";
        let file_entry = FileEntry {
            path: "/test/code.md".into(),
            modified: SystemTime::now(),
            size: content.len() as u64,
            content_hash: "jkl012".to_string(),
        };

        upsert_document(&conn, "/test/code.md", content, &file_entry).unwrap();

        // Search for text with parentheses should not cause FTS5 syntax error
        let response = search(&conn, "foo()", 10).unwrap();

        // Should find the document
        assert_eq!(response.results.len(), 1);
        assert_eq!(response.total_count, 1);
        assert!(response.query_time_ms < 100);
        assert_eq!(response.results[0].file_path, "/test/code.md");
    }
}
