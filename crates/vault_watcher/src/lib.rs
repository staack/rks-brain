pub mod watcher;

use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;
use thiserror::Error;
use walkdir::WalkDir;

pub use watcher::{FileWatcher, WatchEvent, WatchStats};

#[derive(Debug, Error)]
pub enum WatcherError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Invalid UTF-8 in file: {0}")]
    InvalidUtf8(PathBuf),
    #[error("Invalid vault path: {0}")]
    InvalidPath(String),
    #[error("Walk error: {0}")]
    Walk(#[from] walkdir::Error),
}

#[derive(Debug, Clone)]
pub struct FileEntry {
    pub path: PathBuf,
    pub modified: SystemTime,
    pub size: u64,
    pub content_hash: String,
}

/// Recursively enumerate all .md files in vault directory
pub fn enumerate(vault_path: &Path) -> Result<Vec<FileEntry>, WatcherError> {
    if !vault_path.exists() {
        return Err(WatcherError::InvalidPath(format!(
            "Vault path does not exist: {}",
            vault_path.display()
        )));
    }

    if !vault_path.is_dir() {
        return Err(WatcherError::InvalidPath(format!(
            "Vault path is not a directory: {}",
            vault_path.display()
        )));
    }

    let mut entries = Vec::new();

    for entry in WalkDir::new(vault_path)
        .follow_links(false)
        .into_iter()
        .filter_entry(|e| e.depth()==0 || !e.file_name().to_string_lossy().starts_with('.'))
    {
        let entry = entry?;
        if entry.file_type().is_symlink() { continue; }
        let path = entry.path();

        // Only process .md files
        if !path.is_file() || path.extension().and_then(|s| s.to_str()) != Some("md") {
            continue;
        }

        let metadata = entry.metadata()?;
        let modified = metadata.modified()?;
        let size = metadata.len();

        // Compute content hash
        let content = fs::read(path)?;
        let hash = Sha256::digest(&content);
        let content_hash = format!("{:x}", hash);

        entries.push(FileEntry {
            path: path.to_path_buf(),
            modified,
            size,
            content_hash,
        });
    }

    Ok(entries)
}

/// Read file content as UTF-8 string
pub fn read_content(path: &Path) -> Result<String, WatcherError> {
    let content = fs::read_to_string(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::InvalidData {
            WatcherError::InvalidUtf8(path.to_path_buf())
        } else {
            WatcherError::Io(e)
        }
    })?;
    Ok(content)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    #[test]
    fn test_enumerate_empty_vault() {
        let temp_dir = TempDir::new().unwrap();
        let entries = enumerate(temp_dir.path()).unwrap();
        assert_eq!(entries.len(), 0);
    }

    #[test]
    fn test_enumerate_with_md_files() {
        let temp_dir = TempDir::new().unwrap();

        // Create test files
        let note1_path = temp_dir.path().join("note1.md");
        fs::write(&note1_path, "# Note 1").unwrap();

        let note2_path = temp_dir.path().join("note2.md");
        fs::write(&note2_path, "# Note 2").unwrap();

        // Create non-md file (should be ignored)
        let txt_path = temp_dir.path().join("note3.txt");
        fs::write(&txt_path, "Not markdown").unwrap();

        let entries = enumerate(temp_dir.path()).unwrap();
        assert_eq!(entries.len(), 2);

        // Check that hashes are computed
        assert!(!entries[0].content_hash.is_empty());
        assert_ne!(entries[0].content_hash, entries[1].content_hash);
    }

    #[test]
    fn test_read_content() {
        let temp_dir = TempDir::new().unwrap();
        let note_path = temp_dir.path().join("test.md");

        let content = "# Test Note\n\nThis is content.";
        fs::write(&note_path, content).unwrap();

        let read = read_content(&note_path).unwrap();
        assert_eq!(read, content);
    }

    #[test]
    fn test_invalid_vault_path() {
        let result = enumerate(Path::new("/nonexistent/path"));
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), WatcherError::InvalidPath(_)));
    }
}
