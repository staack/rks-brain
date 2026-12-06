//! Recoverable note deletion. Vault files are moved, never removed.
use crate::{delete_index, entry, Core};
use anyhow::{bail, Context, Result};
use rusqlite::TransactionBehavior;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fs;
use std::path::PathBuf;

const TRASH_DIR: &str = ".rks-trash";

#[derive(Debug, Serialize, Deserialize)]
struct Manifest {
    original_path: String,
}

impl Core {
    pub fn trash_note(&mut self, relative: &str) -> Result<Value> {
        let original = self.path(relative)?;
        let metadata = fs::symlink_metadata(&original)?;
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            bail!("note is not a regular file")
        }
        let root = self.trash_root()?;
        let temp = tempfile::Builder::new()
            .prefix("entry-")
            .tempdir_in(&root)?;
        let archive = temp.keep();
        let id = archive
            .file_name()
            .context("trash entry has no name")?
            .to_string_lossy()
            .to_string();
        let manifest_path = archive.join("manifest.json");
        fs::write(
            &manifest_path,
            serde_json::to_vec(&Manifest {
                original_path: relative.into(),
            })?,
        )?;
        let archived_file = archive.join("note.md");
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let result: Result<()> = (|| {
            fs::rename(&original, &archived_file)?;
            delete_index(&tx, original.to_str().context("non-UTF8 path")?)?;
            Ok(())
        })();
        if let Err(error) = result {
            if let Err(restore) = fs::rename(&archived_file, &original) {
                bail!(
                    "delete failed ({error}); restore failed ({restore}); recover at {}",
                    archive.display()
                );
            }
            return Err(error);
        }
        if let Err(error) = tx.commit() {
            if let Err(restore) = fs::rename(&archived_file, &original) {
                bail!(
                    "delete commit failed ({error}); restore failed ({restore}); recover at {}",
                    archive.display()
                );
            }
            return Err(error.into());
        }
        Ok(json!({"deleted": relative, "trash_id": id}))
    }

    pub fn list_trash(&self, limit: usize) -> Result<Value> {
        check_limit(limit)?;
        let root = self.trash_root()?;
        let mut result = Vec::new();
        let mut items: Vec<_> = fs::read_dir(root)?.collect::<std::io::Result<Vec<_>>>()?;
        items.sort_by_key(|e| e.file_name());
        for item in items {
            if result.len() >= limit {
                break;
            }
            let path = item.path();
            if !item.file_type()?.is_dir()
                || path
                    .file_name()
                    .and_then(|x| x.to_str())
                    .map(validate_id)
                    .unwrap_or(false)
                    == false
            {
                continue;
            }
            let manifest = path.join("manifest.json");
            match fs::symlink_metadata(&manifest) {
                Ok(m) if m.is_file() && !m.file_type().is_symlink() && m.len() <= 64 * 1024 => {}
                _ => continue,
            };
            let note = path.join("note.md");
            match fs::symlink_metadata(&note) {
                Ok(m) if m.is_file() && !m.file_type().is_symlink() => {}
                _ => continue,
            }
            let data: Manifest = match serde_json::from_slice(&fs::read(manifest)?) {
                Ok(v) => v,
                Err(_) => continue,
            };
            if self.path(&data.original_path).is_err() {
                continue;
            }
            result.push(json!({"trash_id": path.file_name().unwrap().to_string_lossy(), "path": data.original_path, "bytes": fs::metadata(path.join("note.md")).map(|m|m.len()).unwrap_or(0)}));
        }
        Ok(Value::Array(result))
    }

    pub fn restore_note(&mut self, id: &str) -> Result<Value> {
        if !validate_id(id) {
            bail!("invalid trash id");
        }
        let archive = self.trash_root()?.join(id);
        if !archive.is_dir() || archive.is_symlink() {
            bail!("trash entry not found");
        }
        let manifest_path = archive.join("manifest.json");
        let mm = fs::symlink_metadata(&manifest_path)?;
        if !mm.is_file() || mm.file_type().is_symlink() || mm.len() > 64 * 1024 {
            bail!("invalid trash manifest");
        }
        let manifest: Manifest = serde_json::from_slice(&fs::read(manifest_path)?)?;
        let original = self.path(&manifest.original_path)?;
        let archived_file = archive.join("note.md");
        let fm = fs::symlink_metadata(&archived_file)?;
        if !fm.is_file() || fm.file_type().is_symlink() {
            bail!("trash entry has no regular note file");
        }
        fs::create_dir_all(original.parent().context("missing parent")?)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if original.exists() {
            bail!("original note already exists");
        }
        fs::rename(&archived_file, &original)?;
        let result: Result<()> = (|| {
            let content = fs::read_to_string(&original)?;
            let metadata = entry(&original, content.as_bytes())?;
            index_engine::upsert_document_in_transaction(
                &tx,
                original.to_str().context("non-UTF8 path")?,
                &content,
                &metadata,
                "cli",
            )?;
            Ok(())
        })();
        if let Err(error) = result {
            if let Err(restore) = fs::rename(&original, &archived_file) {
                bail!("restore failed ({error}); archive recovery failed ({restore})")
            }
            return Err(error);
        }
        if let Err(error) = tx.commit() {
            if let Err(restore) = fs::rename(&original, &archived_file) {
                bail!("restore commit failed ({error}); archive recovery failed ({restore})")
            }
            return Err(error.into());
        }
        fs::remove_file(archive.join("manifest.json"))?;
        fs::remove_dir(archive)?;
        Ok(json!({"path": manifest.original_path}))
    }

    fn trash_root(&self) -> Result<PathBuf> {
        let root = self.vault.join(TRASH_DIR);
        if let Ok(meta) = fs::symlink_metadata(&root) {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                bail!("trash root is not a trusted directory");
            }
        } else {
            fs::create_dir_all(&root)?;
        }
        Ok(root)
    }
}

fn validate_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 100
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}
fn check_limit(limit: usize) -> Result<()> {
    if !(1..=1000).contains(&limit) {
        bail!("limit must be 1..1000");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn fixture() -> (TempDir, Core) {
        let dir = TempDir::new().unwrap();
        let vault = dir.path().join("notes");
        let db = dir.path().join("rks.db");
        fs::create_dir_all(&vault).unwrap();
        fs::write(vault.join("a.md"), "# A\nbody").unwrap();
        let mut core = Core::open(&db, &vault).unwrap();
        core.index().unwrap();
        (dir, core)
    }

    #[test]
    fn delete_list_restore() {
        let (_dir, mut core) = fixture();
        let deleted = core.trash_note("a.md").unwrap();
        let id = deleted["trash_id"].as_str().unwrap().to_string();
        assert!(!core.vault.join("a.md").exists());
        assert_eq!(core.list_trash(10).unwrap().as_array().unwrap().len(), 1);
        assert_eq!(core.restore_note(&id).unwrap()["path"], "a.md");
        assert!(core.vault.join("a.md").exists());
    }
    #[test]
    fn restore_refuses_existing_target() {
        let (_dir, mut core) = fixture();
        let id = core.trash_note("a.md").unwrap()["trash_id"]
            .as_str()
            .unwrap()
            .to_string();
        fs::write(core.vault.join("a.md"), "new").unwrap();
        assert!(core.restore_note(&id).is_err());
    }
    #[test]
    fn invalid_id_is_rejected() {
        let (_dir, mut core) = fixture();
        assert!(core.restore_note("../escape").is_err());
    }
    #[test]
    fn incomplete_entries_are_hidden() {
        let (_dir, core) = fixture();
        let root = core.vault.join(TRASH_DIR);
        fs::create_dir_all(root.join("entry-incomplete")).unwrap();
        fs::write(
            root.join("entry-incomplete/manifest.json"),
            r#"{"original_path":"a.md"}"#,
        )
        .unwrap();
        assert!(core.list_trash(10).unwrap().as_array().unwrap().is_empty());
    }
    #[cfg(unix)]
    #[test]
    fn symlink_root_is_rejected() {
        let (_dir, core) = fixture();
        let root = core.vault.join(TRASH_DIR);
        if root.exists() {
            fs::remove_dir(&root).unwrap();
        }
        std::os::unix::fs::symlink(core.vault.join("missing"), &root).unwrap();
        assert!(core.list_trash(10).is_err());
    }
    #[test]
    fn event_failure_restores_original() {
        let (_dir, mut core) = fixture();
        core.conn.execute("CREATE TRIGGER fail_delete BEFORE INSERT ON events WHEN NEW.kind='index.delete' BEGIN SELECT RAISE(ABORT, 'injected'); END",[]).unwrap();
        assert!(core.trash_note("a.md").is_err());
        assert!(core.vault.join("a.md").exists());
    }
}
